import asyncio
from contextlib import suppress
import json
import logging
import math
import time

import grpc

from sync_music_player.audio import AudioPlayer, resolve_track, validate_name, validate_track_name
from sync_music_player.clock import ClockSync, DEFAULT_SYNC_INTERVAL
from sync_music_player.etcd_playback import DEFAULT_KEY, EtcdPlayback
from sync_music_player.rpc import RpcClient, RpcServer

DEFAULT_LEAD_TIME = 5.0


def _check_finite(value, flag, *, allow_zero=False):
    if not math.isfinite(value) or (value < 0 if allow_zero else value <= 0):
        raise ValueError(f"{flag} must be {'non-negative' if allow_zero else 'positive'} and finite.")
    return value


def _parse_playback_command(value):
    """Parse and validate a raw etcd playback payload into a normalized tuple."""
    if value is None:
        return ("stop",)
    command = json.loads(value)
    action = command["action"]
    if action == "stop":
        return ("stop",)
    if action != "play":
        raise ValueError(f"Unknown playback action: {action!r}")
    start_at = command["start_at_leader_monotonic"]
    if type(start_at) not in (int, float) or not math.isfinite(start_at):
        raise ValueError("Invalid start time")
    return ("play", validate_track_name(command["track_path"]), start_at, command.get("leader_id"))


class MusicSyncNode:
    def __init__(
        self, node_id, listen_address, peers, *, etcd_endpoints, role="follower",
        advertise_address=None, no_audio=False, lead_time=DEFAULT_LEAD_TIME, etcd_key=DEFAULT_KEY,
        sync_interval=DEFAULT_SYNC_INTERVAL, audio_latency_s=0.0,
    ):
        self.node_id = validate_name(node_id, "--id must be a non-blank name without path separators.")
        if role not in ("leader", "follower"):
            raise ValueError(f"Invalid role: {role!r}")
        self.prefer_leader, self.role, self.leader_id, self._leader_address = role == "leader", "follower", None, None
        raw_peers = dict(peers)
        wildcard = listen_address.startswith(("0.0.0.0:", "[::]:", ":::"))
        self.advertise_address = advertise_address or raw_peers.get(self.node_id) or (None if wildcard else listen_address)
        if not self.advertise_address:
            raise ValueError("--advertise HOST:PORT is required when --listen uses a wildcard address.")
        self.peers = {pid: addr for pid, addr in raw_peers.items() if pid != self.node_id}
        self.etcd_endpoints = tuple(etcd_endpoints)
        if not self.etcd_endpoints:
            raise ValueError("At least one etcd endpoint is required")
        if not isinstance(etcd_key, str) or not etcd_key.strip():
            raise ValueError("--etcd-key must not be blank.")
        self.etcd_key = etcd_key
        self.lead_time = _check_finite(lead_time, "--lead-time")
        self.sync_interval = _check_finite(sync_interval, "--sync-interval")
        self.clock = ClockSync(is_reference=False, sync_interval=self.sync_interval)
        self.audio = AudioPlayer(no_audio=no_audio, output_latency_s=_check_finite(audio_latency_s, "--audio-latency-ms", allow_zero=True))
        self._peer_client = RpcClient()
        self._peer_server = RpcServer(self.node_id, listen_address, lambda: self.watching_endpoint is not None)
        self._etcd = self._watch_task = self._election_task = self._clock_task = None
        self._clock_sync_lock, self._leader_event = asyncio.Lock(), asyncio.Event()

    @property
    def watching_endpoint(self):
        return self._etcd.watching_endpoint if self._etcd is not None else None

    async def start(self):
        logging.info(
            f"Starting node: id={self.node_id} prefer_leader={self.prefer_leader} "
            f"advertise={self.advertise_address} etcd={self.etcd_endpoints} key={self.etcd_key}"
        )
        self.audio.setup_audio()
        await self._peer_server.start()
        self._etcd = EtcdPlayback(self.etcd_endpoints, self.etcd_key)
        ready = asyncio.Event()

        async def handle_leader_change(leader_id, leader_address, is_leader):
            await self._on_leader_change(leader_id, leader_address, is_leader)
            if leader_id is not None:
                ready.set()

        self._election_task = asyncio.create_task(self._etcd.run_election(
            self.node_id, address=self.advertise_address, prefer_leader=self.prefer_leader,
            on_leader_change=handle_leader_change,
        ))
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(ready.wait(), timeout=2.5)
        self._watch_task = asyncio.create_task(self._etcd.follow(self.apply_playback))

    async def _on_leader_change(self, leader_id, leader_address, is_leader):
        new_role = "leader" if is_leader else "follower"
        if new_role == self.role and leader_id == self.leader_id and leader_address == self._leader_address:
            return
        self.role, self.leader_id, self._leader_address = new_role, leader_id, leader_address
        logging.info(f"Leader update: role={self.role} leader={self.leader_id} address={self._leader_address}")
        if self._clock_task is not None:
            self._clock_task.cancel()
            await asyncio.gather(self._clock_task, return_exceptions=True)
            self._clock_task = None
        self.clock.reset(is_reference=is_leader)
        if not is_leader and (leader_address or leader_id in self.peers):
            self._clock_task = asyncio.create_task(self._sync_time_to_leader_loop())
        self._leader_event.set()
        self._leader_event.clear()

    async def _sync_clock(self, *, only_if_unsynced=False):
        leader_id = self.leader_id
        leader_addr = self._leader_address or self.peers.get(leader_id)
        if self.role == "leader" or leader_id is None or not leader_addr:
            return
        async with self._clock_sync_lock:
            if self.leader_id != leader_id or self.role == "leader":
                return
            if only_if_unsynced and self.clock.synced:
                return
            await self.clock.sync(self._peer_client, leader_id, leader_addr, self.node_id)

    async def _sync_time_to_leader_loop(self):
        while True:
            try:
                await self._sync_clock()
            except Exception as exc:
                logging.exception(f"Unexpected error in clock sync loop: {exc}")
            await asyncio.sleep(self.sync_interval)

    async def check_peers(self):
        async def check(peer_id, address):
            try:
                response, rtt_ms = await self._peer_client.health(address, self.node_id)
            except grpc.aio.AioRpcError as exc:
                return peer_id, f"unreachable ({exc.code().name})"
            if response.node_id != peer_id:
                return peer_id, f"unexpected node ID {response.node_id!r} at {address}"
            return peer_id, f"reachable, {'watching etcd' if response.healthy else 'connecting to etcd'} ({rtt_ms:.1f} ms)"

        return dict(await asyncio.gather(*(check(pid, addr) for pid, addr in self.peers.items())))

    async def _publish(self, command):
        if self.role != "leader":
            raise PermissionError("Only the leader can publish playback commands.")
        return await self._etcd.publish(command)

    async def publish_play(self, track_name):
        if self.role != "leader":
            raise PermissionError("Only the leader can publish playback commands.")
        resolved = resolve_track(track_name, self.audio.tracks_dir)
        return await self._publish({
            "action": "play",
            "leader_id": self.node_id,
            "track_path": resolved.name,
            "start_at_leader_monotonic": self.clock.leader_now() + self.lead_time,
        })

    async def publish_stop(self):
        return await self._publish({"action": "stop"})

    async def apply_playback(self, value, *, from_snapshot=False):
        try:
            parsed = _parse_playback_command(value)
        except (ValueError, KeyError, TypeError, OverflowError) as exc:
            logging.warning(f"Ignoring invalid etcd playback state: {exc}")
            return
        if parsed[0] == "stop":
            await self.audio.stop_playback()
            return

        _, track_name, start_at, cmd_leader_id = parsed
        if cmd_leader_id is not None and cmd_leader_id != self.leader_id:
            if not from_snapshot:
                deadline = time.monotonic() + 0.5
                while self.leader_id != cmd_leader_id and (remaining := deadline - time.monotonic()) > 0:
                    with suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(self._leader_event.wait(), timeout=remaining)
            if cmd_leader_id != self.leader_id:
                logging.info(f"Skipping playback from non-current leader {cmd_leader_id} (current={self.leader_id})")
                return

        if not self.clock.synced:
            await self._sync_clock(only_if_unsynced=True)
            if not self.clock.synced:
                logging.warning(f"Skipping etcd playback: no clock offset from {self.leader_id}")
                return
        local_deadline = self.clock.to_local(start_at)
        if from_snapshot and local_deadline <= time.monotonic():
            logging.info(f"Skipping expired etcd snapshot playback: track={track_name}")
            return
        try:
            await self.audio.schedule_play(track_name, local_deadline)
        except (OSError, ValueError) as exc:
            logging.warning(f"Could not schedule etcd playback: {exc}")

    async def shutdown(self):
        if self._etcd is not None:
            await self._etcd.resign()
        tasks = [task for task in (self._watch_task, self._election_task, self._clock_task) if task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._peer_server.stop()
        await self._peer_client.close()
        if self._etcd is not None:
            await self._etcd.close()
        await self.audio.close_audio()
