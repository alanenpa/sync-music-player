import asyncio
from contextlib import suppress
import json
import logging
import math
import time
from urllib.parse import urlsplit

import grpc

from sync_music_player.audio import AudioPlayer, resolve_track, validate_name, validate_track_name
from sync_music_player.clock import ClockSync
from sync_music_player.config import DEFAULT_ETCD_KEY, DEFAULT_LEAD_TIME, DEFAULT_SYNC_INTERVAL
from sync_music_player.etcd_playback import EtcdPlayback
from sync_music_player.rpc import RpcClient, RpcServer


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

    track_name = validate_track_name(command["track_path"])
    start_at = command["start_at_leader_monotonic"]
    if type(start_at) not in (int, float) or not math.isfinite(start_at):
        raise ValueError("Invalid start time")
    generation = command["generation"]
    if type(generation) is not int or generation <= 0:
        raise ValueError("Invalid playback leadership generation")
    return ("play", track_name, start_at, generation)


class MusicSyncNode:
    def __init__(
        self, node_id, listen_address, *, etcd_endpoints, advertise_address=None,
        no_audio=False, lead_time=DEFAULT_LEAD_TIME, etcd_key=DEFAULT_ETCD_KEY,
        sync_interval=DEFAULT_SYNC_INTERVAL, audio_latency_s=0.0,
    ):
        self.node_id = validate_name(node_id, "--id must be a non-blank name without path separators.")
        self.advertise_address = listen_address if advertise_address is None else advertise_address
        try:
            address = urlsplit(f"//{self.advertise_address}")
            if (
                address.hostname in (None, "0.0.0.0", "::", "*")
                or not address.port or address.username is not None
                or address.path or address.query or address.fragment
            ):
                raise ValueError
        except ValueError:
            raise ValueError("Use a reachable host:port in --listen or --advertise.") from None
        self.leader_id = None
        self.leader_generation = None
        self.etcd_endpoints = tuple(etcd_endpoints)
        if not self.etcd_endpoints:
            raise ValueError("At least one etcd endpoint is required")
        if not isinstance(etcd_key, str) or not etcd_key.strip():
            raise ValueError("--etcd-key must not be blank.")
        self.etcd_key = etcd_key
        self.lead_time = _check_finite(lead_time, "--lead-time")
        self.sync_interval = _check_finite(sync_interval, "--sync-interval")
        self.clock = ClockSync(sync_interval=sync_interval)
        self.audio = AudioPlayer(
            no_audio=no_audio,
            output_latency_s=_check_finite(audio_latency_s, "--audio-latency-ms", allow_zero=True),
        )
        self._peer_client = RpcClient()
        self._peer_server = RpcServer(self.node_id, listen_address, lambda: self.watching_endpoint is not None)
        self._etcd = None
        self._watch_task = None
        self._clock_task = None
        self._election_task = None
        self._clock_sync_lock = asyncio.Lock()
        self._leader_changed = asyncio.Event()
        self._failover_started_s = None

    @property
    def watching_endpoint(self):
        return self._etcd.watching_endpoint if self._etcd is not None else None

    @property
    def registration_conflict(self):
        return bool(self._etcd and self._etcd.registration_conflict)

    @property
    def peers(self):
        if self._etcd is None:
            return {}
        return {node_id: address for node_id, address in self._etcd.players.items() if node_id != self.node_id}

    @property
    def role(self):
        if self.leader_id is None:
            return "electing"
        if self.leader_id != self.node_id:
            return "follower"
        if self.leader_generation == self._etcd.leadership_generation:
            return "leader"
        return "electing"

    async def start(self):
        logging.info(
            f"Starting node: id={self.node_id} advertise={self.advertise_address} "
            f"etcd={self.etcd_endpoints} key={self.etcd_key}"
        )
        self.audio.setup_audio()
        await self._peer_server.start()
        self._etcd = EtcdPlayback(self.etcd_endpoints, self.etcd_key)
        self._clock_task = asyncio.create_task(self._sync_time_to_leader_loop())
        self._watch_task = asyncio.create_task(self._etcd.follow(self.apply_playback, self._observe_leader))
        self._election_task = asyncio.create_task(self._etcd.campaign(self.node_id, self.advertise_address))

    async def _observe_leader(self, value):
        leader_id, generation = None, None
        if value is not None:
            try:
                record = json.loads(value)
                leader_id, generation = record["node_id"], record["generation"]
                if not isinstance(leader_id, str) or not leader_id or type(generation) is not int or generation <= 0:
                    raise ValueError("Invalid leader identity or generation")
            except (TypeError, KeyError, ValueError) as exc:
                logging.warning("Ignoring invalid etcd leadership state: %s", exc)
                leader_id, generation = None, None

        if (leader_id, generation) == (self.leader_id, self.leader_generation):
            return
        prev_leader = self.leader_id
        self.leader_id, self.leader_generation = leader_id, generation
        owns_leadership = (
            leader_id == self.node_id
            and self._etcd is not None
            and generation == self._etcd.leadership_generation
        )
        self.clock = ClockSync(is_reference=owns_leadership, sync_interval=self.sync_interval)
        self._leader_changed.set()
        logging.info("Playback leader: node=%s generation=%s", leader_id, generation)
        if prev_leader is not None and leader_id is None:
            self._failover_started_s = time.monotonic()
        elif leader_id is not None and self._failover_started_s is not None:
            election_ms = (time.monotonic() - self._failover_started_s) * 1000
            if owns_leadership:
                logging.info(
                    "Failover complete: new_leader=%s generation=%s election_ms=%.1f",
                    leader_id, generation, election_ms,
                )
                self._failover_started_s = None
            else:
                logging.info(
                    "Failover leader elected: new_leader=%s generation=%s election_ms=%.1f",
                    leader_id, generation, election_ms,
                )
        # Already-playing audio can continue; an old clock cannot schedule a new start.
        await self.audio.cancel_pending_play()

    async def _sync_clock(self, *, only_if_unsynced=False):
        async with self._clock_sync_lock:
            leader_id, clock = self.leader_id, self.clock
            if leader_id is None or leader_id == self.node_id or (only_if_unsynced and clock.synced):
                return
            address = self.peers.get(leader_id)
            if address is None:
                logging.warning("No discovered address for playback leader %s", leader_id)
                return
            await clock.sync(self._peer_client, leader_id, address, self.node_id)
            if self._failover_started_s is not None and clock.synced and self.leader_id == leader_id:
                total_ms = (time.monotonic() - self._failover_started_s) * 1000
                logging.info(
                    "Failover complete: new_leader=%s generation=%s total_ms=%.1f",
                    leader_id, self.leader_generation, total_ms,
                )
                self._failover_started_s = None

    async def _sync_time_to_leader_loop(self):
        while True:
            self._leader_changed.clear()
            try:
                await self._sync_clock()
            except Exception as exc:
                logging.exception(f"Unexpected error in clock sync loop: {exc}")
            with suppress(TimeoutError):
                await asyncio.wait_for(self._leader_changed.wait(), self.sync_interval)

    async def check_peers(self):
        async def check(peer_id, address):
            try:
                response, rtt_ms = await self._peer_client.health(address, self.node_id)
            except grpc.aio.AioRpcError as exc:
                return peer_id, f"unreachable ({exc.code().name})"
            if response.node_id != peer_id:
                return peer_id, f"unexpected node ID {response.node_id!r} at {address}"
            state = "watching etcd" if response.healthy else "connecting to etcd"
            return peer_id, f"reachable, {state} ({rtt_ms:.1f} ms)"

        return dict(await asyncio.gather(*(check(pid, addr) for pid, addr in self.peers.items())))

    def _require_leader(self):
        if self.role != "leader":
            if self.leader_id is None or self.leader_id == self.node_id:
                raise PermissionError("No playback leader is ready yet.")
            raise PermissionError(f"Send playback commands to the elected leader, {self.leader_id}.")
        return self.leader_generation

    async def publish_play(self, track_name):
        generation = self._require_leader()
        resolved = resolve_track(track_name, self.audio.tracks_dir)
        started = time.monotonic()
        revision = await self._etcd.publish({
            "action": "play",
            "track_path": resolved.name,
            "start_at_leader_monotonic": self.clock.leader_now() + self.lead_time,
            "generation": generation,
        }, generation)
        logging.info(
            "Published play: track=%s etcd revision=%s generation=%s publish_ms=%.1f",
            resolved.name, revision, generation, (time.monotonic() - started) * 1000,
        )
        return revision

    async def publish_stop(self):
        generation = self._require_leader()
        started = time.monotonic()
        revision = await self._etcd.publish({"action": "stop"}, generation)
        logging.info(
            "Published stop: etcd revision=%s generation=%s publish_ms=%.1f",
            revision, generation, (time.monotonic() - started) * 1000,
        )
        return revision

    async def apply_playback(self, value, *, from_snapshot=False, revision=None):
        try:
            parsed = _parse_playback_command(value)
        except (ValueError, KeyError, TypeError, OverflowError) as exc:
            logging.warning(f"Ignoring invalid etcd playback state: {exc}")
            return

        if parsed[0] == "stop":
            await self.audio.stop_playback()
            logging.info("Applied stop: etcd revision=%s", revision)
            return

        _, track_name, start_at, generation = parsed
        if generation != self.leader_generation:
            logging.info("Skipping play from old leadership: etcd revision=%s", revision)
            return

        if not self.clock.synced:
            await self._sync_clock(only_if_unsynced=True)
            if generation != self.leader_generation:
                logging.info("Skipping play from old leadership: etcd revision=%s", revision)
                return
            if not self.clock.synced:
                logging.warning(f"Skipping etcd playback: no clock offset from {self.leader_id}")
                return
        local_deadline = self.clock.to_local(start_at)
        if from_snapshot and local_deadline <= time.monotonic():
            logging.info(f"Skipping expired etcd snapshot playback: track={track_name}")
            return
        try:
            await self.audio.schedule_play(track_name, local_deadline)
            logging.info("Applied play: etcd revision=%s generation=%s", revision, generation)
        except (OSError, ValueError) as exc:
            logging.warning(f"Could not schedule etcd playback: {exc}")

    async def shutdown(self):
        tasks = [task for task in (self._watch_task, self._clock_task, self._election_task) if task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._peer_server.stop()
        await self._peer_client.close()
        if self._etcd is not None:
            await self._etcd.close()
        await self.audio.close_audio()
