import asyncio
import json
import logging
import math
from pathlib import Path
import time

import grpc

from sync_music_player.audio import AudioPlayer
from sync_music_player.clock import ClockSync, DEFAULT_WINDOW_ROUNDS
from sync_music_player.etcd_playback import DEFAULT_KEY, EtcdPlayback
from sync_music_player.rpc import RpcClient, RpcServer


DEFAULT_LEAD_TIME = 5.0
DEFAULT_SYNC_INTERVAL = 30.0


class MusicSyncNode:
    def __init__(
        self, node_id, listen_address, peers, *, etcd_endpoints, role="follower",
        leader_id=None, no_audio=False, lead_time=DEFAULT_LEAD_TIME, etcd_key=DEFAULT_KEY,
        sync_interval=DEFAULT_SYNC_INTERVAL, audio_latency_s=0.0,
    ):
        self.node_id = node_id
        if role not in ("leader", "follower"):
            raise ValueError(f"Invalid role: {role!r}")
        self.role = role
        self.peers = dict(peers)
        if role == "follower" and (leader_id == node_id or leader_id not in self.peers):
            raise ValueError("A follower needs --leader-id matching another node in --peers.")
        if role == "leader" and leader_id is not None:
            raise ValueError("--leader-id only applies to followers.")
        self.leader_id = leader_id
        self.etcd_endpoints = tuple(etcd_endpoints)
        if not self.etcd_endpoints:
            raise ValueError("At least one etcd endpoint is required")
        self.etcd_key = etcd_key
        if not math.isfinite(lead_time) or lead_time <= 0:
            raise ValueError("--lead-time must be positive and finite.")
        if not math.isfinite(sync_interval) or sync_interval <= 0:
            raise ValueError("--sync-interval must be positive and finite.")
        if not math.isfinite(audio_latency_s) or audio_latency_s < 0:
            raise ValueError("--audio-latency-ms must be non-negative and finite.")
        self.lead_time = lead_time
        self.sync_interval = sync_interval
        self.clock = ClockSync(
            is_reference=(role == "leader"),
            max_age_s=sync_interval * DEFAULT_WINDOW_ROUNDS + 10.0,
        )
        self.last_clock_sync = None
        self.audio = AudioPlayer(no_audio=no_audio, output_latency_s=audio_latency_s)
        self._peer_client = RpcClient()
        self._peer_server = RpcServer(node_id, listen_address, self._playback_ready)
        self._etcd = None
        self._watch_task = None
        self._clock_task = None
        self._clock_sync_lock = asyncio.Lock()

    @property
    def watching_endpoint(self):
        return self._etcd.watching_endpoint if self._etcd is not None else None

    def _playback_ready(self):
        return self.watching_endpoint is not None

    async def start(self):
        logging.info(
            "Starting node: id=%s role=%s etcd=%s key=%s",
            self.node_id, self.role, self.etcd_endpoints, self.etcd_key,
        )
        self.audio.setup_audio()
        await self._peer_server.start()
        self._etcd = EtcdPlayback(self.etcd_endpoints, self.etcd_key)
        if self.role == "follower":
            await self._sync_clock()
            self._clock_task = asyncio.create_task(self._sync_time_to_leader_loop())
        self._watch_task = asyncio.create_task(self._etcd.follow(self.apply_playback))

    async def _sync_clock(self, *, only_if_unsynced=False):
        async with self._clock_sync_lock:
            if only_if_unsynced and self.clock.synced:
                return
            result = await self.clock.sync(
                self._peer_client, self.leader_id, self.peers[self.leader_id], self.node_id,
            )
            if result is not None:
                self.last_clock_sync = time.monotonic()

    async def _sync_time_to_leader_loop(self):
        while True:
            await asyncio.sleep(self.sync_interval)
            await self._sync_clock()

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

        results = await asyncio.gather(*(check(peer_id, address) for peer_id, address in self.peers.items()))
        return dict(results)

    def _require_leader(self):
        if self.role != "leader":
            raise PermissionError("Only the leader can publish playback commands.")

    async def publish_play(self, track_path):
        self._require_leader()
        if not Path(track_path).is_file():
            raise FileNotFoundError(f"Audio file not found: '{track_path}'")
        return await self._etcd.publish({
            "action": "play",
            "track_path": track_path,
            "start_at_leader_monotonic": self.clock.leader_now() + self.lead_time,
        })

    async def publish_stop(self):
        self._require_leader()
        return await self._etcd.publish({"action": "stop"})

    async def apply_playback(self, value, *, from_snapshot=False):
        if value is None:
            await self.audio.stop_playback()
            return

        try:
            command = json.loads(value)
            action = command["action"]
            if action == "stop":
                await self.audio.stop_playback()
                return
            if action != "play":
                raise ValueError(f"Unknown playback action: {action!r}")
            track_path = command["track_path"]
            if "start_at_leader_monotonic" not in command and "start_at_unix" in command:
                logging.info("Skipping legacy Unix-timestamp playback record")
                return
            start_at = command["start_at_leader_monotonic"]
            if not isinstance(track_path, str) or not track_path.strip() or "\0" in track_path:
                raise ValueError("Invalid track path")
            if type(start_at) not in (int, float) or not math.isfinite(start_at):
                raise ValueError("Invalid start time")
        except (ValueError, KeyError, TypeError, OverflowError) as exc:
            logging.warning("Ignoring invalid etcd playback state: %s", exc)
            return

        if not self.clock.synced:
            await self._sync_clock(only_if_unsynced=True)
            if not self.clock.synced:
                logging.warning("Skipping etcd playback: no clock offset from %s", self.leader_id)
                return
        local_deadline = self.clock.to_local(start_at)
        if from_snapshot and local_deadline <= time.monotonic():
            logging.info("Skipping expired etcd snapshot playback: track=%s", track_path)
            return
        try:
            await self.audio.schedule_play(track_path, local_deadline)
        except (OSError, ValueError) as exc:
            logging.warning("Could not schedule etcd playback: %s", exc)

    async def shutdown(self):
        tasks = [task for task in (self._watch_task, self._clock_task) if task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._peer_server.stop()
        await self._peer_client.close()
        if self._etcd is not None:
            await self._etcd.close()
        await self.audio.close_audio()
