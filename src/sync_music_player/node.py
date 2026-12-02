import asyncio
import json
import logging
import math
from pathlib import Path
import time

import grpc

from sync_music_player.audio import AudioPlayer
from sync_music_player.etcd_playback import DEFAULT_KEY, EtcdPlayback
from sync_music_player.rpc import RpcClient, RpcServer


class MusicSyncNode:
    def __init__(
        self, node_id, listen_address, peers, *, etcd_endpoints, role="follower",
        no_audio=False, lead_time=5.0, etcd_key=DEFAULT_KEY,
    ):
        self.node_id = node_id
        if role not in ("leader", "follower"):
            raise ValueError(f"Invalid role: {role!r}")
        self.role = role
        self.peers = dict(peers)
        self.etcd_endpoints = tuple(etcd_endpoints)
        if not self.etcd_endpoints:
            raise ValueError("At least one etcd endpoint is required")
        self.etcd_key = etcd_key
        self.lead_time = lead_time
        self.audio = AudioPlayer(no_audio=no_audio)
        self._peer_client = RpcClient()
        self._peer_server = RpcServer(node_id, listen_address, self._playback_ready)
        self._etcd = None
        self._watch_task = None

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
        self._watch_task = asyncio.create_task(self._etcd.follow(self.apply_playback))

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
            "start_at_unix": time.time() + self.lead_time,
        })

    async def publish_stop(self):
        self._require_leader()
        return await self._etcd.publish({"action": "stop"})

    async def apply_playback(self, value):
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
            start_at = command["start_at_unix"]
            if not isinstance(track_path, str) or not track_path.strip() or "\0" in track_path:
                raise ValueError("Invalid track path")
            if type(start_at) not in (int, float) or not math.isfinite(start_at):
                raise ValueError("Invalid start time")
        except (ValueError, KeyError, TypeError, OverflowError) as exc:
            logging.warning("Ignoring invalid etcd playback state: %s", exc)
            return

        delay_s = start_at - time.time()
        if delay_s <= 0:
            logging.info("Skipping expired etcd playback: track=%s start_at=%.3f", track_path, start_at)
            return
        try:
            await self.audio.schedule_play(track_path, delay_s)
        except (OSError, ValueError) as exc:
            logging.warning("Could not schedule etcd playback: %s", exc)

    async def shutdown(self):
        await self._peer_server.stop()
        await self._peer_client.close()
        if self._watch_task is not None:
            self._watch_task.cancel()
            await asyncio.gather(self._watch_task, return_exceptions=True)
        if self._etcd is not None:
            await self._etcd.close()
        await self.audio.close_audio()
