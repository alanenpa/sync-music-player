import asyncio
import json
import logging

import grpc

from sync_music_player.rpc.generated import etcd_playback_pb2 as pb
from sync_music_player.rpc.generated import etcd_playback_pb2_grpc as rpc


DEFAULT_KEY = "/sync-player/playback/current"


class EtcdPlayback:
    """Publish and follow the latest playback state through etcd v3."""

    def __init__(self, endpoints, key):
        self._key = key.encode()
        self._endpoints = endpoints
        self._channels = [
            grpc.aio.insecure_channel(
                endpoint,
                options=(
                    ("grpc.keepalive_time_ms", 30_000),
                    ("grpc.initial_reconnect_backoff_ms", 500),
                    ("grpc.min_reconnect_backoff_ms", 500),
                    ("grpc.max_reconnect_backoff_ms", 1_000),
                ),
            )
            for endpoint in endpoints
        ]
        self._endpoint_index = 0
        self.watching_endpoint = None

    async def publish(self, command):
        request = pb.PutRequest(key=self._key, value=json.dumps(command).encode())
        # A timed-out write may have succeeded. Retrying could overwrite a newer command.
        start_index = self._endpoint_index
        for offset in range(len(self._channels)):
            idx = (start_index + offset) % len(self._channels)
            kv = rpc.KVStub(self._channels[idx])
            try:
                response = await kv.Put(request, timeout=3)
                self._endpoint_index = idx
                return response.header.revision
            except grpc.aio.AioRpcError as exc:
                if exc.code() != grpc.StatusCode.UNAVAILABLE:
                    self._endpoint_index = (idx + 1) % len(self._channels)
                    raise
                if offset == len(self._channels) - 1:
                    raise

    async def follow(self, apply_playback):
        last_revision = None
        while True:
            idx = self._endpoint_index
            channel = self._channels[idx]
            endpoint = self._endpoints[idx]
            try:
                # Read current state, then watch from the next revision.
                snapshot = await rpc.KVStub(channel).Range(pb.RangeRequest(key=self._key), timeout=3)
                current = snapshot.kvs[0] if snapshot.kvs else None
                revision = current.mod_revision if current else 0
                if revision != last_revision:
                    await apply_playback(current.value if current else None, from_snapshot=True)
                    last_revision = revision

                watch = rpc.WatchStub(channel).Watch()
                try:
                    await watch.write(pb.WatchRequest(create_request=pb.WatchCreateRequest(
                        key=self._key, start_revision=snapshot.header.revision + 1,
                    )))
                    async for response in watch:
                        if response.canceled:
                            logging.warning(f"etcd watch canceled: {response.cancel_reason}")
                            break
                        if response.created:
                            self.watching_endpoint = endpoint
                        if response.events:
                            event = response.events[-1]
                            deleted = event.type == pb.PlaybackEvent.DELETE
                            await apply_playback(None if deleted else event.kv.value)
                            last_revision = 0 if deleted else event.kv.mod_revision
                finally:
                    self.watching_endpoint = None
                    watch.cancel()
            except grpc.aio.AioRpcError as exc:
                logging.warning(f"etcd playback connection failed: {exc.details()}")
            except Exception as exc:
                logging.exception(f"Unexpected error in etcd playback loop: {exc}")
            if self._endpoint_index == idx:
                self._endpoint_index = (idx + 1) % len(self._channels)
            await asyncio.sleep(1)

    async def close(self):
        await asyncio.gather(*(channel.close() for channel in self._channels))
