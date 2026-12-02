import asyncio
import time

import grpc

from sync_music_player.rpc.generated import node_pb2, node_pb2_grpc


class RpcClient:
    def __init__(self, timeout=2.0):
        self.timeout = timeout
        self._channels = {}

    async def health(self, peer_address, sender_id):
        channel = self._channels.get(peer_address)
        if channel is None:
            channel = grpc.aio.insecure_channel(peer_address)
            self._channels[peer_address] = channel

        started = time.monotonic()
        response = await node_pb2_grpc.NodeServiceStub(channel).Health(
            node_pb2.HealthRequest(sender_id=sender_id), timeout=self.timeout,
        )
        return response, (time.monotonic() - started) * 1000

    async def close(self):
        await asyncio.gather(*(channel.close() for channel in self._channels.values()))
        self._channels.clear()
