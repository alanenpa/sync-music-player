import asyncio
import time

import grpc

from sync_music_player.rpc.generated import node_pb2, node_pb2_grpc


class RpcClient:
    def __init__(self, timeout=2.0):
        self.timeout = timeout
        self._channels = {}

    def _stub(self, peer_address):
        channel = self._channels.get(peer_address)
        if channel is None:
            channel = grpc.aio.insecure_channel(peer_address)
            self._channels[peer_address] = channel
        return node_pb2_grpc.NodeServiceStub(channel)

    async def ping(self, peer_id, peer_address, sender_id):
        stub = self._stub(peer_address)
        t0 = time.time()
        response = await stub.Ping(
            node_pb2.PingRequest(sender_id=sender_id, client_send_time=t0),
            timeout=self.timeout,
        )
        t1 = time.time()
        if response.responder_id != peer_id:
            raise ValueError(f"Expected peer {peer_id!r}, got {response.responder_id!r}")
        return t0, response.server_time, t1

    async def health(self, peer_address, sender_id):
        stub = self._stub(peer_address)
        started = time.monotonic()
        response = await stub.Health(
            node_pb2.HealthRequest(sender_id=sender_id), timeout=self.timeout,
        )
        return response, (time.monotonic() - started) * 1000

    async def close(self):
        await asyncio.gather(*(channel.close() for channel in self._channels.values()))
        self._channels.clear()
