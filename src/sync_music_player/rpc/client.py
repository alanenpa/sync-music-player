import asyncio
import time

import grpc

from sync_music_player.config import PEER_PING_TIMEOUT, PEER_RPC_TIMEOUT
from sync_music_player.rpc.generated import node_pb2, node_pb2_grpc


class RpcClient:
    def __init__(self, timeout=PEER_RPC_TIMEOUT):
        self.timeout = timeout
        self._channels = {}

    def _stub(self, peer_address):
        channel = self._channels.get(peer_address)
        if channel is None:
            channel = grpc.aio.insecure_channel(peer_address)
            self._channels[peer_address] = channel
        return node_pb2_grpc.NodeServiceStub(channel)

    async def _drop_channel(self, peer_address):
        channel = self._channels.pop(peer_address, None)
        if channel is not None:
            await channel.close()

    async def _call(self, peer_address, awaitable):
        try:
            return await awaitable
        except grpc.aio.AioRpcError as exc:
            if exc.code() == grpc.StatusCode.UNAVAILABLE:
                await self._drop_channel(peer_address)
            raise

    async def ping(self, peer_id, peer_address, sender_id):
        """Return local send/receive and peer receive/send monotonic timestamps."""
        stub = self._stub(peer_address)
        t0 = time.monotonic()
        response = await self._call(
            peer_address,
            stub.Ping(
                node_pb2.PingRequest(sender_id=sender_id, client_send_time=t0),
                timeout=min(self.timeout, PEER_PING_TIMEOUT),
            ),
        )
        t3 = time.monotonic()
        if response.responder_id != peer_id:
            raise ValueError(f"Expected peer {peer_id!r}, got {response.responder_id!r}")
        if not (response.HasField("server_recv_time") and response.HasField("server_send_time")):
            raise ValueError(f"Peer {peer_id!r} does not provide both clock timestamps")
        return t0, response.server_recv_time, response.server_send_time, t3

    async def health(self, peer_address, sender_id):
        stub = self._stub(peer_address)
        started = time.monotonic()
        response = await self._call(
            peer_address,
            stub.Health(node_pb2.HealthRequest(sender_id=sender_id), timeout=self.timeout),
        )
        return response, (time.monotonic() - started) * 1000

    async def close(self):
        await asyncio.gather(*(channel.close() for channel in self._channels.values()))
        self._channels.clear()
