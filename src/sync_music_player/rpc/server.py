import logging
import time

import grpc

from sync_music_player.config import PEER_SERVER_STOP_GRACE
from sync_music_player.rpc.generated import node_pb2, node_pb2_grpc


class RpcServer(node_pb2_grpc.NodeServiceServicer):
    def __init__(self, node_id, listen_address, playback_ready):
        self.node_id = node_id
        self.listen_address = listen_address
        self._playback_ready = playback_ready
        self._server = None

    async def Ping(self, request, context):
        logging.debug("Received direct peer ping from %s", request.sender_id)
        t1 = time.monotonic()
        return node_pb2.PingResponse(
            responder_id=self.node_id,
            server_recv_time=t1,
            server_send_time=time.monotonic(),
        )

    async def Health(self, request, context):
        logging.debug(f"Received direct peer health check from {request.sender_id}")
        return node_pb2.HealthResponse(node_id=self.node_id, healthy=self._playback_ready())

    async def start(self):
        server = grpc.aio.server(options=(("grpc.so_reuseport", 0),))
        node_pb2_grpc.add_NodeServiceServicer_to_server(self, server)
        server.add_insecure_port(self.listen_address)
        await server.start()
        self._server = server
        logging.info(f"Peer gRPC server listening on {self.listen_address}")

    async def stop(self):
        if self._server is not None:
            await self._server.stop(grace=PEER_SERVER_STOP_GRACE)
            self._server = None
