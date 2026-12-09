import asyncio
import json
import logging

import grpc

from sync_music_player.rpc.generated import etcd_election_pb2 as election
from sync_music_player.rpc.generated import etcd_election_pb2_grpc as election_rpc
from sync_music_player.rpc.generated import etcd_playback_pb2 as pb
from sync_music_player.rpc.generated import etcd_playback_pb2_grpc as rpc


DEFAULT_KEY = "/sync-player/playback/current"
LEASE_TTL = 6


class EtcdPlayback:
    """Publish and follow the latest playback state through etcd v3."""

    def __init__(self, endpoints, key):
        self._key = key.encode()
        self._leader_key = self._key + b"/leader"
        # A single ordered watch covers the instruction and its clock authority.
        self._range_end = self._leader_key + b"\x00"
        self._election = self._key + b"/voters"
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
        self._ownership = None

    @property
    def leadership_generation(self):
        return self._ownership.rev if self._ownership is not None else None

    async def _guarded_put(self, channel, ownership, key, value, *, lease=0):
        # The ownership check and the write run in the same transaction.
        request = pb.TxnRequest(
            compare=[pb.Compare(target=pb.Compare.CREATE, key=ownership.key,
                                create_revision=ownership.rev)],
            success=[pb.RequestOp(request_put=pb.PutRequest(
                key=key, value=json.dumps(value).encode(), lease=lease,
            ))],
        )
        response = await rpc.KVStub(channel).Txn(request, timeout=3)
        if not response.succeeded:
            raise PermissionError("Playback leadership was lost.")
        return response.header.revision

    async def publish(self, command, generation):
        ownership = self._ownership
        if ownership is None or ownership.rev != generation:
            raise PermissionError("Playback leadership was lost.")
        # A failed RPC can leave the outcome unknown. Avoid replaying an older intent.
        return await self._guarded_put(
            self._channels[self._endpoint_index], ownership, self._key, command,
        )

    async def _keep_alive(self, leases, lease_id, ttl):
        stream = leases.LeaseKeepAlive()
        try:
            while True:
                await asyncio.wait_for(
                    stream.write(pb.LeaseKeepAliveRequest(id=lease_id)), timeout=ttl / 3,
                )
                response = await asyncio.wait_for(stream.read(), timeout=ttl / 3)
                if response is grpc.aio.EOF or response.ttl <= 0:
                    return
                await asyncio.sleep(response.ttl / 3)
        finally:
            stream.cancel()

    async def _campaign(self, channel, node_id):
        leases = rpc.LeaseStub(channel)
        grant = await leases.LeaseGrant(pb.LeaseGrantRequest(ttl=LEASE_TTL), timeout=3)
        if grant.id == 0 or grant.ttl <= 0:
            raise RuntimeError("etcd did not grant an election lease")
        keeper = asyncio.create_task(self._keep_alive(leases, grant.id, grant.ttl))
        candidacy = asyncio.ensure_future(election_rpc.ElectionStub(channel).Campaign(
            election.CampaignRequest(name=self._election, lease=grant.id, value=node_id.encode()),
        ))
        try:
            done, _ = await asyncio.wait((keeper, candidacy), return_when=asyncio.FIRST_COMPLETED)
            if keeper in done:
                await keeper
                return
            ownership = (await candidacy).leader
            if not ownership.key or ownership.rev <= 0:
                raise RuntimeError("etcd did not return an election key")
            await self._guarded_put(
                channel, ownership, self._leader_key,
                {"node_id": node_id, "generation": ownership.rev}, lease=grant.id,
            )
            if not keeper.done():
                self._ownership = ownership
            await keeper
        finally:
            self._ownership = None
            keeper.cancel()
            candidacy.cancel()
            await asyncio.gather(keeper, candidacy, return_exceptions=True)
            try:
                await leases.LeaseRevoke(pb.LeaseRevokeRequest(id=grant.id), timeout=1)
            except grpc.aio.AioRpcError:
                # If etcd is unreachable, the lease expires on its own.
                pass

    async def campaign(self, node_id):
        idx = 0
        while True:
            try:
                await self._campaign(self._channels[idx], node_id)
            except (grpc.aio.AioRpcError, TimeoutError, PermissionError, RuntimeError) as exc:
                logging.warning("etcd election session ended: %s", exc)
            idx = (idx + 1) % len(self._channels)
            await asyncio.sleep(1)

    async def follow(self, apply_playback, observe_leader):
        last_revision = None
        while True:
            idx = self._endpoint_index
            channel = self._channels[idx]
            endpoint = self._endpoints[idx]
            try:
                # Read current state, then watch from the next revision.
                snapshot = await rpc.KVStub(channel).Range(
                    pb.RangeRequest(key=self._key, range_end=self._range_end), timeout=3,
                )
                values = {entry.key: entry for entry in snapshot.kvs}
                leader = values.get(self._leader_key)
                await observe_leader(leader.value if leader else None)
                current = values.get(self._key)
                revision = current.mod_revision if current else 0
                if revision != last_revision:
                    await apply_playback(current.value if current else None, from_snapshot=True, revision=revision)
                    last_revision = revision

                watch = rpc.WatchStub(channel).Watch()
                try:
                    await watch.write(pb.WatchRequest(create_request=pb.WatchCreateRequest(
                        key=self._key, range_end=self._range_end, start_revision=snapshot.header.revision + 1,
                    )))
                    async for response in watch:
                        if response.canceled:
                            logging.warning(f"etcd watch canceled: {response.cancel_reason}")
                            break
                        if response.created:
                            self.watching_endpoint = endpoint
                        for event in response.events:
                            deleted = event.type == pb.PlaybackEvent.DELETE
                            value = None if deleted else event.kv.value
                            if event.kv.key == self._leader_key:
                                await observe_leader(value)
                            elif event.kv.key == self._key:
                                await apply_playback(value, revision=event.kv.mod_revision)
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
