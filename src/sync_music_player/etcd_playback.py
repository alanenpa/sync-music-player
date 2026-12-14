import asyncio
import json
import logging
import time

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
        self._players_prefix = self._key + b"/players/"
        # Watch instructions, leadership, and player registrations in revision order.
        self._range_end = self._key + b"/players0"
        self._election = self._key + b"/voters"
        self._endpoints = list(endpoints)
        self._channels = [self._make_channel(endpoint) for endpoint in self._endpoints]
        self._endpoint_index = 0
        self.watching_endpoint = None
        self._ownership = None
        self._ownership_index = None
        self.players = {}
        self.registration_conflict = False

    @staticmethod
    def _make_channel(endpoint):
        return grpc.aio.insecure_channel(
            endpoint,
            options=(
                ("grpc.keepalive_time_ms", 30_000),
                ("grpc.initial_reconnect_backoff_ms", 500),
                ("grpc.min_reconnect_backoff_ms", 500),
                ("grpc.max_reconnect_backoff_ms", 1_000),
            ),
        )

    async def _refresh_endpoints(self, channel):
        try:
            response = await rpc.ClusterStub(channel).MemberList(
                pb.MemberListRequest(linearizable=False), timeout=2,
            )
        except grpc.aio.AioRpcError:
            return
        for member in response.members:
            if member.isLearner:
                continue
            for url in member.clientURLs:
                if url.startswith("http://"):
                    endpoint = url.removeprefix("http://")
                    if endpoint and endpoint not in self._endpoints:
                        self._endpoints.append(endpoint)
                        self._channels.append(self._make_channel(endpoint))
                        logging.info("Discovered etcd endpoint: %s", endpoint)

    @property
    def leadership_generation(self):
        return self._ownership.rev if self._ownership is not None else None

    async def _put_if_created_at(self, channel, check_key, revision, key, value, *, lease=0):
        request = pb.TxnRequest(
            compare=[pb.Compare(target=pb.Compare.CREATE, key=check_key, create_revision=revision)],
            success=[pb.RequestOp(request_put=pb.PutRequest(
                key=key, value=json.dumps(value).encode(), lease=lease,
            ))],
        )
        return await rpc.KVStub(channel).Txn(request, timeout=3)

    async def _guarded_put(self, channel, ownership, key, value, *, lease=0):
        response = await self._put_if_created_at(
            channel, ownership.key, ownership.rev, key, value, lease=lease,
        )
        if not response.succeeded:
            raise PermissionError("Playback leadership was lost.")
        return response.header.revision

    async def publish(self, command, generation):
        ownership = self._ownership
        if ownership is None or ownership.rev != generation:
            raise PermissionError("Playback leadership was lost.")
        start_index = self._ownership_index if self._ownership_index is not None else self._endpoint_index
        # A failed RPC can leave the outcome unknown. Avoid replaying an older intent.
        for offset in range(len(self._channels)):
            idx = (start_index + offset) % len(self._channels)
            try:
                revision = await self._guarded_put(self._channels[idx], ownership, self._key, command)
                self._ownership_index = idx
                return revision
            except PermissionError:
                if self._ownership is ownership:
                    self._ownership = None
                    self._ownership_index = None
                raise
            except grpc.aio.AioRpcError as exc:
                if exc.code() != grpc.StatusCode.UNAVAILABLE or offset == len(self._channels) - 1:
                    raise

    async def _keep_alive(self, lease_id, ttl, start_index):
        idx = start_index
        deadline = time.monotonic() + ttl
        stream = None
        try:
            while time.monotonic() < deadline:
                if stream is None or stream.done():
                    stream = rpc.LeaseStub(self._channels[idx]).LeaseKeepAlive()
                try:
                    step_timeout = min(ttl / 3, max(deadline - time.monotonic(), 0.2))
                    await asyncio.wait_for(
                        stream.write(pb.LeaseKeepAliveRequest(id=lease_id)), timeout=step_timeout,
                    )
                    response = await asyncio.wait_for(stream.read(), timeout=step_timeout)
                    if response is grpc.aio.EOF:
                        raise EOFError("etcd keepalive stream closed")
                    if response.ttl <= 0:
                        return
                    deadline = time.monotonic() + response.ttl
                    if self._ownership is not None:
                        self._ownership_index = idx
                    await asyncio.sleep(response.ttl / 3)
                except (grpc.aio.AioRpcError, TimeoutError, asyncio.InvalidStateError, EOFError):
                    stream.cancel()
                    stream = None
                    idx = (idx + 1) % len(self._channels)
                    await asyncio.sleep(0.2)
        finally:
            if stream is not None:
                stream.cancel()

    async def _campaign(self, idx, node_id, address):
        channel = self._channels[idx]
        leases = rpc.LeaseStub(channel)
        grant = await leases.LeaseGrant(pb.LeaseGrantRequest(ttl=LEASE_TTL), timeout=3)
        if grant.id == 0 or grant.ttl <= 0:
            raise RuntimeError("etcd did not grant an election lease")
        keeper = asyncio.create_task(self._keep_alive(grant.id, grant.ttl, idx))
        candidacy = None
        try:
            registration = self._players_prefix + node_id.encode()
            result = await self._put_if_created_at(
                channel, registration, 0, registration, address, lease=grant.id,
            )
            if not result.succeeded:
                self.registration_conflict = True
                raise PermissionError(f"Player ID {node_id!r} is already registered.")
            self.registration_conflict = False
            candidacy = asyncio.ensure_future(election_rpc.ElectionStub(channel).Campaign(
                election.CampaignRequest(name=self._election, lease=grant.id, value=node_id.encode()),
            ))
            done, _ = await asyncio.wait((keeper, candidacy), return_when=asyncio.FIRST_COMPLETED)
            if keeper in done:
                await keeper
                return
            ownership = (await candidacy).leader
            if not ownership.key or ownership.rev <= 0:
                raise RuntimeError("etcd did not return an election key")
            if keeper.done():
                return
            self._ownership = ownership
            self._ownership_index = idx
            await self._guarded_put(
                channel, ownership, self._leader_key,
                {"node_id": node_id, "generation": ownership.rev}, lease=grant.id,
            )
            await keeper
        finally:
            revoke_start = self._ownership_index if self._ownership_index is not None else idx
            self._ownership = None
            self._ownership_index = None
            keeper.cancel()
            if candidacy is not None:
                candidacy.cancel()
                await asyncio.gather(keeper, candidacy, return_exceptions=True)
            else:
                await asyncio.gather(keeper, return_exceptions=True)
            for offset in range(len(self._channels)):
                ridx = (revoke_start + offset) % len(self._channels)
                try:
                    await rpc.LeaseStub(self._channels[ridx]).LeaseRevoke(
                        pb.LeaseRevokeRequest(id=grant.id), timeout=1,
                    )
                    break
                except grpc.aio.AioRpcError as exc:
                    if exc.code() != grpc.StatusCode.UNAVAILABLE:
                        # If etcd is unreachable, the lease expires on its own.
                        break

    async def campaign(self, node_id, address):
        idx = 0
        while True:
            try:
                await self._campaign(idx, node_id, address)
            except asyncio.CancelledError:
                raise
            except (grpc.aio.AioRpcError, TimeoutError, PermissionError, RuntimeError, asyncio.InvalidStateError) as exc:
                logging.warning("etcd election session ended: %s", exc)
            except Exception as exc:
                logging.exception("Unexpected error in etcd election loop: %s", exc)
            idx = (idx + 1) % len(self._channels)
            await asyncio.sleep(1)

    def _apply_registration(self, key, value):
        try:
            node_id = key[len(self._players_prefix):].decode()
            if value is None:
                self.players.pop(node_id, None)
            else:
                address = json.loads(value)
                if not isinstance(address, str) or not address:
                    raise ValueError("Invalid player address")
                self.players[node_id] = address
        except ValueError as exc:
            logging.warning("Ignoring invalid player registration: %s", exc)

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
                await self._refresh_endpoints(channel)
                values = {entry.key: entry for entry in snapshot.kvs}
                self.players.clear()
                for key, entry in values.items():
                    if key.startswith(self._players_prefix):
                        self._apply_registration(key, entry.value)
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
                            elif event.kv.key.startswith(self._players_prefix):
                                self._apply_registration(event.kv.key, value)
                                if not deleted:
                                    await self._refresh_endpoints(channel)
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
