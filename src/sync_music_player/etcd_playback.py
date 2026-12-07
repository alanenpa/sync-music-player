import asyncio
from contextlib import suppress
import json
import logging
import time

import grpc

from sync_music_player.rpc.generated import etcd_playback_pb2 as pb
from sync_music_player.rpc.generated import etcd_playback_pb2_grpc as rpc

DEFAULT_KEY = "/sync-player/playback/current"
DEFAULT_LEASE_TTL = 5
PREFER_LEADER_DELAY_S = 1.5
_CHANNEL_OPTIONS = (
    ("grpc.keepalive_time_ms", 30_000),
    ("grpc.initial_reconnect_backoff_ms", 500),
    ("grpc.min_reconnect_backoff_ms", 500),
    ("grpc.max_reconnect_backoff_ms", 1_000),
)


def _parse_leader(value):
    if not value:
        return None, None
    try:
        data = json.loads(value)
        return (data.get("leader_id"), data.get("address")) if isinstance(data, dict) else (None, None)
    except (ValueError, TypeError):
        return None, None


class EtcdPlayback:
    """Publish playback state, follow updates, and run leader election via etcd v3."""

    def __init__(self, endpoints, key, leader_key=None):
        self._key = key.encode()
        self._leader_key = (leader_key or f"{key.rstrip('/')}/leader").encode()
        self._endpoints = endpoints
        self._channels = [grpc.aio.insecure_channel(ep, options=_CHANNEL_OPTIONS) for ep in endpoints]
        self._endpoint_index = 0
        self._lease_id = None
        self._lease_lost = asyncio.Event()
        self.watching_endpoint = None

    async def _request(self, call):
        start_index = self._endpoint_index
        for offset in range(len(self._channels)):
            idx = (start_index + offset) % len(self._channels)
            try:
                response = await call(self._channels[idx])
                self._endpoint_index = idx
                return response
            except grpc.aio.AioRpcError as exc:
                if exc.code() != grpc.StatusCode.UNAVAILABLE or offset == len(self._channels) - 1:
                    self._endpoint_index = (idx + 1) % len(self._channels)
                    raise

    async def _revoke(self, lease_id):
        if not lease_id:
            return
        with suppress(Exception):
            await self._request(
                lambda ch: rpc.LeaseStub(ch).LeaseRevoke(pb.LeaseRevokeRequest(ID=lease_id), timeout=2)
            )

    async def publish(self, command):
        lease_id = self._lease_id
        if not lease_id:
            raise PermissionError("Not holding leader lease.")
        request = pb.TxnRequest(
            compare=[pb.Compare(result=pb.Compare.EQUAL, target=pb.Compare.LEASE, key=self._leader_key, lease=lease_id)],
            success=[pb.RequestOp(request_put=pb.PutRequest(key=self._key, value=json.dumps(command).encode()))],
        )
        # A timed-out write may have succeeded. Retrying could overwrite a newer command.
        response = await self._request(lambda ch: rpc.KVStub(ch).Txn(request, timeout=3))
        if not response.succeeded:
            if self._lease_id == lease_id:
                self._lease_id = None
                self._lease_lost.set()
            raise PermissionError("Lost leader lease.")
        return response.header.revision

    async def resign(self):
        lease_id, self._lease_id = self._lease_id, None
        self._lease_lost.set()
        await self._revoke(lease_id)

    async def _watch_loop(self, key, on_change, *, set_watching=False):
        last_revision = None
        while True:
            idx = self._endpoint_index
            channel, endpoint = self._channels[idx], self._endpoints[idx]
            try:
                # Read current state, then watch from the next revision.
                snapshot = await rpc.KVStub(channel).Range(pb.RangeRequest(key=key), timeout=3)
                current = snapshot.kvs[0] if snapshot.kvs else None
                revision = current.mod_revision if current else 0
                if revision != last_revision:
                    await on_change(current.value if current else None, from_snapshot=True)
                    last_revision = revision
                watch = rpc.WatchStub(channel).Watch()
                try:
                    await watch.write(pb.WatchRequest(create_request=pb.WatchCreateRequest(
                        key=key, start_revision=snapshot.header.revision + 1,
                    )))
                    async for response in watch:
                        if response.canceled:
                            logging.warning(f"etcd watch canceled: {response.cancel_reason}")
                            break
                        if response.created and set_watching:
                            self.watching_endpoint = endpoint
                        if response.events:
                            event = response.events[-1]
                            deleted = event.type == pb.PlaybackEvent.DELETE
                            await on_change(None if deleted else event.kv.value, from_snapshot=False)
                            last_revision = 0 if deleted else event.kv.mod_revision
                finally:
                    if set_watching:
                        self.watching_endpoint = None
                    watch.cancel()
            except grpc.aio.AioRpcError as exc:
                logging.warning(f"etcd playback connection failed: {exc.details()}")
            except Exception as exc:
                logging.exception(f"Unexpected error in etcd playback loop: {exc}")
            if self._endpoint_index == idx:
                self._endpoint_index = (idx + 1) % len(self._channels)
            await asyncio.sleep(1)

    async def follow(self, apply_playback):
        await self._watch_loop(self._key, apply_playback, set_watching=True)

    async def _hold_lease(self, lease_id, ttl):
        interval, deadline, stream = max(ttl / 3.0, 0.5), time.monotonic() + ttl, None
        try:
            while self._lease_id == lease_id and time.monotonic() < deadline:
                if stream is None or stream.done():
                    stream = rpc.LeaseStub(self._channels[self._endpoint_index]).LeaseKeepAlive()
                try:
                    step_timeout = min(interval, max(deadline - time.monotonic(), 0.2))
                    await asyncio.wait_for(stream.write(pb.LeaseKeepAliveRequest(ID=lease_id)), timeout=step_timeout)
                    resp = await asyncio.wait_for(stream.read(), timeout=step_timeout)
                    if resp is grpc.aio.EOF:
                        raise EOFError("etcd keepalive stream closed")
                    if resp.TTL <= 0:
                        return
                    deadline = time.monotonic() + resp.TTL
                    with suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(self._lease_lost.wait(), timeout=min(interval, max(resp.TTL / 3.0, 0.2)))
                except (grpc.aio.AioRpcError, asyncio.TimeoutError, asyncio.InvalidStateError, EOFError):
                    stream.cancel()
                    stream = None
                    self._endpoint_index = (self._endpoint_index + 1) % len(self._channels)
                    await asyncio.sleep(0.2)
        finally:
            if stream is not None:
                stream.cancel()

    async def _campaign(self, node_id, address, ttl):
        grant = await self._request(lambda ch: rpc.LeaseStub(ch).LeaseGrant(pb.LeaseGrantRequest(TTL=ttl), timeout=3))
        lease_id, granted_ttl = grant.ID, grant.TTL or ttl
        txn = await self._request(lambda ch: rpc.KVStub(ch).Txn(pb.TxnRequest(
            compare=[pb.Compare(result=pb.Compare.EQUAL, target=pb.Compare.CREATE, key=self._leader_key, create_revision=0)],
            success=[pb.RequestOp(request_put=pb.PutRequest(
                key=self._leader_key, value=json.dumps({"leader_id": node_id, "address": address}).encode(), lease=lease_id,
            ))],
        ), timeout=3))
        if txn.succeeded:
            return lease_id, granted_ttl
        await self._revoke(lease_id)
        return None, 0

    async def run_election(self, node_id, *, address=None, prefer_leader=False, on_leader_change=None, ttl=DEFAULT_LEASE_TTL):
        observed_leader, observed_address, holding_lease, last_emitted = None, None, False, ()
        state_changed, initial_delay = asyncio.Event(), not prefer_leader

        async def sync_role():
            nonlocal last_emitted
            current = (node_id, address, True) if holding_lease else (
                (None, None, False) if observed_leader == node_id else (observed_leader, observed_address, False)
            )
            if current != last_emitted:
                last_emitted = current
                if on_leader_change is not None:
                    await on_leader_change(*current)

        async def on_leader_value(value, from_snapshot=False):
            nonlocal observed_leader, observed_address, initial_delay
            observed_leader, observed_address = _parse_leader(value)
            if observed_leader is not None:
                initial_delay = False
            await sync_role()
            state_changed.set()

        watch_task = asyncio.create_task(self._watch_loop(self._leader_key, on_leader_value))
        try:
            while True:
                state_changed.clear()
                if observed_leader is not None:
                    await state_changed.wait()
                    continue
                if initial_delay:
                    initial_delay = False
                    await asyncio.sleep(PREFER_LEADER_DELAY_S)
                    if observed_leader is not None:
                        continue
                try:
                    lease_id, granted_ttl = await self._campaign(node_id, address, ttl)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logging.warning(f"Leader campaign failed: {exc}")
                    await asyncio.sleep(1)
                    continue
                if lease_id is None:
                    if observed_leader is None:
                        with suppress(asyncio.TimeoutError):
                            await asyncio.wait_for(state_changed.wait(), timeout=1.0)
                    continue
                self._lease_lost.clear()
                self._lease_id, holding_lease = lease_id, True
                await sync_role()
                try:
                    await self._hold_lease(lease_id, granted_ttl)
                except asyncio.CancelledError:
                    holding_lease = False
                    raise
                except Exception as exc:
                    logging.exception(f"Unexpected error holding leader lease: {exc}")
                holding_lease = False
                lost_lease, self._lease_id = self._lease_id, None
                await sync_role()
                await self._revoke(lost_lease)
        finally:
            watch_task.cancel()
            await asyncio.gather(watch_task, return_exceptions=True)

    async def close(self):
        await asyncio.gather(*(channel.close() for channel in self._channels))
