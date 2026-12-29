'''
Claims over a Redis queue whose pop deletes the request: a kill mid-item costs a repeat, not the item.

The downloader and the YouTube Music search worker pop a request off a per-guild queue, delete its payload and
work on it from memory. A pod killed meanwhile (OOM, node loss) took the request with it, and the broker kept the
request ``in_flight`` until its 24 h expiry. A claim keeps the item in Redis for as long as it is being worked:

- ``claim`` is written as the request is popped: its payload under ``{prefix}:claim:{id}`` and its expiry in the
  ``{prefix}:claims`` sorted set, with ``{prefix}:deliveries`` counting the takes.
- ``holding`` keeps the expiry ahead of now while the worker runs the item, and removes the claim when it ends
  cleanly (or is cancelled, which puts the request back itself). It leaves the claim alone when the worker raises,
  so the reaper tries the request again.
- ``reap`` hands every request whose expiry passed to a callback to queue again, and only then forgets the claim, so
  a reaper killed halfway leaves the claim for the next reap. One taken ``max_deliveries`` times without finishing
  is dropped and logged, and handed to a second callback so its owner can be told.

Delivery is at-least-once: a worker that stalls past the lease without dying can have its request run twice.
'''
import asyncio
from contextlib import asynccontextmanager, suppress
import logging
import time
from typing import Awaitable, Callable

from discord_core.clients.redis_client import RedisManager

logger = logging.getLogger(__name__)

DEFAULT_LEASE_SECONDS = 60.0
DEFAULT_MAX_DELIVERIES = 3
DEFAULT_REAP_INTERVAL_SECONDS = 30.0
_REAP_BATCH = 50
# The payload outlives any lease; this only bounds one the reaper never reached.
_CLAIM_TTL_SECONDS = 86400
# One reaper at a time per claim: the first to set ``{prefix}:reaping:{id}`` queues the request again, and the key
# lapses on its own, so a reaper killed halfway is not waited on for long.
_REAP_LOCK_SECONDS = 30


class ClaimedPops:
    '''Claim, hold, ack and reap for one queue's requests. ``prefix`` namespaces every key it writes.'''

    def __init__(self, redis_manager: RedisManager, prefix: str, lease_seconds: float = DEFAULT_LEASE_SECONDS,
                 max_deliveries: int = DEFAULT_MAX_DELIVERIES,
                 reap_interval_seconds: float = DEFAULT_REAP_INTERVAL_SECONDS):
        self._manager = redis_manager
        self._claims_key = f'{prefix}:claims'
        self._claim_prefix = f'{prefix}:claim:'
        self._deliveries_key = f'{prefix}:deliveries'
        self._reaping_prefix = f'{prefix}:reaping:'
        self._lease = lease_seconds
        self._max_deliveries = max_deliveries
        self._reap_interval = reap_interval_seconds
        self._next_reap = 0.0

    async def claim(self, request_id: str, raw: str) -> None:
        '''Record the request just popped, with its payload, for ``lease_seconds``.'''
        client = self._manager.client
        await client.set(f'{self._claim_prefix}{request_id}', raw, ex=_CLAIM_TTL_SECONDS)
        await client.zadd(self._claims_key, {request_id: time.time() + self._lease})
        await client.hincrby(self._deliveries_key, request_id, 1)

    async def ack(self, request_id: str) -> None:
        '''The request is finished, or put back by its worker: forget the claim and its delivery count.'''
        client = self._manager.client
        await client.zrem(self._claims_key, request_id)
        await client.delete(f'{self._claim_prefix}{request_id}')
        await client.hdel(self._deliveries_key, request_id)

    async def refresh(self, request_id: str) -> None:
        '''Push the claim's expiry out by a lease.'''
        # XX: a claim already acked or reaped is not brought back.
        await self._manager.client.zadd(self._claims_key, {request_id: time.time() + self._lease}, xx=True)

    async def _keep_alive(self, request_id: str) -> None:
        '''Push the expiry out four times per lease, until cancelled. A Redis error skips a beat, not the item.'''
        while True:
            await asyncio.sleep(self._lease / 4)
            try:
                await self.refresh(request_id)
            except Exception:
                logger.warning('Could not refresh the claim on %s, the next beat tries again', request_id,
                               exc_info=True)

    @asynccontextmanager
    async def holding(self, request_id: str):
        '''Keep the claim alive while the body runs. Ack on a clean exit or a cancel; keep it if the body raises.'''
        beat = asyncio.create_task(self._keep_alive(request_id))
        try:
            yield
        except asyncio.CancelledError:
            await self.ack(request_id)
            raise
        else:
            await self.ack(request_id)
        finally:
            beat.cancel()
            with suppress(asyncio.CancelledError):
                await beat

    async def reap(self, requeue: Callable[[str], Awaitable[None]],
                   drop: Callable[[str], Awaitable[None]] | None = None, force: bool = False) -> int:
        '''
        Hand each request whose claim expired to ``requeue(raw)`` and return how many were handed.

        Runs at most once per ``reap_interval_seconds`` unless ``force``. A request taken ``max_deliveries``
        times is logged and handed to ``drop(raw)`` instead, if given. A claim whose payload is gone is dropped
        silently.

        The claim is forgotten after ``requeue`` returns, not before: a reaper killed in between leaves it for
        the next reap, which queues the request again (the same request, the same place in its queue, so
        twice is not twice). A claim whose worker took the request again meanwhile is left alone.
        '''
        now = time.time()
        if not force and now < self._next_reap:
            return 0
        self._next_reap = now + self._reap_interval
        client = self._manager.client
        handed = 0
        expired = await client.zrangebyscore(self._claims_key, '-inf', now, start=0, num=_REAP_BATCH)
        for request_id in expired:
            score = await client.zscore(self._claims_key, request_id)
            if score is None or score > now:
                continue  # refreshed or acked since the range was read
            if not await client.set(f'{self._reaping_prefix}{request_id}', '1', nx=True, ex=_REAP_LOCK_SECONDS):
                continue  # another pod's reaper has it
            handed += await self._reap_one(request_id, now, requeue, drop)
            await client.delete(f'{self._reaping_prefix}{request_id}')
        return handed

    async def _reap_one(self, request_id: str, now: float, requeue: Callable[[str], Awaitable[None]],
                        drop: Callable[[str], Awaitable[None]] | None) -> int:
        '''Queue one lapsed claim again, or drop it. Returns 1 if it was handed to ``requeue``.'''
        client = self._manager.client
        claim_key = f'{self._claim_prefix}{request_id}'
        raw = await client.get(claim_key)
        deliveries = int(await client.hget(self._deliveries_key, request_id) or 0)
        if raw is None:
            await self._forget(request_id)
            return 0
        if deliveries >= self._max_deliveries:
            await self._forget(request_id)
            logger.error('Dropped %s, taken %d times without finishing: %s', request_id, deliveries, raw)
            if drop is not None:
                await drop(raw)
            return 0
        logger.warning('Putting back %s, its worker is gone (taken %d of %d times)', request_id, deliveries,
                       self._max_deliveries)
        await requeue(raw)
        score = await client.zscore(self._claims_key, request_id)
        if score is not None and score <= now:  # not taken again since
            await client.zrem(self._claims_key, request_id)
            await client.delete(claim_key)
        return 1

    async def _forget(self, request_id: str) -> None:
        '''Remove a claim and its delivery count.'''
        client = self._manager.client
        await client.zrem(self._claims_key, request_id)
        await client.delete(f'{self._claim_prefix}{request_id}')
        await client.hdel(self._deliveries_key, request_id)
