'''
A Redis work queue whose items are leased, not popped (#1356).

The search pod's other queue (redis_youtube_music_search_worker) pops: GET+DEL, no lease, so a pod
killed between the pop and the finish loses the item. That is acceptable for a search that the
broker's result loop retries, but not for a `!play` input or one track of a playlist, where the loss
is exactly the stranded half-queued bundle this work exists to remove. Here a worker CLAIMS an item
for a lease, ACKs it when done, and an item whose lease runs out is handed to the next claimer.

Redis schema (all keys under `<prefix>:`):
    item:{id}        STRING  payload (TTL fallback, so an abandoned item eventually expires)
    seen:{id}        STRING  '1' once the id was ever put (TTL); makes put() idempotent past an ack
    pending          ZSET    id -> score (lower is claimed first)
    leased           ZSET    id -> lease deadline, epoch seconds
    deliveries       HASH    id -> how many times the item has been handed out

Atomicity is a short-lived SET NX lock over claim(), as in the other Redis queues here: the pinned
fakeredis test stack has no Lua, so there is no EVAL script to lean on.
'''
import asyncio
import time
from dataclasses import dataclass

from discord_core.clients.redis_client import RedisManager
from discord_core.workers.redis_guild_queue import redis_pop_lock
from discord_core.workers.wake_signal import WakeSignal

from discord_search.workers.wake_hint import notify_quietly

# Longest an idle worker waits for a wake token before it claims anyway. A submit or a release leaves a
# token, so this only has to cover what becomes claimable by time: a lease that ran out.
IDLE_WAIT_SECONDS = 5.0
ITEM_TTL_SECONDS = 86400
SEEN_TTL_SECONDS = 86400


@dataclass(frozen=True)
class Claim:
    '''One claimed item: what to work on, and how many times it has been handed out (this one included).'''
    item_id: str
    payload: str
    deliveries: int


class RedisLeaseQueue:
    '''Claim / lease / ack over Redis, for items that must not be lost with the pod that holds them.'''

    def __init__(self, redis_manager: RedisManager, prefix: str):
        '''
        redis_manager : Owns the shared Redis connection
        prefix : Key namespace of this queue, e.g. `discord_bot:search_input`
        '''
        self._manager = redis_manager
        self._prefix = prefix
        self._wake = WakeSignal(redis_manager, f'{prefix}:wake')

    @property
    def _client(self):
        return self._manager.client

    def _key(self, *parts: str) -> str:
        return ':'.join((self._prefix, *parts))

    @staticmethod
    def _now() -> float:
        return time.time()

    async def wait_for_work(self, stop_event: asyncio.Event) -> None:
        '''
        Wait out an empty queue: until a put or a release leaves a token, shutdown, or IDLE_WAIT_SECONDS.

        The caller claims again afterwards whichever it was, so a token is only ever a hint.
        '''
        await self._wake.wait(IDLE_WAIT_SECONDS, stop_event)

    async def put(self, item_id: str, payload: str, score: float | None = None) -> bool:
        '''
        Store an item, once per id. Returns False when the id was already put, however long ago, so a
        retried submit and a redelivered input are told apart from new work.
        '''
        if not await self._client.set(self._key('seen', item_id), '1', nx=True, ex=SEEN_TTL_SECONDS):
            return False
        await self._client.set(self._key('item', item_id), payload, ex=ITEM_TTL_SECONDS)
        await self._client.zadd(self._key('pending'), {item_id: self._now() if score is None else score})
        await notify_quietly(self._wake)
        return True

    async def claim(self, lease_seconds: float) -> Claim | None:
        '''
        Hand out the next item for `lease_seconds`, or None when nothing is waiting.

        Items whose lease has run out go back to the front of the line first. They keep the score they
        are re-queued with here, which is "now", so a poison item does not starve fresh work.
        '''
        async with redis_pop_lock(self._client, self._key('claimlock')):
            await self._reap_expired()
            while True:
                popped = await self._client.zpopmin(self._key('pending'), 1)
                if not popped:
                    return None
                item_id = popped[0][0]
                payload = await self._client.get(self._key('item', item_id))
                if payload is None:
                    # The payload TTL'd away: nothing left to work on.
                    await self._client.hdel(self._key('deliveries'), item_id)
                    continue
                deliveries = await self._client.hincrby(self._key('deliveries'), item_id, 1)
                await self._client.zadd(self._key('leased'), {item_id: self._now() + lease_seconds})
                return Claim(item_id, payload, int(deliveries))

    async def _reap_expired(self) -> None:
        '''Return every item whose lease is over to the pending set.'''
        expired = await self._client.zrangebyscore(self._key('leased'), '-inf', self._now())
        for item_id in expired:
            await self._client.zrem(self._key('leased'), item_id)
            await self._client.zadd(self._key('pending'), {item_id: self._now()})

    async def ack(self, item_id: str) -> None:
        '''The item is done: forget it. Its `seen` mark stays, so a late duplicate put is still a duplicate.'''
        await self._client.zrem(self._key('leased'), item_id)
        await self._client.delete(self._key('item', item_id))
        await self._client.hdel(self._key('deliveries'), item_id)

    async def release(self, item_id: str) -> None:
        '''
        Put a claimed item back without counting the claim, for a worker stopped gracefully mid-item.

        A shutdown is not the item's fault, so it must not move a poison-cap count toward FAILED.
        '''
        if await self._client.zrem(self._key('leased'), item_id):
            await self._client.hincrby(self._key('deliveries'), item_id, -1)
            await self._client.zadd(self._key('pending'), {item_id: self._now()})
            await notify_quietly(self._wake)

    async def oldest_waiting_age(self) -> float:
        '''Seconds the longest-waiting pending item has waited, 0 when nothing is pending, for a gauge.'''
        oldest = await self._client.zrange(self._key('pending'), 0, 0, withscores=True)
        if not oldest:
            return 0.0
        return max(0.0, self._now() - oldest[0][1])

    async def depth(self) -> tuple[int, int]:
        '''(waiting, leased) item counts, for a gauge.'''
        return (await self._client.zcard(self._key('pending')),
                await self._client.zcard(self._key('leased')))
