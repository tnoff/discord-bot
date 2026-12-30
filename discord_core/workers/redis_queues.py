'''
Redis-backed implementations of BundleStore and WorkQueue.

These require the redis optional dependency and a running RedisManager.
The inner RedisDispatchQueue is created lazily on first use so that
RedisWorkQueue can be constructed before redis_manager.start() is called.
'''
from contextlib import AbstractAsyncContextManager
import json

import redis.asyncio as aioredis

from discord_core.clients.redis_client import RedisManager

from discord_core.interfaces.dispatch_protocols import BundleStore, QueueStats, WorkQueue
from discord_core.interfaces.result_queue import DownloadResultQueue
from discord_core.utils.dispatch_queue import RedisDispatchQueue, lane_for
from discord_core.utils.sharding import check_shard_index, shard_of

BUNDLE_KEY_PREFIX = 'discord_bot:bundle:'
BUNDLE_TTL_SECONDS = 86400  # 1 day — fallback expiry for orphaned bundles


async def save_bundle(client: aioredis.Redis, key: str, bundle_dict: dict) -> None:
    '''Persist *bundle_dict* under *key* in Redis with a 1-day TTL.'''
    await client.set(f'{BUNDLE_KEY_PREFIX}{key}', json.dumps(bundle_dict), ex=BUNDLE_TTL_SECONDS)


async def delete_bundle(client: aioredis.Redis, key: str) -> None:
    '''Remove the bundle stored under *key* from Redis.'''
    await client.delete(f'{BUNDLE_KEY_PREFIX}{key}')


async def load_bundle(client: aioredis.Redis, key: str) -> dict | None:
    '''Return the bundle dict stored under *key*, or None if not found.'''
    raw = await client.get(f'{BUNDLE_KEY_PREFIX}{key}')
    return json.loads(raw) if raw else None


async def load_all_bundles(client: aioredis.Redis) -> dict[str, dict]:
    '''Return all persisted bundles keyed by their bundle key (prefix stripped).'''
    keys = [k async for k in client.scan_iter(f'{BUNDLE_KEY_PREFIX}*')]
    if not keys:
        return {}
    values = await client.mget(*keys)
    return {
        key[len(BUNDLE_KEY_PREFIX):]: json.loads(raw)
        for key, raw in zip(keys, values)
        if raw
    }


class RedisBundleStore(BundleStore):
    '''BundleStore backed by Redis via the shared RedisManager.'''

    def __init__(self, manager: RedisManager):
        self._manager = manager

    async def save(self, key: str, bundle_dict: dict) -> None:
        await save_bundle(self._manager.client, key, bundle_dict)

    async def delete(self, key: str) -> None:
        await delete_bundle(self._manager.client, key)

    async def load(self, key: str) -> dict | None:
        return await load_bundle(self._manager.client, key)

    async def load_all(self) -> dict[str, dict]:
        return await load_all_bundles(self._manager.client)


class RedisWorkQueue(WorkQueue):
    '''
    WorkQueue backed by RedisDispatchQueue.

    With one shard (the default) everything goes through the one queue. With ``shard_count`` above one, this pod
    still serves only its own ``shard_id`` (``dequeue``, ``serving`` and ``recover``), but an item is put on the
    queue of the shard its guild belongs to (``shard_of``), whichever pod accepted the request: the HTTP server is
    stateless, and the delete sweeper queues a due delete in its guild's shard the same way. The keys that are not
    per guild (results, locks, tombstones, bundle notes) are shared by every shard.
    '''

    def __init__(self, manager: RedisManager, shard_id: int, process_id: str, shard_count: int = 1):
        check_shard_index(shard_id, shard_count)
        self._manager = manager
        self._shard_id = shard_id
        self._shard_count = shard_count
        self._process_id = process_id
        self._queues: dict[int, RedisDispatchQueue] = {}

    def _queue_of(self, shard_id: int) -> RedisDispatchQueue:
        if shard_id not in self._queues:
            self._queues[shard_id] = RedisDispatchQueue(self._manager.client, shard_id, self._process_id)
        return self._queues[shard_id]

    def _get_queue(self) -> RedisDispatchQueue:
        '''The queue of this pod's own shard.'''
        return self._queue_of(self._shard_id)

    def _queue_for(self, payload: dict) -> RedisDispatchQueue:
        '''The queue of the shard the item's guild belongs to (shard 0 for an item that names none).'''
        return self._queue_of(shard_of(int(lane_for(payload)), self._shard_count))

    async def enqueue(self, member: str, payload: dict, priority: int) -> None:
        await self._queue_for(payload).enqueue(member, payload, priority)

    async def enqueue_unique(self, member: str, payload: dict, priority: int,
                             overwrite: bool = True) -> None:
        await self._queue_for(payload).enqueue_unique(member, payload, priority, overwrite=overwrite)

    async def dequeue(self, timeout: float = 1.0) -> tuple[str, dict] | None:
        return await self._get_queue().dequeue(timeout)

    async def stats(self) -> QueueStats:
        '''What every shard holds, not only this pod's: each pod reports the same figures, so ``max by`` reads right.'''
        every = [await self._queue_of(shard).stats() for shard in range(self._shard_count)]
        return QueueStats(waiting=sum(s.waiting for s in every), held=sum(s.held for s in every),
                          oldest_wait_seconds=max(s.oldest_wait_seconds for s in every))

    def serving(self, payload: dict) -> AbstractAsyncContextManager:
        return self._get_queue().serving(payload)

    async def recover(self) -> int:
        return await self._get_queue().recover()

    async def acquire_lock(self, bundle_key: str) -> bool:
        return await self._get_queue().acquire_lock(bundle_key)

    async def release_lock(self, bundle_key: str) -> None:
        await self._get_queue().release_lock(bundle_key)

    async def tombstone(self, bundle_key: str) -> None:
        await self._get_queue().tombstone(bundle_key)

    async def is_tombstoned(self, bundle_key: str) -> bool:
        return await self._get_queue().is_tombstoned(bundle_key)

    async def note_bundle_guild(self, bundle_key: str, guild_id: int) -> None:
        await self._get_queue().note_bundle_guild(bundle_key, guild_id)

    async def take_bundle_guild(self, bundle_key: str) -> int | None:
        return await self._get_queue().take_bundle_guild(bundle_key)

    async def store_result(self, request_id: str, result: dict) -> None:
        await self._get_queue().store_result(request_id, result)

    async def get_result(self, request_id: str) -> dict | None:
        return await self._get_queue().get_result(request_id)


RESULT_QUEUE_KEY = 'discord_bot:broker:results'


class _RedisResultQueue:
    '''Shared single-Redis-list backing for the bot-ready result queues.

    Push -> LPUSH the JSON-serialised model.  Multiple broker pods share the same key and a pod
    restart doesn't lose pending work; the broker's download-result worker claims from the list
    (download_result_claims), so nothing here pops it.
    '''

    def __init__(self, manager: RedisManager, key: str):
        self._manager = manager
        self._key = key

    async def put(self, item) -> None:
        '''LPUSH the JSON-serialised item onto the shared list.'''
        await self._manager.client.lpush(self._key, item.model_dump_json())

    async def depth(self) -> int:
        '''LLEN the shared list — the true bot-ready backlog across pods.'''
        return await self._manager.client.llen(self._key)

    async def head(self) -> str | None:
        '''The oldest result: pushes go on the left and the claims take from the right.'''
        return await self._manager.client.lindex(self._key, -1)


class RedisDownloadResultQueue(_RedisResultQueue, DownloadResultQueue):
    '''DownloadResultQueue backed by a single Redis list shared across broker pods.'''

    def __init__(self, manager: RedisManager, key: str = RESULT_QUEUE_KEY):
        super().__init__(manager, key)
