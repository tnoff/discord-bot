'''Tests for RedisBundleStore, RedisWorkQueue, and RedisDownloadResultQueue.'''
import pytest
import fakeredis.aioredis

from discord_core.clients.redis_client import RedisManager
from discord_core.interfaces.dispatch_protocols import WorkQueue
from discord_core.interfaces.result_queue import DownloadResultQueue

from discord_core.types.download import DownloadResult
from discord_core.workers.redis_queues import (
    RESULT_QUEUE_KEY,
    load_bundle,
    save_bundle,
    RedisBundleStore,
    RedisDownloadResultQueue,
    RedisWorkQueue,
)
from testing.download_result_queue_suite import DownloadResultQueueSuite
from testing.helpers import minimal_download_result


def _manager():
    '''Return a RedisManager backed by a fresh FakeRedis client.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    return RedisManager.from_client(client)


# ---------------------------------------------------------------------------
# load_bundle free function
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_load_bundle_returns_dict_when_present():
    '''load_bundle returns the stored dict when the key exists.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    bundle = {'guild_id': 1, 'channel_id': 2, 'sticky_messages': False, 'message_contexts': []}
    await save_bundle(client, 'k', bundle)
    result = await load_bundle(client, 'k')
    assert result == bundle


@pytest.mark.asyncio
async def test_load_bundle_returns_none_when_missing():
    '''load_bundle returns None when the key does not exist.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    assert await load_bundle(client, 'no-such-key') is None


# ---------------------------------------------------------------------------
# RedisBundleStore
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_redis_bundle_store_save_and_load():
    '''save then load returns the stored bundle dict.'''
    store = RedisBundleStore(_manager())
    bundle = {'guild_id': 1, 'channel_id': 10, 'sticky_messages': True, 'message_contexts': []}
    await store.save('k', bundle)
    assert await store.load('k') == bundle


@pytest.mark.asyncio
async def test_redis_bundle_store_load_missing_returns_none():
    '''load returns None for an unknown key.'''
    store = RedisBundleStore(_manager())
    assert await store.load('missing') is None


@pytest.mark.asyncio
async def test_redis_bundle_store_delete():
    '''delete removes the bundle so load returns None.'''
    store = RedisBundleStore(_manager())
    await store.save('k', {'x': 1})
    await store.delete('k')
    assert await store.load('k') is None


@pytest.mark.asyncio
async def test_redis_bundle_store_load_all():
    '''load_all returns all saved bundles.'''
    store = RedisBundleStore(_manager())
    b1 = {'guild_id': 1, 'channel_id': 1, 'sticky_messages': False, 'message_contexts': []}
    b2 = {'guild_id': 2, 'channel_id': 2, 'sticky_messages': False, 'message_contexts': []}
    await store.save('a', b1)
    await store.save('b', b2)
    result = await store.load_all()
    assert result == {'a': b1, 'b': b2}


# ---------------------------------------------------------------------------
# RedisWorkQueue
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_redis_work_queue_enqueue_and_dequeue():
    '''enqueue then dequeue returns the member and payload.'''
    q = RedisWorkQueue(_manager(), shard_id=0, process_id='test-pod')
    await q.enqueue('send:1', {'content': 'hello'}, priority=1)
    result = await q.dequeue(timeout=0.5)
    assert result is not None
    member, payload = result
    assert member == 'send:1'
    assert payload['content'] == 'hello'


@pytest.mark.asyncio
async def test_redis_work_queue_enqueue_unique_deduplicates():
    '''enqueue_unique skips a duplicate member already in the queue.'''
    q = RedisWorkQueue(_manager(), shard_id=0, process_id='test-pod')
    await q.enqueue_unique('mutable:k', {'v': 1}, priority=0)
    await q.enqueue_unique('mutable:k', {'v': 2}, priority=0)
    result = await q.dequeue(timeout=0.5)
    assert result is not None
    assert result[0] == 'mutable:k'
    assert await q.dequeue(timeout=0.1) is None


@pytest.mark.asyncio
async def test_redis_work_queue_holds_a_guild_while_serving_and_recovers():
    '''serving holds the item's guild for the block, and recover reports what it put back.'''
    q = RedisWorkQueue(_manager(), shard_id=0, process_id='test-pod')
    await q.enqueue('send:1', {'guild_id': 1}, priority=1)
    await q.enqueue('send:2', {'guild_id': 1}, priority=1)
    _, payload = await q.dequeue()
    async with q.serving(payload):
        assert await q.dequeue(timeout=0.05) is None
    assert (await q.dequeue())[0] == 'send:2'
    assert await q.recover() == 0


@pytest.mark.asyncio
async def test_redis_work_queue_reports_its_depth():
    '''stats counts the waiting items and the guild a worker holds.'''
    q = RedisWorkQueue(_manager(), shard_id=0, process_id='test-pod')
    await q.enqueue('send:1', {'guild_id': 1}, priority=1)
    await q.enqueue('send:2', {'guild_id': 1}, priority=1)
    await q.dequeue()
    stats = await q.stats()
    assert (stats.waiting, stats.held) == (1, 1)


@pytest.mark.asyncio
async def test_redis_work_queue_acquire_and_release_lock():
    '''acquire_lock returns True; release_lock releases it so it can be acquired again.'''
    q = RedisWorkQueue(_manager(), shard_id=0, process_id='test-pod')
    assert await q.acquire_lock('bundle-key') is True
    await q.release_lock('bundle-key')
    assert await q.acquire_lock('bundle-key') is True
    await q.release_lock('bundle-key')


@pytest.mark.asyncio
async def test_redis_work_queue_store_and_get_result():
    '''store_result then get_result returns the stored dict.'''
    q = RedisWorkQueue(_manager(), shard_id=0, process_id='test-pod')
    await q.store_result('req-42', {'data': 'ok'})
    assert await q.get_result('req-42') == {'data': 'ok'}


@pytest.mark.asyncio
async def test_redis_work_queue_get_result_missing_returns_none():
    '''get_result returns None for an unknown request_id.'''
    q = RedisWorkQueue(_manager(), shard_id=0, process_id='test-pod')
    assert await q.get_result('no-such-id') is None


@pytest.mark.asyncio
async def test_redis_work_queue_lazy_queue_creation():
    '''_get_queue creates the inner RedisDispatchQueue lazily on first call.'''
    q = RedisWorkQueue(_manager(), shard_id=0, process_id='test-pod')
    assert not q._queues  # pylint: disable=protected-access
    q._get_queue()  # pylint: disable=protected-access
    assert list(q._queues) == [0]  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# RedisDownloadResultQueue
# ---------------------------------------------------------------------------

class TestRedisDownloadResultQueue(DownloadResultQueueSuite):
    '''The shared download-result queue cases, against Redis.'''

    def make_queue(self):
        return RedisDownloadResultQueue(_manager())


async def _queued(manager) -> list[DownloadResult]:
    '''What is on the result list, oldest first (the end a claim takes from).'''
    raw = await manager.client.lrange(RESULT_QUEUE_KEY, 0, -1)
    return [DownloadResult.model_validate_json(item) for item in reversed(raw)]


@pytest.mark.asyncio
async def test_redis_download_result_queue_round_trip():
    '''put stores a structurally-identical DownloadResult on the shared list.'''
    manager = _manager()
    r = minimal_download_result()
    await RedisDownloadResultQueue(manager).put(r)
    (stored,) = await _queued(manager)
    assert str(stored.media_request.uuid) == str(r.media_request.uuid)
    assert stored.ytdlp_data == r.ytdlp_data


@pytest.mark.asyncio
async def test_redis_download_result_queue_fifo_order():
    '''The oldest put is first in line for a claim.'''
    manager = _manager()
    q = RedisDownloadResultQueue(manager)
    r1 = minimal_download_result()
    r2 = minimal_download_result()
    await q.put(r1)
    await q.put(r2)
    assert [str(r.media_request.uuid) for r in await _queued(manager)] == [
        str(r1.media_request.uuid), str(r2.media_request.uuid)]


@pytest.mark.asyncio
async def test_redis_download_result_queue_shared_across_instances():
    '''Two RedisDownloadResultQueue instances on the same manager share one backing list, so
    any broker pod sees what another pushed.'''
    manager = _manager()
    pod_a = RedisDownloadResultQueue(manager)
    pod_b = RedisDownloadResultQueue(manager)
    await pod_a.put(minimal_download_result())
    assert await pod_b.depth() == 1


def _pods(count: int):
    '''One RedisWorkQueue per shard over one Redis, as the dispatcher pods of a split dispatcher are.'''
    manager = _manager()
    return [RedisWorkQueue(manager, shard_id=i, process_id=f'pod-{i}', shard_count=count) for i in range(count)]


def _guild_in_shard(shard: int) -> int:
    '''A guild id that shard_of puts in the shard when there are two.'''
    return (shard << 22) | 1


@pytest.mark.asyncio
async def test_redis_work_queue_puts_an_item_on_its_guilds_shard_whichever_pod_took_the_request():
    '''Pod 0 accepts a request for a guild of shard 1: only pod 1 serves it.'''
    zero, one = _pods(2)
    guild = _guild_in_shard(1)
    await zero.enqueue('send:1', {'guild_id': guild}, priority=1)
    assert await zero.dequeue(timeout=0.05) is None
    taken = await one.dequeue(timeout=0.5)
    assert taken is not None and taken[0] == 'send:1'


@pytest.mark.asyncio
async def test_redis_work_queue_routes_enqueue_unique_the_same_way():
    '''The lock-retry and mutable-bundle path routes by guild too, and still collapses duplicates.'''
    zero, one = _pods(2)
    guild = _guild_in_shard(1)
    await zero.enqueue_unique('mutable:k', {'guild_id': guild, 'v': 1}, priority=0)
    await zero.enqueue_unique('mutable:k', {'guild_id': guild, 'v': 2}, priority=0)
    assert await zero.dequeue(timeout=0.05) is None
    assert (await one.dequeue(timeout=0.5))[0] == 'mutable:k'
    assert await one.dequeue(timeout=0.05) is None


@pytest.mark.asyncio
async def test_redis_work_queue_routes_a_guild_roles_call_by_its_params_guild():
    '''An item names its guild as params.guild_id for a guild-roles call; that is the guild routed on.'''
    zero, one = _pods(2)
    await zero.enqueue('roles:1', {'params': {'guild_id': _guild_in_shard(1)}}, priority=1)
    assert await zero.dequeue(timeout=0.05) is None
    assert (await one.dequeue(timeout=0.5))[0] == 'roles:1'


@pytest.mark.asyncio
async def test_redis_work_queue_sends_an_item_with_no_guild_to_shard_zero():
    '''A bot-wide item has no shard of its own: shard 0 serves it, from whichever pod it was posted to.'''
    zero, one = _pods(2)
    await one.enqueue('fetch:1', {'channel_id': 5}, priority=1)
    assert await one.dequeue(timeout=0.05) is None
    assert (await zero.dequeue(timeout=0.5))[0] == 'fetch:1'


@pytest.mark.asyncio
async def test_redis_work_queue_serves_each_shards_guilds_from_its_own_pod_only():
    '''Both shards have work; each pod takes only its own shard's.'''
    zero, one = _pods(2)
    await zero.enqueue('a', {'guild_id': _guild_in_shard(0)}, priority=1)
    await zero.enqueue('b', {'guild_id': _guild_in_shard(1)}, priority=1)
    assert (await zero.dequeue(timeout=0.5))[0] == 'a'
    assert await zero.dequeue(timeout=0.05) is None
    assert (await one.dequeue(timeout=0.5))[0] == 'b'


@pytest.mark.asyncio
async def test_redis_work_queue_stats_count_every_shard_from_every_pod():
    '''Each pod reports the whole dispatcher's depth, so a max across pods is the figure, as for one shard.'''
    zero, one = _pods(2)
    await zero.enqueue('a', {'guild_id': _guild_in_shard(0)}, priority=1)
    await zero.enqueue('b', {'guild_id': _guild_in_shard(1)}, priority=1)
    await zero.enqueue('c', {'guild_id': _guild_in_shard(1)}, priority=1)
    for pod in (zero, one):
        stats = await pod.stats()
        assert (stats.waiting, stats.held) == (3, 0)
    taken = await one.dequeue(timeout=0.5)
    async with one.serving(taken[1]):
        assert (await zero.stats()).held == 1


@pytest.mark.asyncio
async def test_redis_work_queue_one_shard_behaves_as_before():
    '''The default count is one: every guild is on the one queue.'''
    (only,) = _pods(1)
    await only.enqueue('a', {'guild_id': _guild_in_shard(1)}, priority=1)
    assert (await only.dequeue(timeout=0.5))[0] == 'a'


def test_redis_work_queue_refuses_a_shard_outside_its_count():
    '''A pod that is shard 2 of 2 would serve nothing.'''
    with pytest.raises(ValueError):
        RedisWorkQueue(_manager(), shard_id=2, process_id='pod', shard_count=2)


@pytest.mark.asyncio
async def test_a_work_queue_that_does_not_override_stats_reports_empty():
    '''The base stats is not abstract, so older queues stay WorkQueues; it reports nothing held or waiting.'''
    stats = await WorkQueue.stats(object())
    assert (stats.waiting, stats.held, stats.oldest_wait_seconds) == (0, 0, 0.0)


@pytest.mark.asyncio
async def test_redis_work_queue_shares_tombstones_and_bundle_guilds_between_instances():
    '''A note one pod's queue leaves is read by another's: both sit on the same Redis.'''
    manager = _manager()
    one = RedisWorkQueue(manager, shard_id=0, process_id='pod-one')
    two = RedisWorkQueue(manager, shard_id=0, process_id='pod-two')
    assert await two.is_tombstoned('request_bundle-1') is False
    await one.tombstone('request_bundle-1')
    assert await two.is_tombstoned('request_bundle-1') is True
    await one.note_bundle_guild('request_bundle-1', 7)
    assert await two.take_bundle_guild('request_bundle-1') == 7
    assert await two.take_bundle_guild('request_bundle-1') is None


@pytest.mark.asyncio
async def test_a_work_queue_that_does_not_override_the_notes_knows_none():
    '''The base notes are not abstract, so older queues stay WorkQueues; they behave as a lone pod would.'''
    await WorkQueue.tombstone(object(), 'k')
    await WorkQueue.note_bundle_guild(object(), 'k', 1)
    assert await WorkQueue.is_tombstoned(object(), 'k') is False
    assert await WorkQueue.take_bundle_guild(object(), 'k') is None


@pytest.mark.asyncio
async def test_the_result_queue_head_is_the_result_that_has_waited_longest():
    '''Pushes go on the left and the claims take from the right, so the oldest is the right end.'''
    queue = RedisDownloadResultQueue(_manager())
    assert await queue.head() is None
    first = minimal_download_result()
    second = minimal_download_result()
    await queue.put(first)
    await queue.put(second)
    assert await queue.head() == first.model_dump_json()


@pytest.mark.asyncio
async def test_a_result_queue_that_does_not_override_head_has_none():
    '''The base is not abstract: an older queue is still a DownloadResultQueue, and it reports no head.'''
    assert await DownloadResultQueue.head(object()) is None
