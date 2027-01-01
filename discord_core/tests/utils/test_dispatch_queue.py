'''Tests for RedisDispatchQueue — the Redis sorted-set work queue.'''
import asyncio
import json
from contextvars import Context
import time
from unittest.mock import AsyncMock

import pytest

from discord_core.utils.dispatch_queue import RedisDispatchQueue, dispatch_request_id, lane_for

_LANE_KEY = 'discord_bot:dispatch:lane:0:0'  # the lane of an item that names no guild
_READY_KEY = 'discord_bot:dispatch:ready:0'


# ---------------------------------------------------------------------------
# dispatch_request_id (module-level helper)
# ---------------------------------------------------------------------------

def test_dispatch_request_id_is_stable():
    '''Same params always produce the same ID.'''
    assert dispatch_request_id({'a': 1, 'b': 2}) == dispatch_request_id({'b': 2, 'a': 1})


def test_dispatch_request_id_differs_for_different_params():
    '''Different params produce different IDs.'''
    assert dispatch_request_id({'a': 1}) != dispatch_request_id({'a': 2})


# ---------------------------------------------------------------------------
# Static key helpers (lines 52, 57, 62)
# ---------------------------------------------------------------------------

def test_payload_key():
    '''payload_key returns the expected namespaced key.'''
    assert RedisDispatchQueue.payload_key('send:uuid-1') == 'discord_bot:dispatch:payload:send:uuid-1'


def test_result_key():
    '''result_key returns the expected namespaced key.'''
    assert RedisDispatchQueue.result_key('req-abc') == 'discord_bot:dispatch:result:req-abc'


def test_lock_key():
    '''lock_key returns the expected namespaced key.'''
    assert RedisDispatchQueue.lock_key('bundle-k') == 'discord_bot:dispatch:executing:bundle-k'


# ---------------------------------------------------------------------------
# _score (line 66)
# ---------------------------------------------------------------------------

def test_score_higher_urgency_yields_lower_score(dispatch_queue):
    '''priority=0 (HIGH) yields a lower score than priority=1 (NORMAL).'''
    assert dispatch_queue._score(0) < dispatch_queue._score(1)  # pylint: disable=protected-access


def test_scores_within_one_millisecond_still_keep_the_order_they_were_asked_in(dispatch_queue, mocker):
    '''Two sends in one millisecond must not tie: a tie is ordered by the member's random uuid.'''
    mocker.patch('discord_core.utils.dispatch_queue.time.time', return_value=1_800_000_000.5)
    scores = [dispatch_queue._score(1) for _ in range(5)]  # pylint: disable=protected-access
    assert scores == sorted(set(scores))
    assert scores[0] < dispatch_queue._score(2)  # pylint: disable=protected-access


def test_a_clock_that_steps_back_does_not_reorder_the_scores(dispatch_queue, mocker):
    '''The tick never goes backwards, so a clock correction cannot put a later message ahead of an earlier one.'''
    clock = mocker.patch('discord_core.utils.dispatch_queue.time.time', return_value=1_800_000_000.5)
    first = dispatch_queue._score(1)  # pylint: disable=protected-access
    clock.return_value = 1_799_999_999.0
    assert dispatch_queue._score(1) > first  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# enqueue_unique (lines 80-83)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_enqueue_unique_stores_payload_and_adds_member(dispatch_queue, redis_client):
    '''enqueue_unique writes the payload and adds the member to the sorted set.'''
    await dispatch_queue.enqueue_unique('mutable:k1', {'key': 'k1'}, priority=0)
    raw = await redis_client.get(RedisDispatchQueue.payload_key('mutable:k1'))
    assert json.loads(raw) == {'key': 'k1'}
    count = await redis_client.zcard(_LANE_KEY)
    assert count == 1


@pytest.mark.asyncio
async def test_enqueue_unique_nx_preserves_existing_position(dispatch_queue, redis_client):
    '''A second enqueue_unique for the same member does not change its queue position (NX).'''
    await dispatch_queue.enqueue_unique('mutable:dup', {'v': 1}, priority=0)
    score1 = await redis_client.zscore(_LANE_KEY, 'mutable:dup')
    await dispatch_queue.enqueue_unique('mutable:dup', {'v': 2}, priority=1)
    score2 = await redis_client.zscore(_LANE_KEY, 'mutable:dup')
    assert score1 == score2


@pytest.mark.asyncio
async def test_enqueue_unique_overwrites_payload_by_default(dispatch_queue, redis_client):
    '''By default enqueue_unique overwrites the payload so the newest content wins.'''
    await dispatch_queue.enqueue_unique('mutable:k', {'v': 1}, priority=0)
    await dispatch_queue.enqueue_unique('mutable:k', {'v': 2}, priority=1)
    raw = await redis_client.get(RedisDispatchQueue.payload_key('mutable:k'))
    assert json.loads(raw) == {'v': 2}


@pytest.mark.asyncio
async def test_enqueue_unique_no_overwrite_preserves_newer_payload(dispatch_queue, redis_client):
    '''overwrite=False (lock-retry) must not clobber a newer payload.

    Regression for the frozen-bundle bug: a stale in-progress payload re-set by the
    lock-retry path overwrote the newer "completed" render, freezing the status
    message and skipping the delete_after that would have removed it.
    '''
    await dispatch_queue.enqueue_unique('mutable:k', {'v': 'new'}, priority=0)
    await dispatch_queue.enqueue_unique('mutable:k', {'v': 'stale'}, priority=0, overwrite=False)
    raw = await redis_client.get(RedisDispatchQueue.payload_key('mutable:k'))
    assert json.loads(raw) == {'v': 'new'}


@pytest.mark.asyncio
async def test_enqueue_unique_no_overwrite_restores_absent_payload(dispatch_queue, redis_client):
    '''overwrite=False restores the payload when none is stored (e.g. deleted on dequeue).'''
    await dispatch_queue.enqueue_unique('mutable:k', {'v': 'retried'}, priority=0, overwrite=False)
    raw = await redis_client.get(RedisDispatchQueue.payload_key('mutable:k'))
    assert json.loads(raw) == {'v': 'retried'}


# ---------------------------------------------------------------------------
# enqueue (lines 90-93)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_enqueue_stores_payload_and_adds_member(dispatch_queue, redis_client):
    '''enqueue writes the payload and always adds a new sorted-set entry.'''
    await dispatch_queue.enqueue('send:uuid-1', {'content': 'hi'}, priority=0)
    raw = await redis_client.get(RedisDispatchQueue.payload_key('send:uuid-1'))
    assert json.loads(raw) == {'content': 'hi'}
    count = await redis_client.zcard(_LANE_KEY)
    assert count == 1


# ---------------------------------------------------------------------------
# dequeue (lines 106-119)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_dequeue_returns_member_and_payload(dispatch_queue):
    '''dequeue returns (member, payload) for an enqueued item.'''
    await dispatch_queue.enqueue('send:uuid-2', {'content': 'hello'}, priority=0)
    result = await dispatch_queue.dequeue(timeout=1.0)
    assert result is not None
    member, payload = result
    assert member == 'send:uuid-2'
    assert payload == {'content': 'hello'}


@pytest.mark.asyncio
async def test_dequeue_removes_item_from_queue(dispatch_queue, redis_client):
    '''dequeue removes the item from the sorted set.'''
    await dispatch_queue.enqueue('send:uuid-3', {'x': 1}, priority=0)
    await dispatch_queue.dequeue(timeout=1.0)
    count = await redis_client.zcard(_LANE_KEY)
    assert count == 0


@pytest.mark.asyncio
async def test_dequeue_returns_none_when_empty(dispatch_queue, mocker):
    '''dequeue returns None when the queue is empty (bzpopmin times out).'''
    mocker.patch.object(dispatch_queue._redis, 'bzpopmin',  # pylint: disable=protected-access
                        new=AsyncMock(return_value=None))
    result = await dispatch_queue.dequeue()
    assert result is None


@pytest.mark.asyncio
async def test_dequeue_returns_none_when_payload_expired(dispatch_queue, redis_client):
    '''dequeue returns None when the payload key has expired after bzpopmin.'''
    await dispatch_queue.enqueue('orphan:1', {'data': 'gone'}, priority=0)
    # Simulate payload expiry by deleting it before dequeue runs
    await redis_client.delete(RedisDispatchQueue.payload_key('orphan:1'))
    result = await dispatch_queue.dequeue(timeout=1.0)
    assert result is None


# ---------------------------------------------------------------------------
# acquire_lock / release_lock (lines 130, 133, 137)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_acquire_lock_returns_true_when_free(dispatch_queue):
    '''acquire_lock returns True for an uncontested lock.'''
    assert await dispatch_queue.acquire_lock('bundle-k') is True


@pytest.mark.asyncio
async def test_acquire_lock_returns_false_when_held(dispatch_queue):
    '''acquire_lock returns False when another pod holds the lock.'''
    await dispatch_queue.acquire_lock('bundle-k')
    assert await dispatch_queue.acquire_lock('bundle-k') is False


@pytest.mark.asyncio
async def test_release_lock_allows_reacquisition(dispatch_queue):
    '''release_lock deletes the lock so it can be re-acquired.'''
    await dispatch_queue.acquire_lock('bundle-k')
    await dispatch_queue.release_lock('bundle-k')
    assert await dispatch_queue.acquire_lock('bundle-k') is True


# ---------------------------------------------------------------------------
# store_result / get_result (lines 145, 151-152)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_store_and_get_result_roundtrip(dispatch_queue):
    '''store_result and get_result round-trip a result dict.'''
    payload = {'guild_id': 1, 'channel_id': 2, 'messages': []}
    await dispatch_queue.store_result('req-1', payload)
    result = await dispatch_queue.get_result('req-1')
    assert result == payload


@pytest.mark.asyncio
async def test_get_result_returns_none_when_missing(dispatch_queue):
    '''get_result returns None for an unknown request_id.'''
    result = await dispatch_queue.get_result('nonexistent-req')
    assert result is None


# ---------------------------------------------------------------------------
# Lanes: one queue per guild, one worker per guild
# ---------------------------------------------------------------------------

def _lane(guild_id):
    return f'discord_bot:dispatch:lane:0:{guild_id}'


def _serving(guild_id):
    return f'discord_bot:dispatch:serving:0:{guild_id}'


@pytest.mark.parametrize('payload, lane', [
    ({'guild_id': 7}, '7'),
    ({'guild_id': '7'}, '7'),
    ({'params': {'guild_id': 7}}, '7'),
    ({'guild_id': 7, 'params': {'guild_id': 8}}, '7'),
    ({'key': 'k'}, '0'),
    ({'params': None}, '0'),
])
def test_lane_for(payload, lane):
    '''An item's lane is its guild, from the top level or a guild-roles call's params, else the shared lane 0.'''
    assert lane_for(payload) == lane


@pytest.mark.asyncio
async def test_item_goes_to_its_guilds_lane_and_the_guild_is_ready(dispatch_queue, redis_client):
    '''An item is queued in its own guild's lane, and the guild waits in ready, scored by that item.'''
    await dispatch_queue.enqueue('send:a', {'guild_id': 7}, priority=1)
    assert await redis_client.zrange(_lane(7), 0, -1) == ['send:a']
    assert await redis_client.zscore(_READY_KEY, '7') == await redis_client.zscore(_lane(7), 'send:a')


@pytest.mark.asyncio
async def test_ready_is_scored_by_the_most_urgent_item(dispatch_queue, redis_client):
    '''A more urgent item arriving later moves the guild up, and a less urgent one leaves it where it is.'''
    await dispatch_queue.enqueue('send:normal', {'guild_id': 7}, priority=1)
    normal = await redis_client.zscore(_READY_KEY, '7')
    await dispatch_queue.enqueue('send:low', {'guild_id': 7}, priority=2)
    assert await redis_client.zscore(_READY_KEY, '7') == normal
    await dispatch_queue.enqueue('send:high', {'guild_id': 7}, priority=0)
    assert await redis_client.zscore(_READY_KEY, '7') < normal
    assert await redis_client.zcard(_READY_KEY) == 1


@pytest.mark.asyncio
async def test_guild_with_the_more_urgent_work_is_served_first(dispatch_queue):
    '''Across guilds, the guild whose most urgent item is the most urgent goes first.'''
    await dispatch_queue.enqueue('send:a', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:b', {'guild_id': 2}, priority=0)
    member, _ = await dispatch_queue.dequeue(timeout=1.0)
    assert member == 'send:b'


@pytest.mark.asyncio
async def test_a_guild_is_not_given_to_a_second_worker_until_released(dispatch_queue):
    '''While one item of a guild is out, none of its others is handed out, but other guilds are served.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:b1', {'guild_id': 2}, priority=1)
    first = await dispatch_queue.dequeue(timeout=1.0)
    other = await dispatch_queue.dequeue(timeout=1.0)
    assert first[0] == 'send:a1'
    assert other[0] == 'send:b1'
    assert await dispatch_queue.dequeue(timeout=0.05) is None


class _GapRedis:
    '''A Redis client that runs ``in_gap`` right after each BZPOPMIN: a lane popped from ``ready`` and not yet taken.'''

    def __init__(self, redis, in_gap):
        self._redis = redis
        self._in_gap = in_gap

    async def bzpopmin(self, *args, **kwargs):
        '''Pop as the client does, then let the test act before the caller's next step.'''
        popped = await self._redis.bzpopmin(*args, **kwargs)
        await self._in_gap()
        return popped

    def __getattr__(self, name):
        return getattr(self._redis, name)


@pytest.mark.asyncio
async def test_a_lane_put_back_between_a_pop_and_its_take_is_not_served_twice(dispatch_queue, redis_client):
    '''
    recover() runs after a worker popped the guild and before its take, so it sees a lane nobody holds and puts it
    back in ``ready``. Another worker takes it; the first, finding it held, takes nothing.
    '''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    second_worker = []

    async def in_the_gap():
        assert await dispatch_queue.recover() == 1
        second_worker.append(await dispatch_queue.dequeue(timeout=1.0))

    late = RedisDispatchQueue(_GapRedis(redis_client, in_the_gap), shard_id=0, pod_id='late-pod')

    assert await late.dequeue(timeout=1.0) is None

    assert second_worker[0][0] == 'send:a1'
    assert await redis_client.hget(_inflight(1), 'member') == 'send:a1'
    assert await redis_client.zrange(_lane(1), 0, -1) == ['send:a2']
    assert await redis_client.zscore(_READY_KEY, '1') is None  # the holder puts the lane back when it releases


@pytest.mark.asyncio
async def test_release_hands_the_guild_back_and_keeps_its_order(dispatch_queue, redis_client):
    '''After a release the guild's next item is served, oldest first within a priority.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    first = await dispatch_queue.dequeue(timeout=1.0)
    assert await redis_client.zscore(_READY_KEY, '1') is None
    await dispatch_queue.release(first[1])
    assert await redis_client.exists(_serving(1)) == 0
    second = await dispatch_queue.dequeue(timeout=1.0)
    assert [first[0], second[0]] == ['send:a1', 'send:a2']


@pytest.mark.asyncio
async def test_release_of_an_empty_lane_leaves_nothing_ready(dispatch_queue, redis_client):
    '''A guild with no more work is not put back.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    await dispatch_queue.release(payload)
    assert await redis_client.zcard(_READY_KEY) == 0
    assert await redis_client.exists(_serving(1)) == 0


@pytest.mark.asyncio
async def test_item_queued_while_its_guild_is_served_waits_for_the_release(dispatch_queue, redis_client):
    '''An enqueue for a served guild does not make it ready: the release does, with the new item in the lane.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    assert await redis_client.zcard(_READY_KEY) == 0
    await dispatch_queue.release(payload)
    assert await redis_client.zrange(_READY_KEY, 0, -1) == ['1']
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:a2'


@pytest.mark.asyncio
async def test_serving_releases_the_guild_when_the_block_ends(dispatch_queue, redis_client):
    '''Inside the block the guild is held; after it, ready again if it has work.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    async with dispatch_queue.serving(payload):
        assert await redis_client.exists(_serving(1)) == 1
        assert await redis_client.zcard(_READY_KEY) == 0
    assert await redis_client.exists(_serving(1)) == 0
    assert await redis_client.zrange(_READY_KEY, 0, -1) == ['1']


@pytest.mark.asyncio
async def test_serving_releases_the_guild_when_the_block_raises(dispatch_queue, redis_client):
    '''A failing item does not hold its guild.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    with pytest.raises(RuntimeError):
        async with dispatch_queue.serving(payload):
            raise RuntimeError('boom')
    assert await redis_client.zrange(_READY_KEY, 0, -1) == ['1']


@pytest.mark.asyncio
async def test_serving_releases_the_guild_when_the_worker_is_cancelled(dispatch_queue, redis_client):
    '''A cancelled worker hands its guild back, so the item put back at shutdown is served by the next start.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    entered = asyncio.Event()

    async def work():
        async with dispatch_queue.serving(payload):
            entered.set()
            await asyncio.sleep(30)

    task = asyncio.create_task(work())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await redis_client.exists(_serving(1)) == 0


@pytest.mark.asyncio
async def test_serving_keeps_the_hold_alive_while_the_block_runs(dispatch_queue, redis_client, mocker):
    '''A long item refreshes its hold, so it is not mistaken for a dead worker's.'''
    mocker.patch('discord_core.utils.dispatch_queue._SERVING_REFRESH', 0.01)
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    async with dispatch_queue.serving(payload):
        await redis_client.expire(_serving(1), 2)
        await asyncio.sleep(0.1)
        assert await redis_client.ttl(_serving(1)) > 2


@pytest.mark.asyncio
async def test_refresh_does_not_bring_back_a_hold_that_expired(dispatch_queue, redis_client, mocker):
    '''A refresh that finds the hold gone (it expired) makes none, so recover can serve the guild.'''
    mocker.patch('discord_core.utils.dispatch_queue._SERVING_REFRESH', 0.01)
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    async with dispatch_queue.serving(payload):
        await redis_client.delete(_serving(1))
        await asyncio.sleep(0.05)
        assert await redis_client.exists(_serving(1)) == 0


@pytest.mark.asyncio
async def test_expired_payload_does_not_hold_the_guild(dispatch_queue, redis_client):
    '''An item whose payload is gone is dropped, and the guild's next item is still served.'''
    await dispatch_queue.enqueue('orphan:1', {'guild_id': 1}, priority=0)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await redis_client.delete(RedisDispatchQueue.payload_key('orphan:1'))
    assert await dispatch_queue.dequeue(timeout=1.0) is None
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:a2'


@pytest.mark.asyncio
async def test_guild_emptied_by_another_pod_is_dropped_from_ready(dispatch_queue, redis_client):
    '''A ready guild whose lane is already empty yields nothing and is not held.'''
    await redis_client.zadd(_READY_KEY, {'5': 1})
    assert await dispatch_queue.dequeue(timeout=1.0) is None
    assert await redis_client.exists(_serving(5)) == 0
    assert await redis_client.zcard(_READY_KEY) == 0


@pytest.mark.asyncio
async def test_guildless_items_share_a_lane(dispatch_queue, redis_client):
    '''Items that name no guild queue together in lane 0 and are served one at a time too.'''
    await dispatch_queue.enqueue('send:x', {}, priority=1)
    await dispatch_queue.enqueue('send:y', {}, priority=1)
    assert await redis_client.zcard(_LANE_KEY) == 2
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:x'
    assert await dispatch_queue.dequeue(timeout=0.05) is None


@pytest.mark.asyncio
async def test_workers_never_run_two_items_of_a_guild_at_once(dispatch_queue):
    '''Four workers over three guilds: a guild's items run one at a time and in order, and all of them run.'''
    guilds = (1, 2, 3)
    for guild in guilds:
        for index in range(5):
            await dispatch_queue.enqueue(f'send:{guild}-{index}', {'guild_id': guild}, priority=1)
    running = {guild: 0 for guild in guilds}
    most = {guild: 0 for guild in guilds}
    done = []

    async def worker():
        while (item := await dispatch_queue.dequeue(timeout=0.05)) is not None:
            member, payload = item
            guild = payload['guild_id']
            async with dispatch_queue.serving(payload):
                running[guild] += 1
                most[guild] = max(most[guild], running[guild])
                await asyncio.sleep(0.005)
                done.append(member)
                running[guild] -= 1

    await asyncio.gather(*(worker() for _ in range(4)))
    assert most == {1: 1, 2: 1, 3: 1}
    assert len(done) == 15
    for guild in guilds:
        assert [m for m in done if m.startswith(f'send:{guild}-')] == [f'send:{guild}-{i}' for i in range(5)]


@pytest.mark.asyncio
async def test_a_busy_guild_does_not_hold_up_another(dispatch_queue):
    '''A guild that is mid-item does not stop a second worker from serving another guild.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:b1', {'guild_id': 2}, priority=1)
    await dispatch_queue.dequeue(timeout=1.0)
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:b1'


# ---------------------------------------------------------------------------
# recover
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_recover_moves_the_old_shared_queue_into_lanes(dispatch_queue, redis_client):
    '''What a pod from before the per-guild queues left in the shared queue moves to its guild's lane, keeping its score.'''
    old_key = 'discord_bot:dispatch:queue:0'
    await redis_client.set(RedisDispatchQueue.payload_key('send:old'), json.dumps({'guild_id': 4}))
    await redis_client.zadd(old_key, {'send:old': 123})
    await redis_client.zadd(old_key, {'send:gone': 124})
    assert await dispatch_queue.recover() == 1
    assert await redis_client.zscore(_lane(4), 'send:old') == 123
    assert await redis_client.zcard(old_key) == 0
    assert await redis_client.zrange(_READY_KEY, 0, -1) == ['4']
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:old'


@pytest.mark.asyncio
async def test_recover_does_not_queue_a_mutable_bundle_twice(dispatch_queue, redis_client):
    '''A bundle already queued in its lane stays one entry, with the newer payload.'''
    await dispatch_queue.enqueue_unique('mutable:k', {'guild_id': 4, 'v': 'new'}, priority=1)
    await redis_client.zadd('discord_bot:dispatch:queue:0', {'mutable:k': 1})
    await redis_client.set(RedisDispatchQueue.payload_key('mutable:k'), json.dumps({'guild_id': 4, 'v': 'new'}))
    await dispatch_queue.recover()
    assert await redis_client.zcard(_lane(4)) == 1
    assert json.loads(await redis_client.get(RedisDispatchQueue.payload_key('mutable:k')))['v'] == 'new'


@pytest.mark.asyncio
async def test_recover_readies_a_guild_stranded_by_a_worker_that_died(dispatch_queue, redis_client):
    '''A lane with work that is neither ready nor held (its worker died after taking the guild) is put back.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await redis_client.zpopmin(_READY_KEY)
    assert await dispatch_queue.recover() == 1
    assert await redis_client.zrange(_READY_KEY, 0, -1) == ['1']


@pytest.mark.asyncio
async def test_recover_leaves_a_held_guild_and_a_ready_guild_alone(dispatch_queue, redis_client):
    '''A guild a worker is serving, and one already waiting, are not touched.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:b1', {'guild_id': 2}, priority=1)
    await dispatch_queue.dequeue(timeout=1.0)
    assert await dispatch_queue.recover() == 0
    assert await redis_client.zrange(_READY_KEY, 0, -1) == ['2']


@pytest.mark.asyncio
async def test_a_dead_workers_hold_expires_and_recover_serves_the_guild_again(dispatch_queue, redis_client):
    '''A worker that dies mid-item leaves its hold to expire; recover then puts the guild's remaining work back,
    and the item it died holding (see the in-flight tests below).'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await dispatch_queue.dequeue(timeout=1.0)
    assert await dispatch_queue.recover() == 0
    await redis_client.delete(_serving(1))
    assert await dispatch_queue.recover() == 2  # the guild, and the item that was in flight
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:a1'


# ---------------------------------------------------------------------------
# In flight: a hard kill costs a repeat, not the item
# ---------------------------------------------------------------------------

def _inflight(guild_id):
    return f'discord_bot:dispatch:inflight:0:{guild_id}'


POISON_KEY = 'discord_bot:dispatch:poison:0'


@pytest.mark.asyncio
async def test_a_taken_item_is_recorded_in_flight_until_it_is_released(dispatch_queue, redis_client):
    '''The take keeps the member, score and payload, so the item exists somewhere other than the worker.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1, 'x': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    record = await redis_client.hgetall(_inflight(1))
    assert record['member'] == 'send:a1'
    assert json.loads(record['payload']) == {'guild_id': 1, 'x': 1}
    assert float(record['score']) > 0
    await dispatch_queue.release(payload)
    assert await redis_client.exists(_inflight(1)) == 0
    assert await dispatch_queue.recover() == 0


@pytest.mark.asyncio
async def test_an_item_whose_worker_was_killed_is_put_back_with_its_payload_and_score(dispatch_queue, redis_client):
    '''The hold lapses with the item unfinished: recover returns it to the lane, ahead of what was queued behind it.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1, 'x': 1}, priority=1)
    await dispatch_queue.dequeue(timeout=1.0)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1, 'x': 2}, priority=1)
    assert await dispatch_queue.recover() == 0  # the worker is still holding the guild
    await redis_client.delete(_serving(1))
    assert await dispatch_queue.recover() >= 1
    assert await redis_client.exists(_inflight(1)) == 0
    member, payload = await dispatch_queue.dequeue(timeout=1.0)
    assert (member, payload['x']) == ('send:a1', 1)
    assert (await dispatch_queue.dequeue(timeout=0.05)) is None  # a2 waits for the hold on the guild
    await dispatch_queue.release(payload)
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:a2'


@pytest.mark.asyncio
async def test_a_killed_workers_only_item_is_put_back_when_the_lane_is_empty(dispatch_queue, redis_client):
    '''The lane's key is gone once its last item is taken; the in-flight record alone brings the guild back.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.dequeue(timeout=1.0)
    assert await redis_client.exists(_lane(1)) == 0
    await redis_client.delete(_serving(1))
    assert await dispatch_queue.recover() == 1
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:a1'


@pytest.mark.asyncio
async def test_an_update_queued_while_the_item_was_in_flight_is_not_overwritten_by_the_recovery(
        dispatch_queue, redis_client):
    '''A newer copy of the same member keeps its payload and place: the stranded one is only put back if absent.'''
    await dispatch_queue.enqueue_unique('mutable:m1', {'guild_id': 1, 'v': 1}, priority=1)
    await dispatch_queue.dequeue(timeout=1.0)
    await dispatch_queue.enqueue_unique('mutable:m1', {'guild_id': 1, 'v': 2}, priority=1)
    await redis_client.delete(_serving(1))
    await dispatch_queue.recover()
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    assert payload['v'] == 2
    await dispatch_queue.release(payload)
    assert await dispatch_queue.dequeue(timeout=0.05) is None


@pytest.mark.asyncio
async def test_a_take_after_a_lapse_puts_the_stranded_item_back_instead_of_overwriting_it(
        dispatch_queue, redis_client):
    '''A second worker takes the guild before recover ran: the first worker's item goes back and is not lost.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await dispatch_queue.dequeue(timeout=1.0)
    await redis_client.delete(_serving(1))
    await redis_client.zadd(_READY_KEY, {'1': 0})  # the lane was readied again, as a late release or a restart would
    member, payload = await dispatch_queue.dequeue(timeout=1.0)
    assert member == 'send:a1'
    await dispatch_queue.release(payload)
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:a2'


@pytest.mark.asyncio
async def test_an_item_that_keeps_killing_its_worker_is_dropped_and_reported(dispatch_queue, redis_client, caplog):
    '''Three takes that never finished and the fourth recovery drops it, so one poison item cannot loop for ever.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    for _ in range(3):
        assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:a1'
        await redis_client.delete(_serving(1))
        await dispatch_queue.recover()
    assert await dispatch_queue.dequeue(timeout=0.05) is None
    assert await redis_client.exists(_inflight(1)) == 0
    assert await redis_client.exists(POISON_KEY) == 0
    assert 'dropped send:a1' in caplog.text


@pytest.mark.asyncio
async def test_a_finished_item_resets_its_delivery_count(dispatch_queue, redis_client):
    '''Two kills and then a finish: the next update of the same member starts again from none.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    for _ in range(2):
        await dispatch_queue.dequeue(timeout=1.0)
        await redis_client.delete(_serving(1))
        await dispatch_queue.recover()
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    await dispatch_queue.release(payload)
    assert await redis_client.exists('discord_bot:dispatch:deliveries:send:a1') == 0


@pytest.mark.asyncio
async def test_a_late_release_by_a_lapsed_worker_leaves_the_new_holders_item_in_flight(dispatch_queue, redis_client):
    '''A's release is refused by the token check, so B's in-flight record survives it.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    _, payload_a = await dispatch_queue.dequeue(timeout=1.0)
    await redis_client.delete(_serving(1))
    await dispatch_queue.recover()
    task_b, finish_b = await _take_in_a_task(dispatch_queue, 'send:a1')  # B, in a task of its own
    await dispatch_queue.release(payload_a)
    assert await redis_client.hget(_inflight(1), 'member') == 'send:a1'
    finish_b.set()
    await task_b
    assert await redis_client.exists(_inflight(1)) == 0


# ---------------------------------------------------------------------------
# stats
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_stats_of_an_empty_queue_are_zero(dispatch_queue):
    '''Nothing waiting, nothing held, no wait.'''
    stats = await dispatch_queue.stats()
    assert (stats.waiting, stats.held, stats.oldest_wait_seconds) == (0, 0, 0.0)


@pytest.mark.asyncio
async def test_stats_count_every_guilds_waiting_items_and_the_guilds_held(dispatch_queue):
    '''Waiting is the items across all guild queues; held is the guilds a worker is serving.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:b1', {'guild_id': 2}, priority=1)
    await dispatch_queue.enqueue('send:x', {}, priority=1)
    assert (await dispatch_queue.stats()).waiting == 4
    assert (await dispatch_queue.stats()).held == 0

    await dispatch_queue.dequeue(timeout=1.0)
    stats = await dispatch_queue.stats()
    assert (stats.waiting, stats.held) == (3, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('priority', [0, 1, 2])
async def test_stats_age_is_the_oldest_items_wait_whatever_its_priority(dispatch_queue, redis_client, priority):
    '''A score carries priority * 10^12 plus when it was queued; the wait is read back through any priority.'''
    queued_at_ms = int(time.time() * 1000) - 90_000
    await redis_client.set(RedisDispatchQueue.payload_key('send:old'), json.dumps({'guild_id': 1}))
    await redis_client.zadd(_lane(1), {'send:old': priority * 10 ** 12 + queued_at_ms})
    await dispatch_queue.enqueue('send:new', {'guild_id': 1}, priority=0)
    stats = await dispatch_queue.stats()
    assert 89 <= stats.oldest_wait_seconds <= 95


@pytest.mark.asyncio
async def test_stats_take_the_oldest_across_guilds_and_the_old_shared_queue(dispatch_queue, redis_client):
    '''The oldest wait is the longest anywhere, including items an older pod left in the shared queue.'''
    now_ms = int(time.time() * 1000)
    await redis_client.zadd(_lane(1), {'send:a': 10 ** 12 + now_ms - 30_000})
    await redis_client.zadd(_lane(2), {'send:b': 10 ** 12 + now_ms - 60_000})
    await redis_client.zadd('discord_bot:dispatch:queue:0', {'send:old': 10 ** 12 + now_ms - 120_000})
    stats = await dispatch_queue.stats()
    assert stats.waiting == 3
    assert 119 <= stats.oldest_wait_seconds <= 125


# ---------------------------------------------------------------------------
# Fencing: a worker whose hold lapsed cannot touch the hold of whoever took the lane after it
# ---------------------------------------------------------------------------

async def _take_in_a_task(queue, lane_item):
    '''Dequeue in a task of its own, as a second worker would, and return the item with the task kept alive to release.'''
    box = {}
    taken = asyncio.Event()
    finish = asyncio.Event()

    async def worker():
        box['item'] = await queue.dequeue(timeout=1.0)
        taken.set()
        await finish.wait()
        await queue.release(box['item'][1])

    task = asyncio.create_task(worker())
    await taken.wait()
    assert box['item'][0] == lane_item
    return task, finish


@pytest.mark.asyncio
async def test_a_lapsed_workers_release_leaves_the_new_holders_hold_alone(dispatch_queue, redis_client):
    '''Worker A's hold expires and B takes the guild; A finishing must not delete B's hold, or a third worker runs the guild.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a3', {'guild_id': 1}, priority=1)
    _, payload_a = await dispatch_queue.dequeue(timeout=1.0)
    await redis_client.delete(_serving(1))  # A stalled past the hold; it expired
    await dispatch_queue.recover()
    task_b, finish_b = await _take_in_a_task(dispatch_queue, 'send:a1')  # A's item, redelivered
    held_by_b = await redis_client.get(_serving(1))

    await dispatch_queue.release(payload_a)

    assert await redis_client.get(_serving(1)) == held_by_b
    assert await dispatch_queue.dequeue(timeout=0.05) is None  # nobody else is handed the guild
    finish_b.set()
    await task_b
    assert (await dispatch_queue.dequeue(timeout=1.0))[0] == 'send:a2'


@pytest.mark.asyncio
async def test_a_lapsed_workers_serving_block_does_not_release_or_refresh_the_new_holders_hold(
        dispatch_queue, redis_client, mocker):
    '''The same through ``serving``: its keep-alive does not extend B's hold and its exit does not delete it.'''
    mocker.patch('discord_core.utils.dispatch_queue._SERVING_REFRESH', 0.01)
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    _, payload_a = await dispatch_queue.dequeue(timeout=1.0)
    async with dispatch_queue.serving(payload_a):
        await redis_client.delete(_serving(1))
        await dispatch_queue.recover()
        task_b, finish_b = await _take_in_a_task(dispatch_queue, 'send:a1')  # A's item, redelivered
        await redis_client.expire(_serving(1), 2)
        await asyncio.sleep(0.1)
        assert await redis_client.ttl(_serving(1)) <= 2  # A's keep-alive did not extend it
    assert await redis_client.exists(_serving(1)) == 1  # nor did A leaving delete it
    finish_b.set()
    await task_b
    assert await redis_client.exists(_serving(1)) == 0


@pytest.mark.asyncio
async def test_a_release_after_the_hold_lapsed_with_no_new_holder_puts_the_guild_back(dispatch_queue, redis_client):
    '''Nobody took the guild after the lapse: the late release still hands it back, so it is not left for recover.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)
    await redis_client.delete(_serving(1))
    await dispatch_queue.release(payload)
    assert await redis_client.zscore(_READY_KEY, '1') is not None


@pytest.mark.asyncio
async def test_a_release_without_a_take_in_this_task_releases_nothing(dispatch_queue, redis_client):
    '''A task that never took the guild has no token to present, so it cannot release one.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)

    await asyncio.create_task(dispatch_queue.release(payload), context=Context())

    assert await redis_client.exists(_serving(1)) == 1


@pytest.mark.asyncio
async def test_serving_without_a_take_in_this_task_holds_nothing_to_keep_alive_or_release(dispatch_queue, redis_client):
    '''``serving`` entered by a task that took nothing leaves another's hold alone.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    _, payload = await dispatch_queue.dequeue(timeout=1.0)

    async def foreign():
        async with dispatch_queue.serving(payload):
            pass

    await asyncio.create_task(foreign(), context=Context())
    assert await redis_client.exists(_serving(1)) == 1


@pytest.mark.asyncio
async def test_each_take_gets_a_token_of_its_own(dispatch_queue, redis_client):
    '''Two takes by the same pod hold different tokens, which carry the pod id to read in a debugger.'''
    await dispatch_queue.enqueue('send:a1', {'guild_id': 1}, priority=1)
    first = await dispatch_queue.dequeue(timeout=1.0)
    token_one = await redis_client.get(_serving(1))
    await dispatch_queue.release(first[1])
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await dispatch_queue.dequeue(timeout=1.0)
    token_two = await redis_client.get(_serving(1))
    assert token_one != token_two
    assert token_one.startswith('test-pod:') and token_two.startswith('test-pod:')


@pytest.mark.asyncio
async def test_a_payload_that_expired_releases_with_its_own_token(dispatch_queue, redis_client):
    '''The empty-payload path hands the lane back with the token its take made, so the hold is gone and the next item runs.'''
    await dispatch_queue.enqueue('orphan:1', {'guild_id': 1}, priority=0)
    await dispatch_queue.enqueue('send:a2', {'guild_id': 1}, priority=1)
    await redis_client.delete(RedisDispatchQueue.payload_key('orphan:1'))
    assert await dispatch_queue.dequeue(timeout=1.0) is None
    assert await redis_client.exists(_serving(1)) == 0
    assert await redis_client.zscore(_READY_KEY, '1') is not None


@pytest.mark.asyncio
async def test_a_lapsed_lock_holders_release_leaves_the_new_holders_lock(dispatch_queue, redis_client):
    '''The bundle lock expires after 30 s; a caller that ran longer must not delete the lock of whoever took it next.'''
    assert await dispatch_queue.acquire_lock('bundle-k') is True
    await redis_client.delete(RedisDispatchQueue.lock_key('bundle-k'))  # expired
    other = RedisDispatchQueue(redis_client, shard_id=0, pod_id='other-pod')

    async def second_holder():
        assert await other.acquire_lock('bundle-k') is True

    await asyncio.create_task(second_holder(), context=Context())
    await dispatch_queue.release_lock('bundle-k')

    assert (await redis_client.get(RedisDispatchQueue.lock_key('bundle-k'))).startswith('other-pod:')


@pytest.mark.asyncio
async def test_a_lock_that_was_never_acquired_here_is_not_released(dispatch_queue, redis_client):
    '''release_lock without a successful acquire in this task deletes nothing.'''
    other = RedisDispatchQueue(redis_client, shard_id=0, pod_id='other-pod')
    await asyncio.create_task(other.acquire_lock('bundle-k'), context=Context())
    await dispatch_queue.release_lock('bundle-k')
    assert await redis_client.exists(RedisDispatchQueue.lock_key('bundle-k')) == 1


@pytest.mark.asyncio
async def test_a_failed_acquire_leaves_no_token_to_release_with(dispatch_queue, redis_client):
    '''The caller that lost the race has nothing to release, and the winner's lock stays.'''
    other = RedisDispatchQueue(redis_client, shard_id=0, pod_id='other-pod')
    await asyncio.create_task(other.acquire_lock('bundle-k'), context=Context())
    assert await dispatch_queue.acquire_lock('bundle-k') is False
    await dispatch_queue.release_lock('bundle-k')
    assert await redis_client.exists(RedisDispatchQueue.lock_key('bundle-k')) == 1


# ---------------------------------------------------------------------------
# Notes any pod can read: tombstones and the guild a bundle belongs to
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_tombstone_is_seen_by_every_pod_and_expires(dispatch_queue, redis_client):
    '''A removal on one pod is known to another pod's queue object, for five minutes.'''
    other = RedisDispatchQueue(redis_client, shard_id=0, pod_id='other-pod')
    assert await other.is_tombstoned('request_bundle-1') is False
    await dispatch_queue.tombstone('request_bundle-1')
    assert await other.is_tombstoned('request_bundle-1') is True
    assert 0 < await redis_client.ttl('discord_bot:dispatch:tombstone:request_bundle-1') <= 300


@pytest.mark.asyncio
async def test_a_bundles_guild_is_read_once_by_any_pod(dispatch_queue, redis_client):
    '''The pod that serves the removal reads the guild the update's pod noted, and the note goes with the read.'''
    other = RedisDispatchQueue(redis_client, shard_id=0, pod_id='other-pod')
    assert await other.take_bundle_guild('request_bundle-1') is None
    await dispatch_queue.note_bundle_guild('request_bundle-1', 1234567890123)
    assert 0 < await redis_client.ttl('discord_bot:dispatch:bundle_guild:request_bundle-1') <= 3600
    assert await other.take_bundle_guild('request_bundle-1') == 1234567890123
    assert await other.take_bundle_guild('request_bundle-1') is None
