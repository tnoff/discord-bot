'''Unit tests for RedisLeaseQueue: put once, claim by lease, ack, release, and a lapsed lease going back.'''
# White-box: the clock is patched on the queue, and the Redis keys are read directly.
# pylint: disable=protected-access
import asyncio

import fakeredis.aioredis
import pytest
from redis.exceptions import RedisError

from discord_core.clients.redis_client import RedisManager

from discord_search.workers.redis_lease_queue import RedisLeaseQueue

PREFIX = 'test:lease'


def make_queue(now=None):
    manager = RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))
    queue = RedisLeaseQueue(manager, PREFIX)
    clock = {'now': 1000.0 if now is None else now}
    queue._now = lambda: clock['now']  # type: ignore[method-assign]
    return queue, clock


@pytest.mark.asyncio
async def test_put_is_once_per_id():
    queue, _ = make_queue()
    assert await queue.put('a', 'payload') is True
    assert await queue.put('a', 'other') is False
    claim = await queue.claim(60)
    assert (claim.item_id, claim.payload, claim.deliveries) == ('a', 'payload', 1)


@pytest.mark.asyncio
async def test_put_stays_a_duplicate_after_the_item_was_acked():
    queue, _ = make_queue()
    await queue.put('a', 'p')
    await queue.ack((await queue.claim(60)).item_id)
    assert await queue.put('a', 'p') is False
    assert await queue.claim(60) is None


@pytest.mark.asyncio
async def test_claim_takes_the_lowest_score_first_and_none_when_empty():
    queue, _ = make_queue()
    assert await queue.claim(60) is None
    await queue.put('late', 'l', score=2)
    await queue.put('early', 'e', score=1)
    assert (await queue.claim(60)).item_id == 'early'
    assert (await queue.claim(60)).item_id == 'late'
    assert await queue.claim(60) is None


@pytest.mark.asyncio
async def test_a_leased_item_is_not_handed_out_twice():
    queue, _ = make_queue()
    await queue.put('a', 'p')
    await queue.claim(60)
    assert await queue.claim(60) is None
    assert await queue.depth() == (0, 1)


@pytest.mark.asyncio
async def test_an_expired_lease_is_claimed_again_and_counts_a_delivery():
    queue, clock = make_queue()
    await queue.put('a', 'p')
    assert (await queue.claim(60)).deliveries == 1
    clock['now'] += 61
    claim = await queue.claim(60)
    assert (claim.item_id, claim.deliveries) == ('a', 2)


@pytest.mark.asyncio
async def test_ack_removes_the_item():
    queue, clock = make_queue()
    await queue.put('a', 'p')
    claim = await queue.claim(60)
    await queue.ack(claim.item_id)
    clock['now'] += 600
    assert await queue.claim(60) is None
    assert await queue.depth() == (0, 0)


@pytest.mark.asyncio
async def test_release_puts_the_item_back_without_counting_the_claim():
    queue, _ = make_queue()
    await queue.put('a', 'p')
    claim = await queue.claim(60)
    await queue.release(claim.item_id)
    again = await queue.claim(60)
    assert (again.item_id, again.deliveries) == ('a', 1)


@pytest.mark.asyncio
async def test_release_of_an_item_that_is_not_leased_does_nothing():
    queue, _ = make_queue()
    await queue.release('ghost')
    assert await queue.depth() == (0, 0)


@pytest.mark.asyncio
async def test_an_item_whose_payload_expired_is_skipped():
    queue, _ = make_queue()
    await queue.put('gone', 'p', score=1)
    await queue.put('kept', 'p', score=2)
    await queue._client.delete(queue._key('item', 'gone'))
    assert (await queue.claim(60)).item_id == 'kept'
    assert await queue._client.hget(queue._key('deliveries'), 'gone') is None


@pytest.mark.asyncio
async def test_oldest_waiting_age_is_how_long_the_longest_waiter_has_waited():
    queue, clock = make_queue()
    assert await queue.oldest_waiting_age() == 0.0
    await queue.put('old', 'p')
    clock['now'] += 30
    await queue.put('new', 'p')
    clock['now'] += 10
    assert await queue.oldest_waiting_age() == 40.0
    await queue.claim(60)
    assert await queue.oldest_waiting_age() == 10.0
    clock['now'] -= 500
    assert await queue.oldest_waiting_age() == 0.0


async def _tokens(queue):
    return await queue._client.llen(f'{PREFIX}:wake')


@pytest.mark.asyncio
async def test_a_new_put_leaves_a_wake_token_and_a_duplicate_does_not():
    queue, _ = make_queue()
    await queue.put('a', 'p')
    await queue.put('a', 'p')
    assert await _tokens(queue) == 1


@pytest.mark.asyncio
async def test_a_release_leaves_a_wake_token():
    queue, _ = make_queue()
    await queue.put('a', 'p')
    claim = await queue.claim(60)
    await queue._wake.wait(1.0)
    await queue.release(claim.item_id)
    assert await _tokens(queue) == 1
    await queue.release('not-leased')
    assert await _tokens(queue) == 1


@pytest.mark.asyncio
async def test_wait_for_work_returns_at_once_for_a_waiting_token():
    queue, _ = make_queue()
    await queue.put('a', 'p')
    await asyncio.wait_for(queue.wait_for_work(asyncio.Event()), 1.0)
    assert await _tokens(queue) == 0


@pytest.mark.asyncio
async def test_wait_for_work_is_woken_by_a_put():
    queue, _ = make_queue()
    waiter = asyncio.create_task(queue.wait_for_work(asyncio.Event()))
    await asyncio.sleep(0.05)
    assert not waiter.done()
    await queue.put('a', 'p')
    await asyncio.wait_for(waiter, 1.0)


@pytest.mark.asyncio
async def test_wait_for_work_ends_on_shutdown(monkeypatch):
    monkeypatch.setattr('discord_search.workers.redis_lease_queue.IDLE_WAIT_SECONDS', 30.0)
    queue, _ = make_queue()
    stop = asyncio.Event()
    waiter = asyncio.create_task(queue.wait_for_work(stop))
    await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(waiter, 1.0)


@pytest.mark.asyncio
async def test_wait_for_work_ends_at_the_timeout(monkeypatch):
    monkeypatch.setattr('discord_search.workers.redis_lease_queue.IDLE_WAIT_SECONDS', 0.05)
    queue, _ = make_queue()
    await asyncio.wait_for(queue.wait_for_work(asyncio.Event()), 1.0)


@pytest.mark.asyncio
async def test_a_put_still_succeeds_when_the_wake_token_cannot_be_left(mocker):
    queue, _ = make_queue()
    mocker.patch.object(queue._wake, 'notify', side_effect=RedisError('connection lost'))
    assert await queue.put('a', 'p') is True
    assert (await queue.claim(60)).item_id == 'a'
