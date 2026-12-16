'''Tests for DownloadResultClaims: claiming results off the shared list without losing them.'''
import fakeredis.aioredis
import pytest

from discord_core.clients.redis_client import RedisManager
from discord_core.workers.redis_queues import RESULT_QUEUE_KEY

from discord_broker.workers.broker_registry import SCAN_COUNT
from discord_broker.workers.download_result_claims import (
    DONE_KEY_PREFIX, LEASE_KEY_PREFIX, PROCESSING_KEY_PREFIX, DownloadResultClaims)


def _make():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    manager = RedisManager.from_client(client)
    return client, manager


async def _push(client, *items):
    '''Producers LPUSH, so the first item given is the oldest.'''
    for item in items:
        await client.lpush(RESULT_QUEUE_KEY, item)


@pytest.mark.asyncio
async def test_claim_takes_the_oldest_and_keeps_it_until_acknowledged():
    '''The result moves to the worker's processing list, so a crash does not lose it.'''
    client, manager = _make()
    claims = DownloadResultClaims(manager, 'w1')
    await _push(client, 'first', 'second')

    assert await claims.claim() == 'first'
    assert await client.lrange(f'{PROCESSING_KEY_PREFIX}w1', 0, -1) == ['first']
    assert await client.lrange(RESULT_QUEUE_KEY, 0, -1) == ['second']
    assert await claims.processing_depth() == 1

    await claims.ack('first')
    assert await claims.processing_depth() == 0


@pytest.mark.asyncio
async def test_claim_on_an_empty_list_is_none():
    '''Nothing waiting is not an error.'''
    _, manager = _make()
    assert await DownloadResultClaims(manager, 'w1').claim() is None


@pytest.mark.asyncio
async def test_release_puts_the_result_back_as_the_next_to_be_claimed():
    '''A failed hand-off is retried before newer results, not behind them.'''
    client, manager = _make()
    claims = DownloadResultClaims(manager, 'w1')
    await _push(client, 'first', 'second')
    await claims.claim()

    assert await claims.release() is True
    assert await claims.claim() == 'first'


@pytest.mark.asyncio
async def test_release_with_nothing_claimed_says_so():
    '''Nothing to put back.'''
    _, manager = _make()
    assert await DownloadResultClaims(manager, 'w1').release() is False


@pytest.mark.asyncio
async def test_reap_returns_what_a_dead_worker_held_and_leaves_live_ones_alone():
    '''A worker with no lease key is gone; one with a lease (or this one) keeps its list.'''
    client, manager = _make()
    me = DownloadResultClaims(manager, 'me')
    await client.lpush(f'{PROCESSING_KEY_PREFIX}dead', 'lost-1', 'lost-2')
    await client.lpush(f'{PROCESSING_KEY_PREFIX}alive', 'held')
    await client.set(f'{LEASE_KEY_PREFIX}alive', '1')
    await client.lpush(f'{PROCESSING_KEY_PREFIX}me', 'mine')

    assert await me.reap() == 2
    assert sorted(await client.lrange(RESULT_QUEUE_KEY, 0, -1)) == ['lost-1', 'lost-2']
    assert await client.lrange(f'{PROCESSING_KEY_PREFIX}alive', 0, -1) == ['held']
    assert await client.lrange(f'{PROCESSING_KEY_PREFIX}me', 0, -1) == ['mine']


@pytest.mark.asyncio
async def test_refresh_lease_marks_the_worker_alive():
    '''The reaper reads this key; it has an expiry so a dead worker's lapses.'''
    client, manager = _make()
    await DownloadResultClaims(manager, 'w1').refresh_lease()
    assert 0 < await client.ttl(f'{LEASE_KEY_PREFIX}w1') <= 60


@pytest.mark.asyncio
async def test_attempts_count_up_per_request_and_expire():
    '''Each request has its own tally.'''
    client, manager = _make()
    claims = DownloadResultClaims(manager, 'w1')
    assert [await claims.record_attempt('a'), await claims.record_attempt('a'),
            await claims.record_attempt('b')] == [1, 2, 1]
    assert await client.ttl('discord_bot:broker:results:attempts:a') > 0


@pytest.mark.asyncio
async def test_done_is_remembered_with_an_expiry():
    '''A request handed off once is recognised if its result turns up again.'''
    client, manager = _make()
    claims = DownloadResultClaims(manager, 'w1')
    assert await claims.is_done('a') is False
    await claims.mark_done('a')
    assert await claims.is_done('a') is True
    assert await client.ttl(f'{DONE_KEY_PREFIX}a') > 0


@pytest.mark.asyncio
async def test_the_reaper_scans_in_large_batches(mocker):
    '''The reaper walks the keyspace every pass; a small SCAN batch multiplies that into round trips.'''
    client, manager = _make()
    spy = mocker.spy(client, 'scan_iter')
    await DownloadResultClaims(manager, 'me').reap()
    assert spy.call_args.kwargs['count'] == SCAN_COUNT
