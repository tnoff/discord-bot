'''The broker's wake hints (#1355): tokens left when a result or play record is waiting, and the waits on them.'''
# White-box: the token lists and the workers' wake hooks are read directly.
# pylint: disable=protected-access
import asyncio
import logging
from unittest.mock import AsyncMock

import fakeredis.aioredis
import pytest
from redis.exceptions import RedisError

from discord_core.clients.redis_client import RedisManager
from discord_core.workers.redis_queues import RESULT_QUEUE_KEY

from discord_broker.workers.broker_wake import BrokerWake
from discord_broker.workers.download_result_claims import PROCESSING_KEY_PREFIX, RESULT_WAKE_KEY, DownloadResultClaims
from discord_broker.workers.guild_queue_registry import HISTORY_WAKE_KEY, GuildQueueRegistry
from discord_broker.workers.waking_result_queue import WakingResultQueue

KEY = 'wtest:broker:wake'


def _rig():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    return client, RedisManager.from_client(client)


# ---------------------------------------------------------------------------
# BrokerWake
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_notify_leaves_a_token_and_wait_takes_it():
    client, manager = _rig()
    wake = BrokerWake(manager, KEY)
    await wake.notify()
    assert await client.llen(KEY) == 1
    assert await wake.wait(1.0, asyncio.Event()) is True
    assert await client.llen(KEY) == 0


@pytest.mark.asyncio
async def test_wait_times_out_and_ends_on_shutdown():
    _, manager = _rig()
    wake = BrokerWake(manager, KEY)
    assert await wake.wait(0.05, asyncio.Event()) is False
    stop = asyncio.Event()
    waiter = asyncio.create_task(wake.wait(30.0, stop))
    await asyncio.sleep(0.05)
    stop.set()
    assert await asyncio.wait_for(waiter, 1.0) is False


@pytest.mark.asyncio
async def test_a_token_that_cannot_be_left_is_logged_not_raised(mocker, caplog):
    _, manager = _rig()
    wake = BrokerWake(manager, KEY)
    mocker.patch.object(wake._signal, 'notify', side_effect=RedisError('connection lost'))
    with caplog.at_level(logging.WARNING):
        await wake.notify()
    assert 'Could not leave a wake token' in caplog.text


# ---------------------------------------------------------------------------
# Download results
# ---------------------------------------------------------------------------

class _Results:
    '''The queue under the wrapper: remembers what was put.'''

    def __init__(self):
        self.put_results = []

    async def put(self, result):
        self.put_results.append(result)

    async def depth(self):
        return len(self.put_results)


@pytest.mark.asyncio
async def test_a_result_put_through_the_wrapper_is_stored_then_wakes_the_worker():
    client, manager = _rig()
    inner = _Results()
    queue = WakingResultQueue(inner, BrokerWake(manager, RESULT_WAKE_KEY))
    await queue.put('result')
    assert inner.put_results == ['result']
    assert await queue.depth() == 1
    assert await client.llen(RESULT_WAKE_KEY) == 1


@pytest.mark.asyncio
async def test_a_released_result_wakes_a_worker_and_releasing_nothing_does_not():
    client, manager = _rig()
    claims = DownloadResultClaims(manager, 'w1')
    assert await claims.release() is False
    assert await client.llen(RESULT_WAKE_KEY) == 0
    await client.lpush(RESULT_QUEUE_KEY, 'r')
    await claims.claim()
    assert await claims.release() is True
    assert await client.llen(RESULT_WAKE_KEY) == 1


@pytest.mark.asyncio
async def test_reaping_a_dead_workers_results_wakes_a_worker_only_when_something_moved():
    client, manager = _rig()
    claims = DownloadResultClaims(manager, 'me')
    assert await claims.reap() == 0
    assert await client.llen(RESULT_WAKE_KEY) == 0
    await client.lpush(f'{PROCESSING_KEY_PREFIX}gone', 'orphan')
    assert await claims.reap() == 1
    assert await client.llen(RESULT_WAKE_KEY) == 1


@pytest.mark.asyncio
async def test_wait_for_result_is_woken_by_a_put_and_ends_on_timeout():
    client, manager = _rig()
    claims = DownloadResultClaims(manager, 'w1')
    queue = WakingResultQueue(_Results(), BrokerWake(manager, RESULT_WAKE_KEY))
    waiter = asyncio.create_task(claims.wait_for_result(30.0, asyncio.Event()))
    await asyncio.sleep(0.05)
    assert not waiter.done()
    await queue.put('result')
    await asyncio.wait_for(waiter, 1.0)
    await asyncio.wait_for(claims.wait_for_result(0.05, asyncio.Event()), 1.0)
    assert await client.llen(RESULT_WAKE_KEY) == 0


# ---------------------------------------------------------------------------
# Play records
# ---------------------------------------------------------------------------

async def _finish(reg, **kwargs):
    await reg.finish_track(1, 'a', skipped=kwargs.pop('skipped', False), history_item={'n': 1},
                           history_cap=5, **kwargs)


@pytest.mark.asyncio
async def test_a_play_record_queued_by_finish_wakes_the_history_worker_and_one_not_queued_does_not():
    client, manager = _rig()
    reg = GuildQueueRegistry(manager)
    await _finish(reg)
    await _finish(reg, emit_event=True, skipped=True)
    assert await client.llen(HISTORY_WAKE_KEY) == 0
    await _finish(reg, emit_event=True)
    assert await client.llen(HISTORY_WAKE_KEY) == 1


@pytest.mark.asyncio
async def test_a_play_record_put_back_wakes_the_history_worker():
    client, manager = _rig()
    reg = GuildQueueRegistry(manager)
    await reg.requeue_history_event({'n': 1})
    assert await client.llen(HISTORY_WAKE_KEY) == 1


@pytest.mark.asyncio
async def test_wait_for_history_event_is_woken_by_a_record_and_ends_on_timeout():
    _, manager = _rig()
    reg = GuildQueueRegistry(manager)
    waiter = asyncio.create_task(reg.wait_for_history_event(30.0, asyncio.Event()))
    await asyncio.sleep(0.05)
    assert not waiter.done()
    await reg.requeue_history_event({'n': 1})
    await asyncio.wait_for(waiter, 1.0)
    await asyncio.wait_for(reg.wait_for_history_event(0.05, asyncio.Event()), 1.0)


@pytest.mark.asyncio
async def test_a_failed_token_write_never_fails_putting_a_record_back(mocker):
    _, manager = _rig()
    reg = GuildQueueRegistry(manager)
    mocker.patch.object(reg._history_wake._signal, 'notify', AsyncMock(side_effect=RedisError('lost')))
    await reg.requeue_history_event({'n': 1})
    assert await reg.history_event_depth() == 1
