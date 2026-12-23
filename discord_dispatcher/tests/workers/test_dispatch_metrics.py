'''Tests for the dispatcher's queue-depth gauges.'''
import asyncio
from unittest.mock import AsyncMock

import pytest

from discord_core.utils.queue_depth import queue_oldest_wait_observations

from discord_dispatcher.workers.dispatch_metrics import DispatchMetrics
from testing.fakes.asyncio_delete_schedule import AsyncioDeleteSchedule
from testing.fakes.asyncio_queues import AsyncioWorkQueue
from testing.pod_state_support import clean_pod_state, queue_depth_of  # pylint: disable=unused-import


def _oldest_of(queue: str) -> float | None:
    for observation in queue_oldest_wait_observations():
        if observation.attributes == {'queue': queue}:
            return observation.value
    return None


@pytest.mark.asyncio
async def test_the_gauges_report_what_was_last_read():
    '''Zero until the first poll, then the queue's waiting and held counts and its oldest wait.'''
    queue = AsyncioWorkQueue()
    metrics = DispatchMetrics(queue, AsyncioDeleteSchedule())
    assert queue_depth_of('dispatch') == 0
    await queue.enqueue('send:1', {}, priority=1)
    await queue.enqueue('send:2', {}, priority=1)
    assert queue_depth_of('dispatch') == 0
    await metrics.refresh()
    assert (queue_depth_of('dispatch'), queue_depth_of('dispatch', 'held')) == (2, 0)
    assert _oldest_of('dispatch') == 0.0


@pytest.mark.asyncio
async def test_a_delete_counts_only_once_it_is_due_and_unclaimed():
    '''A delete scheduled for later is not waiting; a due one is, and ages from when it fell due; a claimed one is not.'''
    now = [1000.0]
    schedule = AsyncioDeleteSchedule(clock=lambda: now[0])
    metrics = DispatchMetrics(AsyncioWorkQueue(), schedule)
    await schedule.schedule(1, 2, 3, 3600)
    await schedule.schedule(1, 2, 4, 10)
    await schedule.schedule(1, 2, 5, 20)
    now[0] = 1050.0
    await metrics.refresh()
    assert queue_depth_of('delete_schedule') == 2
    assert _oldest_of('delete_schedule') == 40.0
    await schedule.claim_due(10, 60.0)
    await metrics.refresh()
    assert queue_depth_of('delete_schedule') == 0
    assert _oldest_of('delete_schedule') == 0.0


@pytest.mark.asyncio
async def test_run_keeps_the_last_values_when_a_refresh_fails(caplog):
    '''A Redis error leaves the gauges at what they were, and the loop carries on.'''
    queue = AsyncioWorkQueue()
    metrics = DispatchMetrics(queue, AsyncioDeleteSchedule())
    await queue.enqueue('send:1', {}, priority=1)
    stop = asyncio.Event()
    calls = []
    real = queue.stats

    async def stats():
        calls.append(1)
        if len(calls) == 2:
            raise ConnectionError('blip')
        if len(calls) == 3:
            stop.set()
        return await real()

    queue.stats = stats
    with caplog.at_level('ERROR'):
        await metrics.run(stop, interval=0.001)
    assert 'refresh failed; keeping last values' in caplog.text
    assert queue_depth_of('dispatch') == 1


@pytest.mark.asyncio
async def test_run_stops_at_once_when_asked():
    '''The wait between polls is on the stop event.'''
    queue = AsyncioWorkQueue()
    queue.stats = AsyncMock(return_value=await AsyncioWorkQueue().stats())
    metrics = DispatchMetrics(queue, AsyncioDeleteSchedule())
    stop = asyncio.Event()
    task = asyncio.create_task(metrics.run(stop, interval=60))
    await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, timeout=1)
