'''The loop every metrics poller shares: refresh on a cadence, keep the last values, report into LoopHealth.'''
import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from discord_core.workers.poller import poll_until_stopped


@pytest.mark.asyncio
async def test_refreshes_every_tick_and_reports_each_success():
    '''Each refresh that returns is a success on the poller's health; the loop ends on the stop event.'''
    stop = asyncio.Event()
    health = MagicMock()
    calls = []

    async def refresh():
        calls.append(1)
        if len(calls) == 3:
            stop.set()

    await asyncio.wait_for(poll_until_stopped(refresh, stop, 0.001, 'Poller', health), timeout=5)
    assert len(calls) == 3
    assert health.record_success.call_count == 3
    health.record_error.assert_not_called()


@pytest.mark.asyncio
async def test_a_failed_refresh_is_an_error_and_the_loop_carries_on():
    '''A raising refresh is logged and counted as an error, not a success, and the next tick still runs.'''
    stop = asyncio.Event()
    health = MagicMock()
    refresh = AsyncMock(side_effect=[RuntimeError('redis away'), None])

    async def watch():
        while refresh.await_count < 2:
            await asyncio.sleep(0.001)
        stop.set()

    await asyncio.wait_for(asyncio.gather(poll_until_stopped(refresh, stop, 0.001, 'Poller', health), watch()),
                           timeout=5)
    health.record_error.assert_called_once_with()
    health.record_success.assert_called_once_with()


@pytest.mark.asyncio
async def test_an_unwatched_poller_needs_no_health():
    '''Without a health entry the loop is the same, and a failure is still survived.'''
    stop = asyncio.Event()

    async def refresh():
        stop.set()
        raise RuntimeError('boom')

    await asyncio.wait_for(poll_until_stopped(refresh, stop, 0.001, 'Poller'), timeout=5)


@pytest.mark.asyncio
async def test_the_stop_event_is_picked_up_without_waiting_out_the_interval():
    '''A shutdown does not wait for the tick: the wait between refreshes is on the stop event.'''
    stop = asyncio.Event()

    async def refresh():
        asyncio.get_running_loop().call_later(0.01, stop.set)

    await asyncio.wait_for(poll_until_stopped(refresh, stop, 3600, 'Poller'), timeout=5)
