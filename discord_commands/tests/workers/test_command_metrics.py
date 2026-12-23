import asyncio
from unittest.mock import AsyncMock

import pytest

from discord_core.utils.otel import AttributeNaming
from discord_core.utils.queue_depth import HeadAges

from discord_commands.workers import command_metrics
from discord_commands.workers.command_metrics import CommandMetrics, CommandOutcome
from testing.command_queue import fake_manager, make_claims
from testing.pod_state_support import clean_pod_state, oldest_wait_of, queue_depth_of  # pylint: disable=unused-import


@pytest.fixture(name='counters')
def fixture_counters(mocker):
    '''The three counters, replaced so a test can read what was added.'''
    return {name: mocker.patch.object(command_metrics, name) for name in ('_REDELIVERED', '_DISCARDED', '_REAPED')}


def test_each_counter_carries_its_outcome(counters):
    command_metrics.record_redelivered(CommandOutcome.RERUN)
    command_metrics.record_discarded(CommandOutcome.UNREADABLE)
    command_metrics.record_reaped(3)
    counters['_REDELIVERED'].add.assert_called_once_with(1, {AttributeNaming.OUTCOME.value: 'rerun'})
    counters['_DISCARDED'].add.assert_called_once_with(1, {AttributeNaming.OUTCOME.value: 'unreadable'})
    counters['_REAPED'].add.assert_called_once_with(3)


@pytest.mark.asyncio
async def test_counts_are_the_waiting_commands_and_what_this_worker_holds():
    manager = fake_manager()
    mine, other = make_claims(manager, 'me'), make_claims(manager, 'other')
    for guild_id, request_id in ((1, 'a'), (1, 'b'), (2, 'c')):
        await mine.accept(guild_id, request_id, request_id, 600)
    await mine.claim(1)
    await other.claim(2)
    # Two waiting (one in guild 1), one held by me; the one other holds is not mine.
    assert await mine.counts() == (1, 1)
    assert await other.counts() == (1, 1)


@pytest.mark.asyncio
async def test_the_gauges_report_what_was_last_read():
    claims = make_claims()
    await claims.accept(1, 'a', 'a', 600)
    await claims.accept(1, 'b', 'b', 600)
    await claims.claim(1)
    metrics = CommandMetrics(claims)
    assert queue_depth_of('commands') == 0
    await metrics.refresh()
    assert (queue_depth_of('commands'), queue_depth_of('commands', 'held')) == (1, 1)


@pytest.mark.asyncio
async def test_run_keeps_the_last_values_when_a_refresh_fails(caplog):
    claims = make_claims()
    metrics = CommandMetrics(claims)
    stop = asyncio.Event()
    calls = []

    async def counts():
        calls.append(1)
        if len(calls) == 1:
            return 5, 2
        if len(calls) == 2:
            raise ConnectionError('blip')
        stop.set()
        return 5, 2

    claims.counts = counts
    with caplog.at_level('ERROR'):
        await metrics.run(stop, interval=0.001)
    assert 'refresh failed; keeping last values' in caplog.text
    assert queue_depth_of('commands') == 5


@pytest.mark.asyncio
async def test_run_stops_at_once_when_asked():
    claims = make_claims()
    claims.counts = AsyncMock(return_value=(0, 0))
    metrics = CommandMetrics(claims)
    stop = asyncio.Event()
    task = asyncio.create_task(metrics.run(stop, interval=60))
    await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, timeout=1)


@pytest.mark.asyncio
async def test_the_oldest_wait_is_the_longest_any_guilds_head_has_been_watched():
    '''Commands store no queue time: a guild whose head does not move is waiting, whatever the other guilds do.'''
    now = [10.0]
    claims = make_claims()
    metrics = CommandMetrics(claims)
    metrics._head_ages = HeadAges(lambda: now[0])  # pylint: disable=protected-access
    await claims.accept(1, 'r-1', 'stuck', 600)
    await claims.accept(2, 'r-2', 'moving', 600)
    await metrics.refresh()
    assert oldest_wait_of('commands') == 0.0
    now[0] += 120
    await claims.claim(2)
    await claims.accept(2, 'r-4', 'next', 600)
    await metrics.refresh()
    assert oldest_wait_of('commands') == 120.0
