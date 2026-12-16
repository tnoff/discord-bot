"""
Tests for the event-loop lag monitor
"""
# pylint: disable=protected-access
import asyncio
from unittest.mock import patch

import pytest

from discord_core.utils.loop_lag import EventLoopLagMonitor
from discord_core.utils.otel import MetricNaming


class FakeClock:
    """A clock the fake sleep advances by a chosen amount, so a wake can be 'late'."""

    def __init__(self):
        self.now = 100.0
        self.extra = 0.0

    def __call__(self):
        return self.now

    async def sleep(self, seconds):
        """Advance by the requested sleep plus whatever lag the test queued."""
        self.now += seconds + self.extra
        self.extra = 0.0
        await asyncio.sleep(0)


def make_monitor(clock):
    """Monitor wired to the fake clock and sleep."""
    return EventLoopLagMonitor(interval_seconds=0.5, sleep=clock.sleep, clock=clock)


def test_registers_gauge_under_metric_name():
    """The gauge is registered under the MetricNaming entry, in seconds."""
    clock = FakeClock()
    with patch('discord_core.utils.loop_lag.create_observable_gauge') as gauge:
        monitor = make_monitor(clock)
    args, kwargs = gauge.call_args
    assert args[1] == MetricNaming.EVENT_LOOP_LAG_SECONDS.value == 'event_loop_lag_seconds'
    assert args[2].__self__ is monitor and args[2].__name__ == "lag_observations"
    assert kwargs['unit'] == 's'


@pytest.mark.asyncio
async def test_measure_once_reports_lateness():
    """Lag is how much later than the interval the sleep returned."""
    clock = FakeClock()
    monitor = make_monitor(clock)
    clock.extra = 0.25
    assert await monitor.measure_once() == pytest.approx(0.25)


@pytest.mark.asyncio
async def test_measure_once_never_negative():
    """A clock that reads early does not produce negative lag."""
    clock = FakeClock()
    monitor = make_monitor(clock)
    clock.extra = -0.1
    assert await monitor.measure_once() == 0.0


@pytest.mark.asyncio
async def test_observation_is_max_since_last_read_then_resets():
    """Reading the gauge returns the worst lag seen and starts a new window."""
    clock = FakeClock()
    monitor = make_monitor(clock)
    for extra in (0.1, 0.9, 0.3):
        clock.extra = extra
        await monitor.measure_once()
    first = monitor.lag_observations()
    assert first[0].value == pytest.approx(0.9)
    assert monitor.lag_observations()[0].value == 0.0


@pytest.mark.asyncio
async def test_start_runs_in_background_and_stop_ends_it():
    """start() measures on the running loop; stop() cancels the task and is idempotent."""
    clock = FakeClock()
    clock.extra = 0.4
    monitor = make_monitor(clock)
    monitor.start()
    task = monitor._task
    monitor.start()
    assert monitor._task is task
    for _ in range(5):
        await asyncio.sleep(0)
    assert monitor.lag_observations()[0].value == pytest.approx(0.4)
    await monitor.stop()
    assert task.done()
    assert monitor._task is None
    await monitor.stop()
