"""
Event-loop lag monitor.

``heartbeat`` only says a loop iteration finished inside its staleness window
(tens of seconds to minutes), so a stall of a few hundred milliseconds goes
unnoticed.  This measures it directly: sleep a short, fixed interval and see how
late the loop wakes us.  On a healthy loop the wake is a hair late; when
something blocks the loop (sync I/O, a long CPU burst, a thread holding the GIL)
the wake is late by about the length of the stall.

What is exported is the **maximum** lag seen since the gauge was last read, and
reading it resets the maximum.  Pods export every 10 s, so the max over each
window shows a stall that an average would hide.
"""
import asyncio
import contextlib
import logging
import time
from typing import Awaitable, Callable

from opentelemetry.metrics import Observation

from discord_core.utils.otel import METER_PROVIDER, MetricNaming, create_observable_gauge

logger = logging.getLogger(__name__)

# How long the monitor sleeps between measurements.  Short enough that a stall
# of a few hundred milliseconds is caught, long enough that the monitor itself
# costs nothing measurable.
DEFAULT_INTERVAL_SECONDS = 0.5


class EventLoopLagMonitor:
    """
    Measures how late the running event loop wakes a sleeping task.

    ``sleep`` and ``clock`` default to ``asyncio.sleep`` and ``time.monotonic``
    and can be replaced for tests.
    """

    def __init__(self, interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 clock: Callable[[], float] = time.monotonic):
        self.interval_seconds = interval_seconds
        self._sleep = sleep
        self._clock = clock
        self._max_lag = 0.0
        self._task: asyncio.Task | None = None
        create_observable_gauge(METER_PROVIDER, MetricNaming.EVENT_LOOP_LAG_SECONDS.value,
                                self.lag_observations,
                                'Max event-loop wake-up lag since the last export',
                                unit='s')

    def lag_observations(self, _options=None):
        """Observable-gauge callback: the max lag since the last read, then reset."""
        value = self._max_lag
        self._max_lag = 0.0
        return [Observation(value)]

    async def measure_once(self) -> float:
        """Sleep one interval and record how late the wake-up was."""
        started = self._clock()
        await self._sleep(self.interval_seconds)
        lag = max(0.0, self._clock() - started - self.interval_seconds)
        self._max_lag = max(self._max_lag, lag)
        return lag

    async def _run(self) -> None:
        while True:
            await self.measure_once()

    def start(self) -> None:
        """Start measuring on the running loop.  Safe to call twice."""
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.get_running_loop().create_task(self._run(), name='event-loop-lag')
        logger.info('Event loop lag monitor started (interval: %ss)', self.interval_seconds)

    async def stop(self) -> None:
        """Stop measuring and wait for the task to finish."""
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
