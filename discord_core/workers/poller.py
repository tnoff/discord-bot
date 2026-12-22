'''
The loop every metrics poller runs: refresh on a cadence, keep the last values when a refresh fails.

OTel gauge callbacks are synchronous and the state they report lives behind async calls, so each pod has pollers
that read it into cached values. Four of them (the queue, broker, commands and expansion metrics) had each copied the
same loop, and none reported whether it was still running: a poller that died or wedged left its gauges frozen at
the last value, and the pod read as healthy. This is the one loop, and it reports into the pod's ``LoopHealth`` like
any other worker does, so a poller that stops refreshing is a stalled worker.

A refresh that raises is not a success, so a poller whose source stays unreachable goes stale like any loop that
stops completing iterations; it has three missed ticks (``Worker.interval_seconds``) before the pod says so.
'''
import asyncio
import logging
from typing import Awaitable, Callable

from discord_core.utils.loop_health import LoopHealth

logger = logging.getLogger(__name__)


async def poll_until_stopped(refresh: Callable[[], Awaitable], stop_event: asyncio.Event, interval: float,
                             label: str, health: LoopHealth | None = None) -> None:
    '''
    Run ``refresh`` every ``interval`` seconds until ``stop_event`` is set.

    The wait between ticks is a bounded wait on the stop event, so a shutdown is picked up at once. A refresh that
    raises is logged and the cached values it was meant to update stay as they were. ``health`` is the poller's
    ``LoopHealth``, if it is watched: a refresh that returns is a success, one that raises is an error.
    '''
    while not stop_event.is_set():
        try:
            await refresh()
            if health is not None:
                health.record_success()
        except Exception:
            if health is not None:
                health.record_error()
            logger.exception('%s :: refresh failed; keeping last values', label)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
