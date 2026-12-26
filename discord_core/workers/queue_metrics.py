'''
Shared background poller for the standalone worker pods.

A worker pod's state lives in Redis behind async calls, and OTEL gauge callbacks are synchronous. This poller
periodically reads the worker's status_snapshot() into cached values the callbacks return, so a slow or unavailable
Redis never blocks the metric export path; a failed refresh keeps the last-known values until the next tick.

It publishes the pod's queue on the shared `queue_depth` and `queue_oldest_wait_seconds` gauges
(`discord_core.utils.queue_depth`). The shared backoff window is logged when it opens and closes rather than
exported: it is a number to read beside the logs, not one to alert on. The downloader and the YouTube-Music search
pod share this body, and each subclass supplies its queue name.
'''
import asyncio
import logging
from typing import ClassVar

from discord_core.utils.loop_health import LoopHealth
from discord_core.utils.queue_depth import WAITING, publish_queue_depth
from discord_core.workers.poller import poll_until_stopped

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECONDS = 15.0


class QueueMetricsBase:
    '''Polls a Redis-backed worker's status_snapshot into the shared queue gauges.'''

    # The ``queue`` this pod's depth is reported under on queue_depth.
    QUEUE_NAME: ClassVar[str]

    def __init__(self, worker):
        self._worker = worker
        self._queue_depth = 0
        self._oldest_wait_seconds = 0.0
        self._backoff_open = False
        publish_queue_depth(self.QUEUE_NAME, lambda: {WAITING: self._queue_depth},
                            lambda: self._oldest_wait_seconds)

    async def oldest_wait_seconds(self) -> float:
        '''
        How long the longest-waiting request has waited, in seconds; the pod's metrics class says how it reads it.

        A queue that stores each request's queue time reports the exact age. The default is 0, for a pod that
        has not said.
        '''
        return 0.0

    async def refresh(self) -> None:
        '''Read current state from Redis into the cached gauge values.

        Raises on Redis errors — run() is responsible for catching and keeping
        the previous values.
        '''
        snapshot = await self._worker.status_snapshot()
        self._queue_depth = sum(snapshot['queue_sizes'].values())
        self._log_backoff(snapshot['backoff_seconds_remaining'] or 0)
        self._oldest_wait_seconds = await self.oldest_wait_seconds()

    def _log_backoff(self, seconds: float) -> None:
        '''Log the shared backoff window when it opens and when it closes, not on every poll.'''
        if seconds and not self._backoff_open:
            logger.info('%s backoff window open, %s seconds remaining', self.__class__.__name__, seconds)
        elif not seconds and self._backoff_open:
            logger.info('%s backoff window closed', self.__class__.__name__)
        self._backoff_open = bool(seconds)

    async def run(self, stop_event: asyncio.Event, interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
                  health: LoopHealth | None = None) -> None:
        '''Refresh on each tick until stop_event is set, reporting into ``health`` when the pod watches it.'''
        await poll_until_stopped(self.refresh, stop_event, interval, self.__class__.__name__, health)
