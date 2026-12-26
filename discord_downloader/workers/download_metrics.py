'''
Background queue poller for the standalone downloader process.

The polling body lives on QueueMetricsBase (shared with the YouTube-Music search pod); this module names the
download queue.
'''
from typing import ClassVar

from discord_core.workers.queue_metrics import DEFAULT_POLL_INTERVAL_SECONDS, QueueMetricsBase

__all__ = ['DownloadMetrics', 'DEFAULT_POLL_INTERVAL_SECONDS']


class DownloadMetrics(QueueMetricsBase):
    '''Polls Redis-backed downloader state into gauge-friendly cached values.'''

    QUEUE_NAME: ClassVar[str] = 'download'

    async def oldest_wait_seconds(self) -> float:
        '''The queue time is in each request's score, so the age is exact.'''
        return await self._worker.oldest_waiting_age()
