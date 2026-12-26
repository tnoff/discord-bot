'''
Background queue poller for the standalone YouTube-Music search process.

The polling body lives on QueueMetricsBase (shared with the downloader); this module names the search queue.
The pod's shared backoff window is its own, kept under discord_bot:ytmusic_search:*, apart from the download
egress buckets.
'''
from typing import ClassVar

from discord_core.workers.queue_metrics import DEFAULT_POLL_INTERVAL_SECONDS, QueueMetricsBase

__all__ = ['SearchMetrics', 'DEFAULT_POLL_INTERVAL_SECONDS']


class SearchMetrics(QueueMetricsBase):
    '''Polls Redis-backed search state into gauge-friendly cached values.'''

    QUEUE_NAME: ClassVar[str] = 'search'

    async def oldest_wait_seconds(self) -> float:
        '''The queue time is in each search's score, so the age is exact.'''
        return await self._worker.oldest_waiting_age()
