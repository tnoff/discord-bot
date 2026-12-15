'''
The tests the download-result queues share.

RedisDownloadResultQueue (what production runs) and AsyncioDownloadResultQueue (its test double)
are one contract, so the cases that do not depend on the backing store are stated once. A test
module subclasses ``DownloadResultQueueSuite`` and supplies ``make_queue``.
'''
import pytest

from testing.helpers import minimal_download_result


class DownloadResultQueueSuite:
    '''Cases every download-result queue must pass. Not collected itself.'''

    def make_queue(self):
        '''A fresh, empty queue.'''
        raise NotImplementedError('make_queue')

    @pytest.mark.asyncio
    async def test_depth_counts_what_is_queued(self):
        '''depth() is 0 when empty and counts each put.'''
        q = self.make_queue()
        assert await q.depth() == 0
        await q.put(minimal_download_result())
        assert await q.depth() == 1
        await q.put(minimal_download_result())
        assert await q.depth() == 2
