'''
The broker's download-result queue, waking the result worker when a result is added (#1355).

The downloader's POST to /downloads puts its result on the shared Redis list and the download-result worker
claims it from there. Wrapping the put is what lets that worker block until a result arrives instead of
polling the list once a second.
'''
from discord_core.interfaces.result_queue import DownloadResultQueue
from discord_core.types.download import DownloadResult
from discord_core.workers.wake_signal import WakeSignal


class WakingResultQueue(DownloadResultQueue):
    '''A DownloadResultQueue that leaves a wake token after every put.'''

    def __init__(self, queue: DownloadResultQueue, wake: WakeSignal):
        '''
        queue : The queue results are stored in
        wake : The signal the result worker waits on (the same key as its claims)
        '''
        self._queue = queue
        self._wake = wake

    async def put(self, result: DownloadResult) -> None:
        '''Store the result, then wake the worker.'''
        await self._queue.put(result)
        await self._wake.notify_quietly()

    async def depth(self) -> int:
        '''Results waiting in the underlying queue.'''
        return await self._queue.depth()

    async def head(self) -> str | None:
        '''The oldest result in the underlying queue.'''
        return await self._queue.head()
