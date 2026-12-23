'''
Storage interface for the bot-ready DownloadResult queue.

Lives in its own module — separate from broker_protocols.py — so the
dispatcher pod can pull RedisBundleStore / RedisWorkQueue from
workers/redis_queues.py without transitively importing the broker engine
(MediaBrokerBase pulls VideoCacheClient → discord_bot.database → sqlalchemy,
which the dispatcher pod doesn't ship).

The broker pod uses RedisDownloadResultQueue so every broker pod pushes onto, and its download-result
worker claims from, the one list, and broker-pod restarts don't lose work.  Tests use the
in-memory AsyncioDownloadResultQueue (testing/fakes/asyncio_queues.py).
'''
from abc import ABC, abstractmethod

from discord_core.types.download import DownloadResult


class DownloadResultQueue(ABC):
    '''Abstract bot-ready DownloadResult queue.'''

    @abstractmethod
    async def put(self, result: DownloadResult) -> None:
        '''Append a DownloadResult to the back of the queue.'''

    @abstractmethod
    async def depth(self) -> int:
        '''Return the number of results currently waiting in the queue.'''

    async def head(self) -> str | None:
        '''
        The result that has waited longest, as stored, or None when the queue is empty.

        For ``HeadAges``: a queue that stores no queue time is aged by watching its head. Not abstract, so a
        queue written before this existed is still a ``DownloadResultQueue`` (it reports no head).
        '''
        return None
