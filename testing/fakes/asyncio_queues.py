'''
In-memory asyncio implementations of BundleStore, WorkQueue and the result
queues. Test fakes: production pods always use the Redis-backed versions.
Locking methods are no-ops, so acquire_lock always succeeds and release_lock
does nothing.

Built from `discord_core` alone, so any pod's tests may use it. The fakes that need a pod's own code live
beside it: `asyncio_delete_schedule.py` (the dispatcher's) and `broker_servers.py` (the broker's).
'''
import asyncio
from contextlib import AbstractAsyncContextManager, nullcontext
import itertools

from discord_core.interfaces.dispatch_protocols import BundleStore, QueueStats, WorkQueue
from discord_core.interfaces.result_queue import DownloadResultQueue


class AsyncioBundleStore(BundleStore):
    '''
    In-memory BundleStore backed by a plain dict.

    No persistence across process restarts; for tests.
    '''

    def __init__(self):
        self._store: dict[str, dict] = {}

    async def save(self, key: str, bundle_dict: dict) -> None:
        self._store[key] = bundle_dict

    async def delete(self, key: str) -> None:
        self._store.pop(key, None)

    async def load(self, key: str) -> dict | None:
        return self._store.get(key)

    async def load_all(self) -> dict[str, dict]:
        return dict(self._store)


class AsyncioWorkQueue(WorkQueue):
    '''
    In-memory WorkQueue backed by asyncio.PriorityQueue.

    Locking is a no-op: one process and one event loop, so there is no
    cross-pod contention to guard against.  Results are stored in a plain dict
    for fetch result delivery.
    '''

    def __init__(self, idle_wait: float | None = None):
        '''
        idle_wait : Longest an empty `dequeue` blocks, whatever timeout it was given. A worker loop polls with a
            1s timeout, so a test that stops one waits out that second; a small value makes the stop prompt.
        '''
        self._idle_wait = idle_wait
        self._queue: asyncio.PriorityQueue = asyncio.PriorityQueue()
        self._seq = itertools.count()
        self._dedup: set[str] = set()
        # Latest payload per unique member, mirroring the Redis payload key so the
        # newest content wins on coalesced updates. Non-unique enqueue() items carry
        # their payload inline in the queue tuple and never appear here.
        self._payloads: dict[str, dict] = {}
        self._results: dict[str, dict] = {}

    async def enqueue(self, member: str, payload: dict, priority: int) -> None:
        await self._queue.put((priority, next(self._seq), member, payload))

    async def enqueue_unique(self, member: str, payload: dict, priority: int,
                             overwrite: bool = True) -> None:
        # Keep the newest payload (overwrite) unless this is a lock-retry re-enqueue
        # carrying a possibly-stale payload (overwrite=False), which must not clobber
        # a newer update that arrived after the original dequeue.
        if overwrite or member not in self._payloads:
            self._payloads[member] = payload
        if member not in self._dedup:
            self._dedup.add(member)
            # Payload is also stored inline as a fallback; _payloads holds the
            # authoritative latest value resolved at dequeue time.
            await self._queue.put((priority, next(self._seq), member, payload))

    async def dequeue(self, timeout: float = 1.0) -> tuple[str, dict] | None:
        try:
            _priority, _seq, member, payload = await asyncio.wait_for(
                self._queue.get(), timeout=timeout if self._idle_wait is None else min(timeout, self._idle_wait)
            )
            self._dedup.discard(member)
            # Unique members store the live payload separately so coalesced updates
            # resolve to the latest content; fall back to the inline tuple payload.
            payload = self._payloads.pop(member, payload)
            return member, payload
        except asyncio.TimeoutError:
            return None

    async def stats(self) -> QueueStats:
        '''What is queued; nothing is held or aged in memory.'''
        return QueueStats(waiting=self._queue.qsize(), held=0, oldest_wait_seconds=0.0)

    def serving(self, _payload: dict) -> AbstractAsyncContextManager:
        '''Nothing to hold: the fake has one queue, not one per guild.'''
        return nullcontext()

    async def recover(self) -> int:
        '''Nothing is ever stranded in memory.'''
        return 0

    async def acquire_lock(self, _bundle_key: str) -> bool:
        '''No cross-pod contention in a test; always succeeds.'''
        return True

    async def release_lock(self, _bundle_key: str) -> None:
        '''No-op: nothing else holds the lock.'''

    async def store_result(self, request_id: str, result: dict) -> None:
        self._results[request_id] = result

    async def get_result(self, request_id: str) -> dict | None:
        return self._results.get(request_id)


class _AsyncioResultQueue:
    '''Shared asyncio.Queue backing for the bot-ready result queues.

    The download and search result queues are both FIFO asyncio.Queues that
    differ only in element type, so the put / depth / raw_queue
    plumbing lives here once and the two concrete queues just pin the ABC and
    element type.  ``raw_queue`` exposes the
    underlying asyncio.Queue so a test can read ``qsize()`` synchronously.
    '''

    def __init__(self, queue: asyncio.Queue | None = None):
        self._queue = queue if queue is not None else asyncio.Queue()

    @property
    def raw_queue(self) -> asyncio.Queue:
        '''The wrapped asyncio.Queue.'''
        return self._queue

    async def put(self, item) -> None:
        '''Append an item to the back of the queue.'''
        self._queue.put_nowait(item)

    async def depth(self) -> int:
        '''Return the number of items currently waiting in the queue.'''
        return self._queue.qsize()


class AsyncioDownloadResultQueue(_AsyncioResultQueue, DownloadResultQueue):
    '''In-memory DownloadResultQueue backed by asyncio.Queue.'''
