'''
Abstract base classes for the MessageDispatcher service.

BundleStore and WorkQueue define the interface that both in-process
(asyncio) and Redis-backed implementations must satisfy.
'''
from abc import ABC, abstractmethod
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass


@dataclass(frozen=True)
class QueueStats:
    '''What a work queue holds, for its depth gauges.'''
    # Items stored and not yet taken by a worker, across every guild's queue.
    waiting: int
    # Guilds a worker is serving: one item in flight each.
    held: int
    # Seconds the longest-waiting item has waited, 0 when nothing waits.
    oldest_wait_seconds: float


class BundleStore(ABC):
    '''Async interface for persisting mutable-bundle state.'''

    @abstractmethod
    async def save(self, key: str, bundle_dict: dict) -> None:
        '''Persist *bundle_dict* under *key*.'''

    @abstractmethod
    async def delete(self, key: str) -> None:
        '''Remove the bundle stored under *key*.'''

    @abstractmethod
    async def load(self, key: str) -> dict | None:
        '''Return the bundle dict for *key*, or None if not found.'''

    @abstractmethod
    async def load_all(self) -> dict[str, dict]:
        '''Return all persisted bundles keyed by their bundle key.'''


class WorkQueue(ABC):
    '''Async interface for the dispatch work queue.'''

    @abstractmethod
    async def enqueue(self, member: str, payload: dict, priority: int) -> None:
        '''Add a new entry to the queue.'''

    @abstractmethod
    async def enqueue_unique(self, member: str, payload: dict, priority: int,
                             overwrite: bool = True) -> None:
        '''Add an entry only if *member* is not already queued.

        When *overwrite* is True (the default, used for fresh updates) the stored
        payload is replaced so the newest content wins. When False (used by the
        lock-retry re-enqueue path, which may be carrying an already-stale payload)
        the payload is only written if none is currently stored — so a newer update
        that arrived between dequeue and re-enqueue is never clobbered.'''

    @abstractmethod
    async def dequeue(self, timeout: float = 1.0) -> tuple[str, dict] | None:
        '''Pop the most urgent item of a guild nobody is serving; return (member, payload) or None on timeout.

        Each guild has a queue of its own, served by one worker at a time: the guild stays held until the item
        has been run inside ``serving``, and no other worker is given one of its items before then.'''

    async def stats(self) -> QueueStats:
        '''Count what the queue holds: waiting items, held guilds, and the oldest wait.

        Not abstract, so a queue written before this existed (the test fake the pods' tests share, which runs
        against the released core until a pod adopts this) is still a WorkQueue. The default reports an
        empty queue; a queue that holds work overrides it.'''
        return QueueStats(waiting=0, held=0, oldest_wait_seconds=0.0)

    @abstractmethod
    def serving(self, payload: dict) -> AbstractAsyncContextManager:
        '''Hold the guild of a dequeued item while it runs, and hand the guild back after, however it ends.'''

    @abstractmethod
    async def recover(self) -> int:
        '''Put back work no worker would find (a guild left unserved by a worker that died, items a pod from
        before the per-guild queues left behind); return how many were put back.'''

    @abstractmethod
    async def acquire_lock(self, bundle_key: str) -> bool:
        '''Try to acquire the per-bundle execution lock; return True if acquired.'''

    @abstractmethod
    async def release_lock(self, bundle_key: str) -> None:
        '''Release the per-bundle execution lock.'''

    # The next four are notes a pod leaves for the others: a removal served by one pod has to be known to a
    # trailing update served by another. Not abstract, for the reason ``stats`` is not: a queue written before
    # they existed (the test fake the pods' tests share, which runs against the released core) is still a
    # WorkQueue, and one that knows nothing of other pods answers as a lone pod would, with no notes.

    async def tombstone(self, bundle_key: str) -> None:
        '''Record *bundle_key* as just removed, for every pod, for a few minutes.'''
        del bundle_key

    async def is_tombstoned(self, bundle_key: str) -> bool:
        '''True if any pod removed *bundle_key* within the tombstone's lifetime.'''
        del bundle_key
        return False

    async def note_bundle_guild(self, bundle_key: str, guild_id: int) -> None:
        '''Remember the guild *bundle_key* was last updated for, so any pod can route its removal.'''
        del bundle_key, guild_id

    async def take_bundle_guild(self, bundle_key: str) -> int | None:
        '''The guild noted for *bundle_key*, forgotten as it is read; None if nothing is noted.'''
        del bundle_key

    @abstractmethod
    async def store_result(self, request_id: str, result: dict) -> None:
        '''Persist a fetch result so it can be retrieved by request_id.'''

    @abstractmethod
    async def get_result(self, request_id: str) -> dict | None:
        '''Return the stored result dict, or None if not yet ready.'''
