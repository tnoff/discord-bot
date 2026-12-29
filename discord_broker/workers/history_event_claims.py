'''
A reliable claim on the play-record list the history worker drains.

``finish_track`` pushes a record for every track that played out, and the history worker takes them off the
list to count the play and add it to the guild's history playlist. Popping the list destructively lost the
record held when the pod was killed. The worker claims instead, as the download-result worker does with its
results (``download_result_claims``): ``LMOVE`` takes the oldest record onto a processing list of this
process's own, where it stays until the record is written. A process whose lease key has lapsed (the pod died)
has its list put back on the record list by any other process's reaper.

The record is written at least once. A worker that is alive but slow past its lease can have its record
written a second time by another pod.
'''
import json
import os
import uuid as uuid_module

from discord_core.clients.redis_client import RedisManager
from discord_core.workers.wake_signal import WakeSignal

HISTORY_EVENTS_KEY = 'discord_bot:broker:history_events'
# Left whenever a play record is queued or put back, and waited on by the idle history worker.
HISTORY_WAKE_KEY = 'discord_bot:broker:history_wake'
# The most play records kept waiting for the history worker. A db that stays down long enough to
# fill this has bigger problems; past it the OLDEST records are dropped, so the newest plays are
# the ones kept.
HISTORY_EVENTS_MAX = 10000
HISTORY_EVENTS_TTL_SECONDS = 86400
HISTORY_PROCESSING_PREFIX = 'discord_bot:broker:history_events:processing:'
HISTORY_LEASE_PREFIX = 'discord_bot:broker:history_events:worker:'
HISTORY_LEASE_SECONDS = 60
HISTORY_SCAN_COUNT = 100

# Swap the record a worker is holding for its updated copy at the end the next pop takes from.
# KEYS: processing list, record list.  ARGV: updated record, record list ttl.
_RETRY_HISTORY_EVENT_LUA = '''
redis.call('DEL', KEYS[1])
redis.call('RPUSH', KEYS[2], ARGV[1])
redis.call('EXPIRE', KEYS[2], ARGV[2])
return 1
'''


class HistoryEventClaimsMixin:
    '''
    Claim, ack, retry, lease and reap over the play-record list, for one process.

    The host sets nothing itself: it calls ``_init_history_claims`` from its ``__init__`` and has ``_client``
    (the async Redis client).
    '''

    def _init_history_claims(self, manager: RedisManager, history_worker_id: str | None) -> None:
        '''Name this process's processing list (another pod puts it back if this one dies) and open the wake.'''
        self._history_wake = WakeSignal(manager, HISTORY_WAKE_KEY)
        worker_id = history_worker_id or f'{os.environ.get("HOSTNAME", "broker")}-{uuid_module.uuid4().hex[:8]}'
        self._history_worker_id = worker_id
        self._history_processing_key = f'{HISTORY_PROCESSING_PREFIX}{worker_id}'

    async def pop_history_event(self) -> dict | None:
        '''
        Take the oldest play record onto this process's processing list, or None when there is none.

        The record stays there until ``ack_history_event`` or ``retry_history_event``, so a worker killed
        meanwhile loses nothing: ``reap_history_events`` puts it back.
        '''
        raw = await self._client.lmove(HISTORY_EVENTS_KEY, self._history_processing_key, 'RIGHT', 'LEFT')
        return json.loads(raw) if raw else None

    async def ack_history_event(self) -> None:
        '''The record taken last is written (or given up on): forget it.'''
        await self._client.delete(self._history_processing_key)

    async def retry_history_event(self, event: dict) -> None:
        '''
        Swap the record taken last for its updated copy (what already succeeded is on it), at the end the next
        pop takes from, so it is retried before anything newer. One step, so no kill sees it in neither place
        or in both.
        '''
        await self._client.eval(_RETRY_HISTORY_EVENT_LUA, 2, self._history_processing_key, HISTORY_EVENTS_KEY,
                                json.dumps(event), HISTORY_EVENTS_TTL_SECONDS)
        await self._history_wake.notify_quietly()

    async def refresh_history_lease(self) -> None:
        '''Say this process is alive; its processing list is left alone while this key exists.'''
        await self._client.set(f'{HISTORY_LEASE_PREFIX}{self._history_worker_id}', '1', ex=HISTORY_LEASE_SECONDS)

    async def reap_history_events(self) -> int:
        '''Put back the records held by a process whose lease has lapsed, and return how many.'''
        moved = 0
        async for key in self._client.scan_iter(f'{HISTORY_PROCESSING_PREFIX}*', count=HISTORY_SCAN_COUNT):
            worker_id = key[len(HISTORY_PROCESSING_PREFIX):]
            if worker_id == self._history_worker_id or await self._client.exists(f'{HISTORY_LEASE_PREFIX}{worker_id}'):
                continue
            while await self._client.lmove(key, HISTORY_EVENTS_KEY, 'LEFT', 'RIGHT') is not None:
                moved += 1
        if moved:
            await self._client.expire(HISTORY_EVENTS_KEY, HISTORY_EVENTS_TTL_SECONDS)
            await self._history_wake.notify_quietly()
        return moved
