'''
A reliable claim on the shared download-result list.

The list (``RESULT_QUEUE_KEY``) is the one the downloader's POST fills. ``GET /results/next`` pops it
destructively, so a consumer that dies between the pop and the hand-off loses the result. The result
worker claims instead: ``LMOVE`` takes the oldest result onto a processing list of its own, and the
result stays there until the hand-off is done. A worker whose lease key has lapsed (the pod died) has
its processing list put back on the shared list by any other worker's reaper.

Old pods that still pop with ``RPOP`` and workers that claim with ``LMOVE`` can share the list: each
result goes to exactly one of them.

Hand-off is at-least-once, so ``mark_done`` / ``is_done`` guard the one step that is not idempotent.
'''
import asyncio

from discord_core.clients.redis_client import RedisManager
from discord_core.workers.redis_queues import RESULT_QUEUE_KEY
from discord_core.workers.wake_signal import WakeSignal

from discord_broker.workers.broker_registry import SCAN_COUNT

# Left whenever a result is added or put back, and waited on by an idle worker.
RESULT_WAKE_KEY = 'discord_bot:broker:results:wake'
PROCESSING_KEY_PREFIX = 'discord_bot:broker:results:processing:'
LEASE_KEY_PREFIX = 'discord_bot:broker:results:worker:'
ATTEMPTS_KEY_PREFIX = 'discord_bot:broker:results:attempts:'
DONE_KEY_PREFIX = 'discord_bot:broker:results:done:'

LEASE_SECONDS = 60
BOOKKEEPING_TTL_SECONDS = 3600


class DownloadResultClaims:
    '''Claim, ack, release and reap over the result list, for one worker.'''

    def __init__(self, manager: RedisManager, worker_id: str):
        self._manager = manager
        self._worker_id = worker_id
        self._wake = WakeSignal(manager, RESULT_WAKE_KEY)
        self._processing_key = f'{PROCESSING_KEY_PREFIX}{worker_id}'

    @property
    def _client(self):
        return self._manager.client

    async def refresh_lease(self) -> None:
        '''Say this worker is alive; its processing list is left alone while this key exists.'''
        await self._client.set(f'{LEASE_KEY_PREFIX}{self._worker_id}', '1', ex=LEASE_SECONDS)

    async def claim(self) -> str | None:
        '''Take the oldest result onto this worker's processing list, and return its JSON, or None.'''
        return await self._client.lmove(RESULT_QUEUE_KEY, self._processing_key, 'RIGHT', 'LEFT')

    async def ack(self, raw: str) -> None:
        '''The hand-off is done; forget the result.'''
        await self._client.lrem(self._processing_key, 1, raw)

    async def release(self) -> bool:
        '''
        Put the most recently claimed result back for another try, as the next one to be claimed.

        Returns False when there was nothing on the processing list.
        '''
        if await self._client.lmove(self._processing_key, RESULT_QUEUE_KEY, 'LEFT', 'RIGHT') is None:
            return False
        await self._wake.notify_quietly()
        return True

    async def wait_for_result(self, timeout: float, stop_event: asyncio.Event) -> None:
        '''Block while the list is empty: until a result is added or put back, shutdown, or `timeout`.'''
        await self._wake.wait(timeout, stop_event)

    async def reap(self) -> int:
        '''
        Put back every result held by a worker whose lease has lapsed. Returns how many.

        A worker that is alive but slow can lose a result this way; the hand-off being at-least-once
        and guarded by ``is_done`` is what makes that harmless.
        '''
        moved = 0
        async for key in self._client.scan_iter(f'{PROCESSING_KEY_PREFIX}*', count=SCAN_COUNT):
            worker_id = key[len(PROCESSING_KEY_PREFIX):]
            if worker_id == self._worker_id or await self._client.exists(f'{LEASE_KEY_PREFIX}{worker_id}'):
                continue
            while await self._client.lmove(key, RESULT_QUEUE_KEY, 'LEFT', 'RIGHT') is not None:
                moved += 1
        if moved:
            await self._wake.notify_quietly()
        return moved

    async def processing_depth(self) -> int:
        '''Results this worker holds right now.'''
        return await self._client.llen(self._processing_key)

    async def record_attempt(self, request_uuid: str) -> int:
        '''Count one failed hand-off of a request and return the total so far.'''
        key = f'{ATTEMPTS_KEY_PREFIX}{request_uuid}'
        attempts = await self._client.incr(key)
        await self._client.expire(key, BOOKKEEPING_TTL_SECONDS)
        return attempts

    async def is_done(self, request_uuid: str) -> bool:
        '''Whether this request's hand-off has already completed.'''
        return bool(await self._client.exists(f'{DONE_KEY_PREFIX}{request_uuid}'))

    async def mark_done(self, request_uuid: str) -> None:
        '''Record that this request's hand-off completed, so a repeat is skipped.'''
        await self._client.set(f'{DONE_KEY_PREFIX}{request_uuid}', '1', ex=BOOKKEEPING_TTL_SECONDS)
