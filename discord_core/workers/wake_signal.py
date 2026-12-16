'''
A wake hint beside a Redis work queue (#1355).

A worker that finds its queue empty used to sleep a fixed interval and look again, whether or not
anything was coming. A WakeSignal replaces the sleep: submitters ``notify()`` after they put work on
the queue, and an idle worker ``wait()``s on the signal, blocked in Redis and issuing no commands,
until a token arrives or its timeout runs out. It then goes back to the queue and pops as before.

The signal is only a hint. The queue stays the source of truth, so a lost token, an extra token or a
token that races a pop costs one empty pop or a wait of up to the timeout, never a lost or duplicated
item. That is also why every wait carries a timeout: work that becomes ready by time (a deferred
retry, an expired lease) is found when it runs out, not by a token.

The signal is a Redis list capped with LTRIM, so tokens do not pile up while no worker is listening.
A worker that never waits on it simply ignores the tokens, which is what lets a submitter pod be
released before its consumer does.
'''
import asyncio
import logging
from contextlib import suppress

from redis.exceptions import RedisError

from discord_core.clients.redis_client import RedisManager

logger = logging.getLogger(__name__)

# Tokens kept while nobody is listening. One is enough to wake a worker; the rest are for the
# workers that share the key (the downloader runs one driver per egress exit).
WAKE_LIST_CAP = 64

# Pause after a failed wait before the caller looks at the queue, and how far under the client's
# socket timeout a blocking wait is held.
ERROR_PAUSE_SECONDS = 1.0
SOCKET_TIMEOUT_MARGIN_SECONDS = 1.0


class WakeSignal:
    '''Push a token when work becomes ready; block until one arrives (or a timeout) when idle.'''

    def __init__(self, manager: RedisManager, key: str, cap: int = WAKE_LIST_CAP):
        '''
        manager : Owns the shared Redis connection
        key : Redis list holding the tokens, e.g. `<queue prefix>:wake`
        cap : Most tokens kept on the list
        '''
        self._manager = manager
        self._key = key
        self._cap = cap

    @property
    def key(self) -> str:
        '''Redis key of the token list.'''
        return self._key

    async def notify(self, count: int = 1) -> None:
        '''Leave `count` tokens, keeping the list at its cap. Call it after the work is on the queue.'''
        pipe = self._manager.client.pipeline(transaction=True)
        pipe.lpush(self._key, *(['1'] * count))
        pipe.ltrim(self._key, 0, self._cap - 1)
        await pipe.execute()

    async def notify_quietly(self, count: int = 1) -> bool:
        '''
        Leave `count` tokens, or log why not. Returns whether they were left.

        For a submit that has already stored its work: the token is a hint, the worker's wait timeout
        finds the work anyway, and raising here would fail a request that succeeded (and make the sender
        retry work that is queued). Only Redis errors are caught; anything else is a bug and still raises.
        '''
        try:
            await self.notify(count)
        except RedisError as exc:
            logger.warning('Could not leave a wake token on %s, the worker will find the work when its wait ends: %s',
                           self._key, exc)
            return False
        return True

    async def wait(self, timeout: float, stop_event: asyncio.Event | None = None) -> bool:
        '''
        Block for a token. Returns True when one was taken, False on timeout or when `stop_event` is set.

        A wait that is cut short by `stop_event` or cancellation may drop a token the server had just
        handed over. That is harmless: the token was only a hint, and the next wait times out into a pop.
        '''
        if timeout <= 0:
            # BLPOP treats 0 as "block forever", which is never what a caller asking for no wait means.
            return False
        if stop_event is None:
            return await self._take(timeout)
        if stop_event.is_set():
            return False
        taker = asyncio.create_task(self._take(timeout))
        stopper = asyncio.create_task(stop_event.wait())
        try:
            await asyncio.wait({taker, stopper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (taker, stopper):
                if not task.done():
                    task.cancel()
            for task in (taker, stopper):
                with suppress(asyncio.CancelledError):
                    await task
        return taker.done() and not taker.cancelled() and taker.result()

    async def _take(self, timeout: float) -> bool:
        try:
            return await self._manager.client.blpop(self._key, timeout=self._clamped(timeout)) is not None
        except RedisError as exc:
            # A Redis blip is not a reason to fail the worker loop: the token is only a hint and the caller
            # pops the queue next. Pause so a down Redis is not hammered, then let the caller carry on.
            logger.warning('Wait on wake list %s failed, carrying on to the queue: %s', self._key, exc)
            await asyncio.sleep(min(timeout, ERROR_PAUSE_SECONDS))
            return False

    def _clamped(self, timeout: float) -> float:
        '''
        `timeout`, kept below the client's socket timeout. A BLPOP that is allowed to outlast the socket
        read timeout fails with TimeoutError instead of returning empty (the downloader stalled on this).
        '''
        pool = getattr(self._manager.client, 'connection_pool', None)
        socket_timeout = getattr(pool, 'connection_kwargs', {}).get('socket_timeout')
        if socket_timeout and timeout >= socket_timeout:
            return max(socket_timeout - SOCKET_TIMEOUT_MARGIN_SECONDS, 0.1)
        return timeout
