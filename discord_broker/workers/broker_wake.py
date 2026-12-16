'''
The broker pod's wake hints (#1355): a token left when a download result or a play record is waiting,
so the worker that drains it blocks until then instead of polling an empty list.

A token is only a hint. The list holds the work, and a worker looks again when its wait runs out, so a
token that cannot be written is logged and dropped rather than failing the request that stored the work.
'''
import logging

from redis.exceptions import RedisError

from discord_core.clients.redis_client import RedisManager
from discord_core.workers.wake_signal import WakeSignal

logger = logging.getLogger(__name__)


class BrokerWake:
    '''One WakeSignal whose token write never raises.'''

    def __init__(self, manager: RedisManager, key: str):
        self._signal = WakeSignal(manager, key)

    async def notify(self) -> None:
        '''Leave a token. A Redis error is logged: the worker's wait timeout finds the work anyway.'''
        try:
            await self._signal.notify()
        except RedisError as exc:
            logger.warning('Could not leave a wake token on %s, the worker will find the work when its wait ends: %s',
                           self._signal.key, exc)

    async def wait(self, timeout: float, stop_event) -> bool:
        '''Block for a token, shutdown or `timeout`; True when a token was taken.'''
        return await self._signal.wait(timeout, stop_event)
