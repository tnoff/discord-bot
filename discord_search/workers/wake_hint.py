'''
Waking an idle search worker without letting the wake break the submit (#1355).

The wake token is only a hint: the queue holds the work, and an idle worker looks again when its wait
runs out. So a token that cannot be left (Redis dropped the connection between the write and the wake)
must not fail the submit that already stored the item, or the sender would retry work that is queued.
'''
from contextlib import suppress

from redis.exceptions import RedisError

from discord_core.workers.wake_signal import WakeSignal


async def notify_quietly(signal: WakeSignal) -> None:
    '''Leave a token, ignoring a Redis error: the worker's wait timeout finds the work anyway.'''
    with suppress(RedisError):
        await signal.notify()
