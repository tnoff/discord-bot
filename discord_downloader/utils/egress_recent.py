'''
The most recent outcomes per egress exit, per city and pool-wide, kept in Redis.

The exit-ejection sweep judges by *attempts*, not by time (tnoff/discord-bot#1038).  A bot that is
idle for days and busy for an afternoon has nothing useful in "the last six hours", and the same
window is dominated by whichever session ran last.  So each attempt is also pushed onto capped lists:

    discord_bot:download:egress_recent:exit:<exit>    last EXIT_CAP outcomes through one exit
    discord_bot:download:egress_recent:city:<city>    last CITY_CAP outcomes through one city
    discord_bot:download:egress_recent:pool           last POOL_CAP outcomes through any exit
    discord_bot:download:egress_recent:probe:<exit>   last PROBE_CAP failed background probes
    discord_bot:download:egress_recent:total          every attempt ever counted (no TTL, never trimmed)

The ``total`` counter is the clock for ejections: an ejected exit is out for the next N downloads, not
the next N hours (``egress_ejection``), so an idle bot does not spend an ejection.  Failed probes are not
downloads and do not move it.

Each entry is ``<epoch seconds>:<outcome>``, newest first.  Every list expires ``RECENT_TTL_SECONDS``
after its last write, so evidence from a long-gone traffic pattern ages out on its own.

``RecentOutcomes.record`` is synchronous and only buffers, like ``EgressStatsTracker.record``, so the
download path never waits on Redis; ``run`` writes the buffer out every few seconds and once more on
shutdown.  A failed write keeps the buffer (bounded) and only logs.
'''
import asyncio
import time
from collections import deque

from discord_core.utils.common import LoggingConfig, get_logger
from discord_downloader.utils.egress_stats import OUTCOME_PROBE_FAILED, flush_until_stopped
from discord_downloader.utils.integrations.egress_pool import city_of

# A failed background probe is not a download attempt, so it is kept apart from the exit's attempts and
# never counts toward the attempt caps.
KEY_PREFIX = 'discord_bot:download:egress_recent'
POOL_KEY = f'{KEY_PREFIX}:pool'
ATTEMPTS_KEY = f'{KEY_PREFIX}:total'
EXIT_PREFIX = f'{KEY_PREFIX}:exit:'
CITY_PREFIX = f'{KEY_PREFIX}:city:'
PROBE_PREFIX = f'{KEY_PREFIX}:probe:'

EXIT_CAP = 20
CITY_CAP = 20
POOL_CAP = 200
PROBE_CAP = 10
RECENT_TTL_SECONDS = 14 * 24 * 3600
FLUSH_INTERVAL_SECONDS = 5.0
# Bound on what a Redis outage can pile up; the oldest buffered outcomes go first.
MAX_BUFFERED = 5000


def exit_key(exit_name: str) -> str:
    '''Redis list of the exit's most recent outcomes.'''
    return f'{EXIT_PREFIX}{exit_name}'


def city_key(city: str) -> str:
    '''Redis list of the city's most recent outcomes.'''
    return f'{CITY_PREFIX}{city}'


def probe_key(exit_name: str) -> str:
    '''Redis list of the exit's most recent failed probes.'''
    return f'{PROBE_PREFIX}{exit_name}'


def parse_entry(raw: str) -> tuple[float, str]:
    '''``"1796776873.5:bot_flagged"`` -> ``(1796776873.5, 'bot_flagged')``.'''
    stamp, outcome = raw.split(':', 1)
    return float(stamp), outcome


async def read_outcomes(client, key: str) -> list[tuple[float, str]]:
    '''A list's entries, newest first.'''
    return [parse_entry(raw) for raw in await client.lrange(key, 0, -1)]


async def attempts_total(client) -> int:
    '''Download attempts counted so far; what an ejection measures its length against.'''
    return int(await client.get(ATTEMPTS_KEY) or 0)


async def clear(client, exits=(), cities=()) -> None:
    '''
    Forget the evidence for ``exits`` (their attempts and failed probes) and ``cities``.  An ejection
    does this so that what brought the exit back is judged on attempts made after it returned.
    '''
    keys = [key for name in exits for key in (exit_key(name), probe_key(name))]
    keys += [city_key(city) for city in cities]
    if keys:
        await client.delete(*keys)


class RecentOutcomes:
    '''
    Buffers ``(exit, outcome)`` and writes it to the capped Redis lists.

    ``redis_manager`` is read lazily (``.client`` raises until the pod's main loop has started it), so
    this can be built before the loop exists.
    '''

    def __init__(self, redis_manager, clock=time.time, logging_config: LoggingConfig | None = None):
        self.logger = get_logger('egress_recent', logging_config)
        self._manager = redis_manager
        self._clock = clock
        self._pending: deque = deque(maxlen=MAX_BUFFERED)

    def record(self, exit_name: str | None, outcome: str | None) -> None:
        '''Buffer one outcome; ignored without an exit or an outcome, like the stats tracker.'''
        if exit_name is None or outcome is None:
            return
        self._pending.append((exit_name, outcome, self._clock()))

    @staticmethod
    def _queue(pipe, key: str, entry: str, cap: int) -> None:
        pipe.lpush(key, entry)
        pipe.ltrim(key, 0, cap - 1)
        pipe.expire(key, RECENT_TTL_SECONDS)

    async def flush(self) -> bool:
        '''
        Write the buffered outcomes.  True when there was nothing to write or the write succeeded; a
        failure puts them back for the next flush and never raises.
        '''
        if not self._pending:
            return True
        batch = list(self._pending)
        self._pending.clear()
        try:
            pipe = self._manager.client.pipeline(transaction=False)
            attempts = 0
            for exit_name, outcome, stamp in batch:
                entry = f'{stamp:.3f}:{outcome}'
                if outcome == OUTCOME_PROBE_FAILED:
                    self._queue(pipe, probe_key(exit_name), entry, PROBE_CAP)
                    continue
                self._queue(pipe, exit_key(exit_name), entry, EXIT_CAP)
                self._queue(pipe, city_key(city_of(exit_name)), entry, CITY_CAP)
                self._queue(pipe, POOL_KEY, entry, POOL_CAP)
                attempts += 1
            if attempts:
                pipe.incrby(ATTEMPTS_KEY, attempts)
            await pipe.execute()
        except Exception as exc:  # pylint: disable=broad-exception-caught
            self.logger.warning('RecentOutcomes :: write of %d outcomes failed (%s); keeping them',
                                len(batch), exc)
            # Oldest first, ahead of anything recorded while the write was in flight.
            self._pending.extendleft(reversed(batch))
            return False
        return True

    async def run(self, stop_event: asyncio.Event, interval: float = FLUSH_INTERVAL_SECONDS) -> None:
        '''Flush every ``interval`` seconds until stop_event is set, then once more.'''
        await flush_until_stopped(self.flush, stop_event, interval)
