'''
Metrics for the commands pod's Redis queue (#1427).

Gauges (job="discord-commands"), polled from Redis into cached values so a slow Redis never blocks
the export path:
    queue_depth {queue="commands", state="waiting"} - commands accepted and not yet claimed, over every guild
    queue_depth {queue="commands", state="held"}    - commands this pod has claimed and not yet acked

Counters, bumped where the executor decides:
    commands_redelivered {outcome} - a command claimed again after it started (or too many times):
                                     rerun (it was safe to), interrupted (not run; the user was told),
                                     given_up (claimed too often; not run; the user was told)
    commands_discarded   {outcome} - a stored command that was dropped unrun: unreadable, no_handler
    commands_reaped                - commands put back from workers whose lease had lapsed

A depth that stays up means the workers have stopped draining. A non-zero redelivered{interrupted} or
reaped is a pod that died with commands in hand.
'''
import asyncio
import logging
from enum import Enum

from discord_core.utils.loop_health import LoopHealth
from discord_core.utils.otel import METER_PROVIDER, AttributeNaming
from discord_core.utils.queue_depth import HELD, WAITING, HeadAges, publish_queue_depth
from discord_core.workers.poller import poll_until_stopped

from discord_commands.workers.command_claims import CommandClaims

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECONDS = 15.0

# LoopHealth registry key, which is the ``worker`` label on worker_healthy.
LOOP_COMMAND_METRICS = 'command_metrics'
JOB_LABEL = 'commands'


class CommandMetricNaming(Enum):
    '''Metric names the commands pod emits, and nothing else.'''
    REDELIVERED = 'commands_redelivered'
    DISCARDED = 'commands_discarded'
    REAPED = 'commands_reaped'


class CommandOutcome(Enum):
    '''The values of the ``outcome`` label on the two counters.'''
    RERUN = 'rerun'
    INTERRUPTED = 'interrupted'
    GIVEN_UP = 'given_up'
    UNREADABLE = 'unreadable'
    NO_HANDLER = 'no_handler'


_REDELIVERED = METER_PROVIDER.create_counter(
    name=CommandMetricNaming.REDELIVERED.value,
    description='Commands claimed again after they started, by what was done with them', unit='1')
_DISCARDED = METER_PROVIDER.create_counter(
    name=CommandMetricNaming.DISCARDED.value,
    description='Stored commands dropped without running, by reason', unit='1')
_REAPED = METER_PROVIDER.create_counter(
    name=CommandMetricNaming.REAPED.value,
    description='Commands put back from workers whose lease had lapsed', unit='1')


def record_redelivered(outcome: CommandOutcome) -> None:
    '''Count one command claimed again.'''
    _REDELIVERED.add(1, {AttributeNaming.OUTCOME.value: outcome.value})


def record_discarded(outcome: CommandOutcome) -> None:
    '''Count one stored command dropped unrun.'''
    _DISCARDED.add(1, {AttributeNaming.OUTCOME.value: outcome.value})


def record_reaped(count: int) -> None:
    '''Count commands put back from a dead worker.'''
    _REAPED.add(count)


class CommandMetrics:
    '''Polls the commands' Redis lists into gauge-friendly cached values.'''

    def __init__(self, claims: CommandClaims):
        self._claims = claims
        self._depth = 0
        self._held = 0
        # A list of JSON commands stores no queue time, so the oldest wait is how long each guild's head has been
        # watched, and the longest of them.
        self._head_ages = HeadAges()
        self._oldest_wait = 0.0
        publish_queue_depth(JOB_LABEL, lambda: {WAITING: self._depth, HELD: self._held}, lambda: self._oldest_wait)

    async def refresh(self) -> None:
        '''Read the current counts from Redis. Raises on a Redis error; run() keeps the last values.'''
        self._depth, self._held = await self._claims.counts()
        self._oldest_wait = self._head_ages.observe(await self._claims.heads())

    async def run(self, stop_event: asyncio.Event, interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
                  health: LoopHealth | None = None) -> None:
        '''Refresh on each tick until stop_event is set, reporting into ``health`` when the pod watches it.'''
        await poll_until_stopped(self.refresh, stop_event, interval, 'CommandMetrics', health)
