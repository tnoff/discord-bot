'''
Metrics for the commands pod's Redis queue (#1427).

Gauges (job="discord-commands"), polled from Redis into cached values so a slow Redis never blocks
the export path:
    queue_depth {queue="commands", state="waiting"} - commands accepted and not yet claimed, over every guild
    queue_depth {queue="commands", state="held"}    - commands this pod has claimed and not yet acked
    command_queue_depth / command_queue_held        - the same two numbers under their old names, until their
                                                      consumers have moved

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

from opentelemetry.metrics import Observation

from discord_core.utils.otel import METER_PROVIDER, AttributeNaming, create_observable_gauge
from discord_core.utils.queue_depth import HELD, WAITING, publish_queue_depth

from discord_commands.workers.command_claims import CommandClaims

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECONDS = 15.0
JOB_LABEL = 'commands'


class CommandMetricNaming(Enum):
    '''Metric names the commands pod emits, and nothing else.'''
    QUEUE_DEPTH = 'command_queue_depth'
    QUEUE_HELD = 'command_queue_held'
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
        create_observable_gauge(METER_PROVIDER, CommandMetricNaming.QUEUE_DEPTH.value, self.depth_observations,
                                'Commands accepted and not yet claimed, over every guild')
        create_observable_gauge(METER_PROVIDER, CommandMetricNaming.QUEUE_HELD.value, self.held_observations,
                                'Commands this pod has claimed and not yet acked')
        publish_queue_depth(JOB_LABEL, lambda: {WAITING: self._depth, HELD: self._held})

    # OTEL observable-gauge callbacks, public so they can be exercised directly.
    def depth_observations(self, _options=None):
        '''The backlog.'''
        return [Observation(self._depth, attributes={AttributeNaming.BACKGROUND_JOB.value: JOB_LABEL})]

    def held_observations(self, _options=None):
        '''What this pod is in the middle of.'''
        return [Observation(self._held, attributes={AttributeNaming.BACKGROUND_JOB.value: JOB_LABEL})]

    async def refresh(self) -> None:
        '''Read the current counts from Redis. Raises on a Redis error; run() keeps the last values.'''
        self._depth, self._held = await self._claims.counts()

    async def run(self, stop_event: asyncio.Event, interval: float = DEFAULT_POLL_INTERVAL_SECONDS) -> None:
        '''Refresh on each tick until stop_event is set, which is picked up at once rather than after a tick.'''
        while not stop_event.is_set():
            try:
                await self.refresh()
            except Exception:
                logger.exception('CommandMetrics :: refresh failed; keeping last values')
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass
