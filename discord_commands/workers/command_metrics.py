'''
Metrics for the commands pod's Redis queue (#1427).

Gauges (job="discord-commands"), polled from Redis into cached values so a slow Redis never blocks
the export path:
    queue_depth {queue="commands", state="waiting"} - commands accepted and not yet claimed, over every guild
    queue_depth {queue="commands", state="held"}    - commands this pod has claimed and not yet acked

What the executor decides is a span, not a counter: `commands.run` carries `command.delivery` (first, or
rerun for a repeat that was safe to run again), `commands.drop` a command not run (`command.outcome`:
unreadable, no_handler, interrupted, given_up) and `commands.reap` commands put back from a dead worker.

A depth that stays up means the workers have stopped draining. A `commands.drop` of `interrupted` or a
`commands.reap` is a pod that died with commands in hand.
'''
import asyncio
import logging

from discord_core.utils.loop_health import LoopHealth
from discord_core.utils.queue_depth import HELD, WAITING, HeadAges, publish_queue_depth
from discord_core.workers.poller import poll_until_stopped

from discord_commands.workers.command_claims import CommandClaims

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECONDS = 15.0

# LoopHealth registry key, which is the ``worker`` label on worker_healthy.
LOOP_COMMAND_METRICS = 'command_metrics'
JOB_LABEL = 'commands'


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
