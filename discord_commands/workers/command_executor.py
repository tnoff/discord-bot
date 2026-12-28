'''
Runs accepted commands, one at a time per guild, in the order they were accepted.

``POST /commands/{command}`` answers 202 once a command is on its guild's Redis list
(workers/command_claims.py), not once it has run, so this is where "`play` then `skip` quickly" is
settled: each guild has its own list and its own worker task, so the pod runs a guild's commands in
arrival order and one guild's slow command holds up no other guild.

A worker claims a command, runs it, then acks it. Until the ack the command sits on the worker's
processing list, so a pod that dies with it in hand does not lose it: any pod's reaper puts it back
once the dead worker's lease lapses. That makes the queue at-least-once, and a command is not
idempotent (``play`` twice queues twice), so the executor marks a command *started* just before it
runs it. A claim that finds the mark is a repeat, and workers/redelivery.py says whether to run it
again or to tell the user it was interrupted.

The ``request_id`` the sender attaches is how a replay of the same request, from a network retry or
a proxy, is dropped: ids seen in the last ``dedup_ttl`` seconds are reported as duplicates and not
queued again.

A command that raises is logged and its span marked as an error; the guild's next command still
runs. The user sees nothing, which is what the gateway's ``on_command_error`` did for the same
exception.

On shutdown the pod stops accepting first (the HTTP drain), then ``close`` lets each guild's worker
run what it holds for ``drain_seconds`` before cancelling. A command cut off is put back on its
list; the next pod to claim it finds it started.
'''
import asyncio
import json
from asyncio import CancelledError, Task, create_task
from contextvars import Context
from enum import Enum
from logging import Logger, getLogger
from typing import Awaitable, Callable

from opentelemetry.trace.status import StatusCode
from pydantic import BaseModel

from discord_core.types.command_envelope import CommandEnvelope
from discord_core.types.command_wire import parse_args
from discord_core.utils.loop_health import LoopHealth
from discord_core.utils.otel import async_otel_span_wrapper, consumer_span
from discord_core.workers.drain import drain_tasks

from discord_commands.workers.command_claims import CommandClaims
from discord_commands.workers.redelivery import INTERRUPTED_MESSAGE, reruns

OTEL_SPAN_PREFIX = 'commands'


class CommandOutcome(Enum):
    '''Why a stored command was not run, the value of `command.outcome` on its `commands.drop` span.'''
    UNREADABLE = 'unreadable'      # written by a build this one cannot read
    NO_HANDLER = 'no_handler'      # a command this build has no handler for
    INTERRUPTED = 'interrupted'    # claimed again after it started, and not safe to repeat; the user was told
    GIVEN_UP = 'given_up'          # claimed too often; the user was told


# The deliberate ones leave the span OK; the rest are a fault of the build or of the command.
_FAULTS = frozenset({CommandOutcome.UNREADABLE, CommandOutcome.NO_HANDLER, CommandOutcome.GIVEN_UP})
# The queue this executor consumes, as `queue_depth` names it.
COMMANDS_QUEUE = 'commands'
# The budget a job gets to finish what it holds once SIGTERM lands, when it names none. The whole shutdown
# runs inside the pod's termination grace period, so the jobs drain side by side (cli/commands.py).
DEFAULT_DRAIN_SECONDS = 10.0

# A handler runs one command: who sent it, then the arguments already validated against the
# command's model in discord_core.types.command_args.
Handler = Callable[[CommandEnvelope, BaseModel], Awaitable[None]]
# Tells the user something about a command of theirs that will not run.
Notify = Callable[[CommandEnvelope, str], Awaitable[None]]

# Long enough to cover a retry storm or a proxy replay.
DEFAULT_DEDUP_TTL_SECONDS = 600
# A command claimed this many times is dropped: whatever it does keeps taking its worker down.
MAX_CLAIMS = 3
# How often the maintenance task refreshes the lease, picks up guilds with work and no worker, and reaps.
MAINTENANCE_SECONDS = 5.0
REAP_EVERY = 6


def encode(command: str, envelope: CommandEnvelope, args: BaseModel, request_id: str, span_context: dict | None) -> str:
    '''A command as it is stored on the list.'''
    return json.dumps({'command': command, 'envelope': envelope.model_dump(mode='json'),
                       'args': args.model_dump(mode='json'), 'request_id': request_id,
                       'span_context': span_context})


class CommandExecutor:
    '''Per-guild FIFO, kept in Redis, over a registry of command handlers.'''

    def __init__(self, handlers: dict[str, Handler], claims: CommandClaims, notify: Notify,
                 logger: Logger | None = None, dedup_ttl: int = DEFAULT_DEDUP_TTL_SECONDS,
                 drain_seconds: float = DEFAULT_DRAIN_SECONDS, maintenance_seconds: float = MAINTENANCE_SECONDS):
        self.handlers = handlers
        self.drain_seconds = drain_seconds
        self.logger = logger or getLogger(__name__)
        self._claims = claims
        self._notify = notify
        self._dedup_ttl = dedup_ttl
        self._maintenance_seconds = maintenance_seconds
        self._workers: dict[int, Task] = {}
        self._maintenance: Task | None = None
        # Set when the pod starts draining: no guild worker claims another command after it.
        self._closing = False
        self._health: LoopHealth | None = None

    def watch(self, health: LoopHealth) -> None:
        '''
        Report the maintenance task into ``health``, the pod's loop-health entry for this executor.

        The maintenance task is what finds guilds with commands and no worker, and keeps the lease that stops
        another pod reaping this one's commands, so a pass that stops completing is the executor wedged. A pass
        that raises is logged and retried, and counts as an error, not a success.
        '''
        self._health = health

    def serves(self, command: str) -> bool:
        '''Whether this build has a handler for the command.'''
        return command in self.handlers

    async def start(self) -> None:
        '''Pick up what a previous pod left, and keep doing so while this one runs.'''
        await self._claims.refresh_lease()
        await self._sweep(reap=True)
        self._maintenance = create_task(self._maintain())

    async def submit(self, command: str, envelope: CommandEnvelope, args: BaseModel, request_id: str,
                     span_context: dict | None = None) -> bool:
        '''
        Queue a command on its guild's list. Returns True, queueing nothing, when this ``request_id``
        was already accepted. The command must be one this executor ``serves``. Raises when Redis
        cannot take it, so the sender is not told 202 for a command that is nowhere.
        '''
        payload = encode(command, envelope, args, request_id, span_context)
        if not await self._claims.accept(envelope.guild_id, request_id, payload, self._dedup_ttl):
            return True
        self._ensure_worker(envelope.guild_id)
        return False

    async def close(self):
        '''
        Stop looking for work, then let each guild worker finish the command it is on, for ``drain_seconds``
        before cancelling them. A worker claims nothing more once this is called: what is still queued stays
        on its list for the next pod, which picks the guild up at startup. A command cut off is put back on
        its list the same way.
        '''
        self._closing = True
        if self._maintenance is not None:
            self._maintenance.cancel()
            await asyncio.gather(self._maintenance, return_exceptions=True)
            self._maintenance = None
        await drain_tasks(list(self._workers.values()), self.drain_seconds, self.logger, 'CommandExecutor')

    def _ensure_worker(self, guild_id: int) -> None:
        if not self._closing and guild_id not in self._workers:
            # An empty context, not the caller's: this is called from the request that queued a command, and the
            # worker outlives it, running every command that follows for the guild. In the request's context each
            # one's span would be a child of that one request's span.
            self._workers[guild_id] = create_task(self._drain(guild_id), context=Context())

    async def _maintain(self) -> None:
        '''Keep the lease alive, and start a worker for any guild that has commands and none.'''
        ticks = 0
        while True:
            await asyncio.sleep(self._maintenance_seconds)
            ticks += 1
            try:
                await self._claims.refresh_lease()
                await self._sweep(reap=ticks % REAP_EVERY == 0)
                if self._health is not None:
                    self._health.record_success()
            except Exception:
                if self._health is not None:
                    self._health.record_error()
                self.logger.exception('CommandExecutor :: maintenance failed, trying again')

    async def _sweep(self, reap: bool) -> None:
        if reap:
            revived = await self._claims.reap()
            if revived:
                async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.reap',
                                                   attributes={'commands.reaped': sum(revived.values())}):
                    pass
                self.logger.warning(f'CommandExecutor :: put back commands held by a dead worker, guilds {sorted(revived)}')
        for guild_id in await self._claims.guilds():
            self._ensure_worker(guild_id)

    async def _drain(self, guild_id: int):
        '''Run one guild's commands, oldest first, until it has none left.'''
        try:
            while not self._closing:
                raw = await self._claims.claim(guild_id)
                if raw is None:
                    if await self._claims.finish_guild(guild_id):
                        return
                    continue
                await self._handle(guild_id, raw)
        except CancelledError:
            self.logger.warning(f'CommandExecutor :: guild {guild_id} cancelled mid-command, '
                                'leaving its commands on the list for the next pod')
            raise
        finally:
            del self._workers[guild_id]

    async def _handle(self, guild_id: int, raw: str):
        '''Run one claimed command, or decide not to, and ack it.'''
        try:
            item = json.loads(raw)
            command, request_id = item['command'], item['request_id']
            envelope = CommandEnvelope.model_validate(item['envelope'])
            args = parse_args(command, item['args'])
        except Exception:
            # Written by a build this one does not understand; running it would be a guess.
            self.logger.exception(f'CommandExecutor :: dropping a stored command it cannot read in guild {guild_id}')
            await self._drop(CommandOutcome.UNREADABLE, {'music.guild_id': guild_id})
            await self._claims.ack(guild_id, raw)
            return
        if command not in self.handlers:
            self.logger.error(f'CommandExecutor :: dropping "{command}" in guild {guild_id}: no handler in this build')
            await self._drop(CommandOutcome.NO_HANDLER,
                             {'music.guild_id': guild_id, 'command.name': command, 'command.request_id': request_id})
            await self._claims.ack(guild_id, raw)
            return
        claims = await self._claims.record_claim(request_id)
        first_run = await self._claims.mark_started(request_id)
        if claims > MAX_CLAIMS or (not first_run and not reruns(command)):
            self.logger.warning(f'CommandExecutor :: not running "{command}" ({request_id}) again in guild {guild_id}, '
                                f'claimed {claims} time(s)')
            await self._drop(CommandOutcome.GIVEN_UP if claims > MAX_CLAIMS else CommandOutcome.INTERRUPTED,
                             {'music.guild_id': guild_id, 'command.name': command, 'command.request_id': request_id,
                              'command.claims': claims})
            await self._tell(envelope)
        else:
            try:
                await self._run(command, envelope, args, request_id, item.get('span_context'), first_run)
            except CancelledError:
                await self._claims.release(guild_id)
                raise
        await self._claims.ack(guild_id, raw)

    async def _drop(self, outcome: CommandOutcome, attributes: dict) -> None:
        '''Record that a stored command was not run, as a span: its rate by `command.outcome` is the count.'''
        async with consumer_span(f'{OTEL_SPAN_PREFIX}.drop', COMMANDS_QUEUE,
                                 attributes={'command.outcome': outcome.value, **attributes}) as span:
            if outcome in _FAULTS:
                span.set_status(StatusCode.ERROR)

    async def _tell(self, envelope: CommandEnvelope):
        '''Say the command was interrupted. A reply that fails is logged, and the command is still dropped.'''
        try:
            await self._notify(envelope, INTERRUPTED_MESSAGE)
        except Exception:
            self.logger.exception(f'CommandExecutor :: could not tell guild {envelope.guild_id} a command was interrupted')

    async def _run(self, command: str, envelope: CommandEnvelope, args: BaseModel, request_id: str,
                   span_context: dict | None, first_run: bool = True):
        '''Run one command's handler inside a span linked to the gateway span that sent it.

        `command.delivery` is `rerun` for a command claimed again after it started and safe to repeat.'''
        attributes = {'music.guild_id': envelope.guild_id, 'command.name': command,
                      'command.request_id': request_id, 'command.delivery': 'first' if first_run else 'rerun'}
        async with consumer_span(f'{OTEL_SPAN_PREFIX}.run', COMMANDS_QUEUE, attributes=attributes,
                                 span_contexts=[span_context]) as span:
            try:
                await self.handlers[command](envelope, args)
            except Exception:
                self.logger.exception(f'Command "{command}" failed in guild {envelope.guild_id}')
                span.set_status(StatusCode.ERROR)
