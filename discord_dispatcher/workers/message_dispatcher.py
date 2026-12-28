import asyncio
import contextlib
import logging
from contextvars import Context
from dataclasses import asdict, dataclass
from datetime import datetime
from enum import IntEnum
from functools import cached_property, partial
from typing import Callable, List
import uuid

from aiohttp.client_exceptions import ServerDisconnectedError
from discord import Message
from discord.errors import HTTPException, NotFound
from discord.ext.commands import Bot

from opentelemetry import trace
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from discord_core.exceptions import CogMissingRequiredArg
from discord_core.utils.discord_context import DiscordContextNaming
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import (AttributeNaming, DispatchNaming, async_otel_span_wrapper, capture_span_context,
                                     consumer_span, publish_worker_health, span_links_from_context)

from discord_core.interfaces.dispatch_protocols import BundleStore, WorkQueue
from discord_core.types.dispatch_result import encode_error, is_not_found_error
from discord_core.types.fetched_message import FetchedMessage
from discord_core.types.results import (
    ChannelHistoryResultBody, DispatchErrorResultBody, GuildEmojisResultBody,
)

from discord_dispatcher.utils.discord_retry import async_retry_discord_message_command
from discord_dispatcher.workers.delete_messages import DeleteMessagesConfig, DeleteMessagesLoop, ScanLock
from discord_dispatcher.workers.delete_schedule import DeleteSchedule, PendingDelete
from discord_dispatcher.workers.guild_roles import GuildRolesCalls


# The queue this worker consumes, as `queue_depth` names it (dispatch_metrics.py reports it).
DISPATCH_QUEUE = 'dispatch'
# The schedule of messages to delete later, which the sweeper claims from as they fall due; also a `queue_depth` name.
DELETE_SCHEDULE_QUEUE = 'delete_schedule'

_DRAIN_TIMEOUT_SECONDS = 30

# Budget for flushing already-accepted fire-and-forget enqueues at shutdown.
# A single Redis push, so this is generous; kept well under the worker drain so
# the two together still fit inside the pod's termination grace period.
_ENQUEUE_DRAIN_TIMEOUT_SECONDS = 5

# Backoff after a transient worker-loop error (e.g. a Redis/Valkey blip) before
# retrying, so a persistent failure does not hot-spin the loop.
_WORKER_ERROR_BACKOFF_SECONDS = 1.0

# Delayed deletes (``delete_after``) are owned by the dispatcher, not discord.py: each one
# is recorded in the DeleteSchedule and swept here, so it survives a pod restart.
_DELETE_SWEEP_INTERVAL_SECONDS = 5.0
_DELETE_SWEEP_BATCH = 50
# A claimed delete is leased this long; a pod that dies mid-delete has it retried after.
_DELETE_LEASE_SECONDS = 60.0
# Claims (successful or not) before a delete that keeps failing is dropped and logged.
_DELETE_MAX_ATTEMPTS = 5

# How often a worker puts back work no worker would find (a guild whose worker died, items an older pod queued).
_RECOVER_INTERVAL_SECONDS = 30.0
# How long the delete-messages scan waits for a history fetch it queued before giving up on that channel.
_HISTORY_WAIT_SECONDS = 120.0
_HISTORY_POLL_SECONDS = 0.25

# LoopHealth registry key / heartbeat background_job value for the worker pool
LOOP_MESSAGE_DISPATCHER = 'message_dispatcher'

# Tombstone of recently-removed bundle keys. Under lock serialization a stale
# mutable: work item can trail a remove: for the same key (confirmed in Tempo: a
# process_mutable ran 154ms after remove_mutable completed on a cache hit). With
# nothing in the store the mutable would RE-CREATE the just-removed bundle and
# re-send its status message — now with no teardown behind it, so it strands
# forever. A short-lived tombstone lets a trailing mutable detect the removal and
# drop instead of re-creating.
#
# SCOPED to request_bundle-<uuid4> keys only: those are one-shot — a finished
# bundle is never legitimately recreated. play_order-<guild_id> keys (the
# now-playing message) ARE legitimately removed (empty-content update_mutable
# routes to remove_mutable) and RE-CREATED on the next song, so tombstoning them
# would suppress the now-playing message.
_TOMBSTONE_KEY_PREFIX = 'request_bundle-'
_TOMBSTONE_TTL_SECONDS = 300
# Prune expired tombstones opportunistically once the dict grows past this, to
# bound memory without a background sweeper.
_TOMBSTONE_PRUNE_THRESHOLD = 4096

# Work queue member prefixes — used when building and routing queue members.
_MEMBER_MUTABLE = 'mutable:'
_MEMBER_REMOVE = 'remove:'
_MEMBER_SEND = 'send:'
_MEMBER_DELETE = 'delete:'
_MEMBER_UPDATE_CHANNEL = 'update_channel:'
_MEMBER_FETCH_HISTORY = 'fetch_history:'
_MEMBER_FETCH_EMOJIS = 'fetch_emojis:'
_MEMBER_GUILD_ROLES = 'guild_roles:'
_MEMBER_SCHEDULED_DELETE = 'scheduled_delete:'

# Most fire-and-forget enqueues allowed to talk to Redis at once. Each one holds a pooled
# connection for its pipeline, and the Redis pool is finite (RedisManager max_connections, shared
# with the workers' blocking dequeues), so a burst of submissions (a backlog sweep) must queue up
# here instead of all grabbing a connection at the same time and losing with MaxConnectionsError.
_ENQUEUE_CONCURRENCY = 16


class DispatchPriority(IntEnum):
    '''Queue priority levels: lower value = higher priority.'''
    HIGH = 0    # mutable bundle sentinel
    NORMAL = 1  # one-off sends
    LOW = 2     # background reads (channel history, emojis)

# What an item goes back on the work queue as when its worker is cancelled at shutdown: the priority it was queued
# at, and whether it collapses with one already waiting (the same member queued again). The queue pops destructively,
# so an item a worker holds when it is cancelled is otherwise gone.
_REQUEUE_AS = (
    (_MEMBER_MUTABLE, DispatchPriority.HIGH, True),
    (_MEMBER_REMOVE, DispatchPriority.HIGH, True),
    (_MEMBER_UPDATE_CHANNEL, DispatchPriority.HIGH, True),
    (_MEMBER_SEND, DispatchPriority.NORMAL, False),
    (_MEMBER_DELETE, DispatchPriority.NORMAL, True),
    (_MEMBER_FETCH_HISTORY, DispatchPriority.LOW, False),
    (_MEMBER_FETCH_EMOJIS, DispatchPriority.LOW, False),
    (_MEMBER_GUILD_ROLES, DispatchPriority.LOW, False),
    (_MEMBER_SCHEDULED_DELETE, DispatchPriority.LOW, True),
)


# ---------------------------------------------------------------------------
# Mutable message tracking
# ---------------------------------------------------------------------------

@dataclass
class MessageContext:
    '''Track metadata for a single Discord message managed by a mutable bundle.'''
    guild_id: int
    channel_id: int
    message_id: int | None = None
    message_content: str | None = None
    delete_after: int | None = None

    def set_message(self, message: Message):
        '''Set the message ID after a message has been sent.'''
        self.message_id = message.id if message else None

    async def delete_message(self, get_channel: Callable) -> bool:
        '''Delete the message via a PartialMessage looked up from get_channel.'''
        if self.message_id is None:
            return False
        channel = get_channel(self.channel_id)
        if channel is None:
            return False
        try:
            await channel.get_partial_message(self.message_id).delete()
        except NotFound:
            return True
        return True

    async def edit_message(self, get_channel: Callable, **kwargs) -> bool:
        '''Edit the message via a PartialMessage looked up from get_channel.'''
        if self.message_id is None:
            return False
        channel = get_channel(self.channel_id)
        if channel is None:
            return False
        await channel.get_partial_message(self.message_id).edit(**kwargs)
        return True


class MessageMutableBundle:
    '''Collection of multiple mutable Discord messages.'''

    def __init__(self, guild_id: int, channel_id: int, sticky_messages: bool = True):
        self.guild_id = guild_id
        self.channel_id = channel_id
        self.sticky_messages = sticky_messages
        self.message_contexts: List[MessageContext] = []

    async def should_clear_messages(self, check_last_message_func: Callable) -> bool:
        '''Check if messages should be cleared (sticky check).'''
        if not self.message_contexts:
            return False
        if not self.sticky_messages:
            return False
        history_messages = await async_retry_discord_message_command(
            partial(check_last_message_func, len(self.message_contexts))
        )
        for count, hist_message in enumerate(history_messages):
            index = len(self.message_contexts) - 1 - count
            if index < 0:
                break
            context = self.message_contexts[index]
            if context.message_id is None or context.message_id != hist_message.id:
                return True
        return False

    def _match_existing_message_content(self, message_content: List[str], delete_after: int | None) -> dict:
        '''Find matching existing message contexts for new content.'''
        mapping = {}
        for (new_index, message) in enumerate(message_content):
            for (existing_index, context) in enumerate(self.message_contexts):
                if context.message_content == message and delete_after == context.delete_after:
                    mapping[existing_index] = new_index
                    break
        return mapping

    def get_message_dispatch(self, message_content: List[str], send_function: Callable,
                             get_channel: Callable,
                             clear_existing: bool = False,
                             delete_after: int = None) -> List[Callable]:
        '''
        Return list of callables to sync Discord messages with new content.

        *delete_after* is only recorded on the contexts (and used to decide whether an
        existing message needs re-editing); it is never sent to Discord. The caller
        schedules the delete itself, see MessageDispatcher._schedule_bundle_deletes.
        '''
        dispatch_functions = []

        if clear_existing and self.message_contexts:
            for context in self.message_contexts:
                if context.message_id is not None:
                    dispatch_functions.append(partial(context.delete_message, get_channel))
            self.message_contexts = []

        if not self.message_contexts:
            for content in message_content:
                mc = MessageContext(self.guild_id, self.channel_id, message_content=content, delete_after=delete_after)
                send_func = partial(send_function, content=content)
                self.message_contexts.append(mc)
                dispatch_functions.append(send_func)
            return dispatch_functions

        existing_count = len(self.message_contexts)
        new_count = len(message_content)

        if existing_count > new_count:
            expected_delete_count = existing_count - new_count
            existing_mapping = self._match_existing_message_content(message_content, delete_after)
            delete_count = 0
            new_contexts = []
            for index, item in reversed(list(enumerate(self.message_contexts))):
                if existing_mapping.get(index, None) is not None:
                    new_contexts.insert(0, item)
                    continue
                if delete_count < expected_delete_count:
                    dispatch_functions.append(partial(item.delete_message, get_channel))
                    delete_count += 1
                    continue
                edit_func = partial(item.edit_message, get_channel, content=message_content[index])
                item.delete_after = delete_after
                item.message_content = message_content[index]
                dispatch_functions.append(edit_func)
                new_contexts.insert(0, item)
            self.message_contexts = new_contexts
            return dispatch_functions

        existing_mapping = self._match_existing_message_content(message_content, delete_after)
        new_contexts = []
        for index, item in enumerate(self.message_contexts):
            if existing_mapping.get(index, None) == index:
                new_contexts.append(item)
                continue
            edit_func = partial(item.edit_message, get_channel, content=message_content[index])
            item.delete_after = delete_after
            item.message_content = message_content[index]
            dispatch_functions.append(edit_func)
            new_contexts.append(item)
        self.message_contexts = new_contexts

        if new_count > existing_count:
            for i in range(existing_count, new_count):
                content = message_content[i]
                mc = MessageContext(self.guild_id, self.channel_id, message_content=content, delete_after=delete_after)
                send_func = partial(send_function, content=content)
                self.message_contexts.append(mc)
                dispatch_functions.append(send_func)

        return dispatch_functions

    def clear_all_messages(self, get_channel: Callable) -> List[Callable]:
        '''Return callables to delete all managed messages and clear contexts.'''
        delete_functions = []
        for context in self.message_contexts:
            if context.message_id is not None:
                delete_functions.append(partial(context.delete_message, get_channel))
        self.message_contexts = []
        return delete_functions

    def update_text_channel(self, new_guild_id: int, new_channel_id: int, get_channel: Callable) -> List[Callable]:
        '''Move this bundle to a different channel; returns delete funcs for old messages.'''
        dispatch_functions = list(self.clear_all_messages(get_channel))
        self.guild_id = new_guild_id
        self.channel_id = new_channel_id
        return dispatch_functions

    def to_dict(self) -> dict:
        '''Serialize this bundle to a JSON-safe dict for persistence.'''
        return {
            'guild_id': self.guild_id,
            'channel_id': self.channel_id,
            'sticky_messages': self.sticky_messages,
            'message_contexts': [asdict(ctx) for ctx in self.message_contexts],
        }

    @classmethod
    def from_dict(cls, data: dict) -> 'MessageMutableBundle':
        '''Restore a bundle from the dict produced by :meth:`to_dict`.'''
        bundle = cls(data['guild_id'], data['channel_id'], data.get('sticky_messages', True))
        bundle.message_contexts = [MessageContext(**ctx) for ctx in data.get('message_contexts', [])]
        return bundle


def _mark_fault(exc: Exception) -> None:
    '''
    Mark the item's span ERROR for a failure that is stored as its result rather than raised.

    The handler catches the exception so the caller gets an answer, which would leave the span OK and
    the consumer error rate blind to it. A Discord 404 is the exception: the channel or message is gone,
    which the caller reads and handles, so it is not a fault of this pod.
    '''
    if not is_not_found_error(exc):
        trace.get_current_span().set_status(StatusCode.ERROR)


def _log_fetch_failure(logger: logging.Logger, what: str, exc: Exception) -> None:
    '''
    Log a read that failed after its retries. A Discord 404 is not an error of ours: the channel or message
    is gone, the caller reads it from the stored result, and ``_mark_fault`` keeps it off the span, so the log
    says so too, without a traceback. Anything else is a fault and keeps its traceback.
    '''
    if is_not_found_error(exc):
        logger.info('MessageDispatcher :: %s: %s', what, exc)
        return
    logger.error('MessageDispatcher :: %s: %s', what, exc, exc_info=True)


class MessageDispatcher:
    '''
    App-wide Discord message dispatcher.

    Owns a configurable number of worker tasks that dequeue items from work_queue
    and execute them.  Bundle state is persisted to bundle_store.

    work_queue, bundle_store and delete_schedule are required; production passes the
    Redis ones, tests pass AsyncioWorkQueue / AsyncioBundleStore / AsyncioDeleteSchedule.
    '''

    def __init__(self, bot: Bot, settings: dict,
                 bundle_store: BundleStore,
                 work_queue: WorkQueue,
                 delete_schedule: DeleteSchedule,
                 delete_messages: DeleteMessagesConfig | None = None,
                 delete_messages_lock: ScanLock | None = None):
        if not settings.get('general', {}).get('include', {}).get('message_dispatcher', True):
            raise CogMissingRequiredArg('MessageDispatcher not enabled')

        self.bot = bot
        self.settings = settings
        # 'main', as the other pods' operational logs are: it is one of the two loggers (with 'discord_bot') that
        # export INFO, so a module-named logger here would drop "stop called, draining..." and the rest.
        self.logger = logging.getLogger('main')
        self._bundle_store = bundle_store
        self._work_queue = work_queue
        self._delete_schedule = delete_schedule
        self._guild_roles = GuildRolesCalls(bot)

        # The guild each mutable bundle was last updated for, so a removal can join that guild's queue before the
        # bundle is in the store (an update may still be waiting in the queue). This pod's own notes, read first so
        # a removal right behind an update sees it; the work queue holds them for the other pods.
        self._bundle_guilds: dict[str, int] = {}
        self._next_recover = 0.0

        self._shutdown: asyncio.Event = asyncio.Event()
        self._worker_tasks: list[asyncio.Task] = []
        self._delete_sweeper_task: asyncio.Task | None = None
        # The delete_messages loop: only built when its config section is present.
        self._delete_messages_loop: DeleteMessagesLoop | None = None
        self._delete_messages_task: asyncio.Task | None = None
        if delete_messages is not None:
            if delete_messages_lock is None:
                raise CogMissingRequiredArg('delete_messages needs a scan lock')
            self._delete_messages_loop = DeleteMessagesLoop(
                self.logger, delete_messages, self._fetch_history_queued, delete_schedule,
                delete_messages_lock)
        # The fire-and-forget entry points (send/delete/mutable) are sync methods
        # that schedule their enqueue as a detached task, so HTTP callers get a
        # 202 without awaiting Redis. Hold a strong reference until each finishes:
        # the event loop only weakly references a running task, so an untracked
        # one can be garbage-collected mid-flight, and stop() would have nothing
        # to wait on — dropping work the caller already believes succeeded.
        self._enqueue_tasks: set[asyncio.Task] = set()
        self._enqueue_semaphore = asyncio.Semaphore(_ENQUEUE_CONCURRENCY)
        # Set in start(); shared by every worker in the pool.
        self._worker_health = None

        # key -> monotonic expiry time (loop.time()); see _TOMBSTONE_KEY_PREFIX. This pod's own tombstones, read
        # first; the work queue holds them for the other pods.
        self._tombstones: dict[str, float] = {}

        # Heartbeat so the dispatcher process shows up in the App ControlPanel
        # aggregate ratio. Emitted by the discord-dispatcher pod; the bot pod
        # (cli.bot) builds no MessageDispatcher, so it never emits this series.
        # Driven by LoopHealth (a worker completing dequeue cycles), not by task
        # liveness — the same bit this process's health server probes.
        publish_worker_health()

    # ------------------------------------------------------------------
    # Service lifecycle
    # ------------------------------------------------------------------

    async def start(self):
        '''Start worker tasks.'''
        # One shared LoopHealth for the pool: any worker making progress means
        # the pool is alive, matching the any()-of-tasks heartbeat it replaces.
        self._worker_health = LOOP_HEALTH.register(LOOP_MESSAGE_DISPATCHER)
        # Before any worker dequeues: work an older pod queued, or a guild a dead worker left, is found at once.
        await self._recover_work_if_due()
        for _ in range(self._num_workers):
            self._worker_tasks.append(asyncio.create_task(self._worker_loop()))
        self._delete_sweeper_task = asyncio.create_task(self._delete_sweeper_loop())
        if self._delete_messages_loop:
            self._delete_messages_task = asyncio.create_task(self._delete_messages_loop.run())

    def _spawn_enqueue(self, coro) -> None:
        '''Schedule a fire-and-forget enqueue, tracked so stop() can flush it.'''
        # An empty context, and a link in place of it: the caller is a request that has answered 202 and ended, and
        # this task runs after it (and after however long the semaphore holds it), so it is a span of its own.
        task = asyncio.create_task(self._bounded_enqueue(coro, capture_span_context()), context=Context())
        self._enqueue_tasks.add(task)
        task.add_done_callback(self._enqueue_tasks.discard)

    async def _bounded_enqueue(self, coro, requested_by: dict | None = None) -> None:
        '''
        Run one enqueue under the concurrency bound, logging instead of dying unobserved.

        The task is detached, so an exception here would only ever surface as asyncio's
        "Task exception was never retrieved" with no hint of which work was dropped.

        The write is a PRODUCER span linked to the request that asked for it: the request has already been
        answered 202, so a write that fails would otherwise leave nothing but a log line, and its span
        ERROR is the only place a dropped item shows in the traces. The wait for the bound is inside it.
        '''
        try:
            async with async_otel_span_wrapper('message_dispatcher.enqueue', kind=SpanKind.PRODUCER,
                                               attributes={AttributeNaming.QUEUE.value: DISPATCH_QUEUE},
                                               links=span_links_from_context(requested_by)):
                async with self._enqueue_semaphore:
                    await coro
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.error('MessageDispatcher :: enqueue failed, work item dropped: %s', exc, exc_info=True)
        finally:
            # No-op once awaited; closes it cleanly if cancelled while waiting on the semaphore.
            coro.close()

    async def _flush_enqueue_tasks(self) -> None:
        '''Wait for accepted fire-and-forget enqueues to reach the work queue.'''
        pending = [task for task in self._enqueue_tasks if not task.done()]
        if not pending:
            return
        self.logger.info('MessageDispatcher :: flushing %d pending enqueue(s)', len(pending))
        try:
            await asyncio.wait_for(
                asyncio.gather(*pending, return_exceptions=True),
                timeout=_ENQUEUE_DRAIN_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError:
            self.logger.warning('MessageDispatcher :: enqueue flush timeout, %d enqueue(s) lost',
                                sum(1 for task in pending if not task.done()))

    def start_draining(self) -> None:
        '''
        Stop taking new work, without waiting for what is in hand: the workers finish the item they are on
        and dequeue no more, and the delete sweeper and the delete-messages scan claim nothing further.
        What is still on the work queue stays there, durable, for this pool's next incarnation. ``stop``
        does the waiting.
        '''
        self._shutdown.set()

    async def stop(self):
        '''Gracefully drain in-flight work and shut down.'''
        self.logger.info('MessageDispatcher :: stop called, draining...')
        # Flush accepted-but-unqueued work FIRST. These sit behind a 202 the
        # caller has already seen, and Redis is still open at this point, so
        # landing them keeps the work recoverable by this pool or the next pod.
        await self._flush_enqueue_tasks()
        self._shutdown.set()
        if self._worker_tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self._worker_tasks, return_exceptions=True),
                    timeout=_DRAIN_TIMEOUT_SECONDS,
                )
            except asyncio.TimeoutError:
                self.logger.warning('MessageDispatcher :: drain timeout, cancelling workers')
                for task in self._worker_tasks:
                    task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.gather(*self._worker_tasks, return_exceptions=True)
            self._worker_tasks.clear()
        if self._delete_messages_task:
            # Nothing to drain: what a scan scheduled is durable, and a half-finished scan
            # is redone on the next interval.
            self._delete_messages_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._delete_messages_task
            self._delete_messages_task = None
        if self._delete_sweeper_task:
            # Nothing to drain: a claimed delete is leased, so one cut off here is
            # picked up by the next pod when the lease runs out.
            self._delete_sweeper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._delete_sweeper_task
            self._delete_sweeper_task = None
        self.logger.info('MessageDispatcher :: shutdown complete')

    @cached_property
    def _num_workers(self) -> int:
        '''
        Number of worker coroutines to run (default 2).

        A guild's queue is served by one worker at a time whatever this is, so it only sets how many guilds are
        served at once.
        '''
        return int(self.settings.get('general', {}).get('dispatch_worker_count', 2))

    # ------------------------------------------------------------------
    # Public API — fire-and-forget (routes to work_queue)
    # ------------------------------------------------------------------

    def update_mutable(self, key: str, guild_id: int, content: List[str],
                       channel_id: int | None, sticky: bool = True, delete_after: int | None = None):
        '''Enqueue a mutable bundle update at HIGH priority.'''
        if not content:
            self.logger.debug('update_mutable: empty content for key=%s, routing to remove_mutable', key)
            return self.remove_mutable(key)
        request_uuid = uuid.uuid4()
        trace.get_current_span().set_attribute(DispatchNaming.REQUEST_ID.value, str(request_uuid))
        self.logger.debug('update_mutable: key=%s dispatch.request_id=%s delete_after=%s', key, request_uuid, delete_after)
        self._remember_bundle_guild(key, guild_id)
        self._spawn_enqueue(self._enqueue_update(
            key, guild_id,
            {'key': key, 'guild_id': guild_id, 'content': content,
             'channel_id': channel_id, 'sticky': sticky, 'delete_after': delete_after},
        ))
        return request_uuid

    async def _enqueue_update(self, key: str, guild_id: int, payload: dict) -> None:
        '''
        Queue a mutable bundle update, after noting its guild where every pod can read it.

        The note comes first, so a removal served by another pod finds it once the update is queued. A note
        that cannot be written is logged and the update is queued anyway: the removal then falls back to the
        stored bundle, as it did before the note was shared.
        '''
        try:
            await self._work_queue.note_bundle_guild(key, guild_id)
        except Exception as exc:
            self.logger.warning('MessageDispatcher :: could not note the guild of bundle %s: %s', key, exc)
        await self._work_queue.enqueue_unique(f'{_MEMBER_MUTABLE}{key}', payload, DispatchPriority.HIGH)

    def remove_mutable(self, key: str):
        '''Enqueue a mutable bundle removal at HIGH priority.'''
        self.logger.debug('remove_mutable: key=%s', key)
        self._spawn_enqueue(self._enqueue_remove(key))

    def _remember_bundle_guild(self, key: str, guild_id: int) -> None:
        '''Note the guild a bundle belongs to, dropping the oldest notes once there are too many.'''
        self._bundle_guilds.pop(key, None)
        self._bundle_guilds[key] = guild_id
        if len(self._bundle_guilds) > _TOMBSTONE_PRUNE_THRESHOLD:
            for old in list(self._bundle_guilds)[:len(self._bundle_guilds) // 2]:
                del self._bundle_guilds[old]

    async def _enqueue_remove(self, key: str) -> None:
        '''
        Queue a bundle's removal in its guild's queue, so it runs in turn with that guild's other requests.

        A removal names only its key. The guild is the one the bundle was last updated for, or else the stored
        bundle's. A bundle that is neither has no messages to delete, and the removal tombstones the key.
        '''
        guild_id = self._bundle_guilds.pop(key, None)
        if guild_id is None:
            try:
                guild_id = await self._work_queue.take_bundle_guild(key)
            except Exception as exc:
                self.logger.warning('MessageDispatcher :: could not read the noted guild of bundle %s: %s', key, exc)
        if guild_id is None:
            try:
                stored = await self._bundle_store.load(key)
            except Exception as exc:
                # A removal in the wrong queue still runs; one never queued would leave the message up.
                self.logger.warning('MessageDispatcher :: could not look up the guild of bundle %s: %s', key, exc)
                stored = None
            guild_id = stored['guild_id'] if stored else None
        payload = {'key': key} if guild_id is None else {'key': key, 'guild_id': guild_id}
        await self._work_queue.enqueue_unique(f'{_MEMBER_REMOVE}{key}', payload, DispatchPriority.HIGH)

    def send_message(self, guild_id: int, channel_id: int, content: str,
                     delete_after: int | None = None, allow_404: bool = False,
                     span_context: dict | None = None):
        '''Enqueue a text message send at NORMAL priority.'''
        self.logger.debug('send_message: guild=%s channel=%s delete_after=%s', guild_id, channel_id, delete_after)
        self._spawn_enqueue(self._work_queue.enqueue(
            f'{_MEMBER_SEND}{uuid.uuid4()}',
            {'guild_id': guild_id, 'channel_id': channel_id, 'content': content,
             'delete_after': delete_after, 'allow_404': allow_404, 'span_context': span_context},
            DispatchPriority.NORMAL,
        ))

    def delete_message(self, guild_id: int, channel_id: int, message_id: int,
                       span_context: dict | None = None):
        '''
        Enqueue a message deletion at NORMAL priority.

        The member is keyed on the message, so asking again while a delete is still queued
        (a backlog sweep re-submitting every loop) collapses to the one entry.
        '''
        self._spawn_enqueue(self._work_queue.enqueue_unique(
            f'{_MEMBER_DELETE}{channel_id}:{message_id}',
            {'guild_id': guild_id, 'channel_id': channel_id,
             'message_id': message_id, 'span_context': span_context},
            DispatchPriority.NORMAL,
        ))

    async def enqueue_fetch_history(self, request_id: str, guild_id: int, channel_id: int,
                                    limit: int, after: str | None, after_message_id: int | None,
                                    oldest_first: bool, span_context: dict | None = None) -> None:
        '''Enqueue a channel history fetch; result stored via work_queue under request_id.'''
        await self._work_queue.enqueue(
            f'{_MEMBER_FETCH_HISTORY}{request_id}',
            {'guild_id': guild_id, 'channel_id': channel_id, 'limit': limit,
             'after': after, 'after_message_id': after_message_id, 'oldest_first': oldest_first,
             'span_context': span_context},
            DispatchPriority.LOW,
        )

    async def enqueue_fetch_emojis(self, request_id: str, guild_id: int, max_retries: int,
                                   span_context: dict | None = None) -> None:
        '''Enqueue a guild emoji fetch; result stored via work_queue under request_id.'''
        await self._work_queue.enqueue(
            f'{_MEMBER_FETCH_EMOJIS}{request_id}',
            {'guild_id': guild_id, 'max_retries': max_retries, 'span_context': span_context},
            DispatchPriority.LOW,
        )

    async def enqueue_guild_roles_call(self, request_id: str, kind: str, params: dict,
                                       span_context: dict | None = None) -> None:
        '''Enqueue one guild-roles call (workers/guild_roles.py); result stored under request_id.'''
        await self._work_queue.enqueue(
            f'{_MEMBER_GUILD_ROLES}{request_id}',
            {'kind': kind, 'params': params, 'span_context': span_context},
            DispatchPriority.LOW,
        )

    def update_mutable_channel(self, key: str, guild_id: int, new_channel_id: int):
        '''Enqueue a mutable bundle channel move at HIGH priority.'''
        self._spawn_enqueue(self._work_queue.enqueue_unique(
            f'{_MEMBER_UPDATE_CHANNEL}{key}',
            {'key': key, 'guild_id': guild_id, 'new_channel_id': new_channel_id},
            DispatchPriority.HIGH,
        ))

    # ------------------------------------------------------------------
    # Worker loop
    # ------------------------------------------------------------------

    async def _worker_loop(self):
        '''Dequeue items from work_queue and dispatch them until shutdown.

        A transient error (e.g. a Redis/Valkey master restart raising
        ConnectionError/TimeoutError out of dequeue) is caught, logged, and
        backed off so the loop keeps running instead of the task dying silently
        and leaving a health-green zombie worker. asyncio.CancelledError is a
        BaseException (not Exception), so it bypasses the handler below and
        propagates — graceful drain/shutdown still works.
        '''
        while not self._shutdown.is_set():
            try:
                await self._recover_work_if_due()
                result = await self._work_queue.dequeue(timeout=1.0)
                if result is None:
                    # An idle dequeue is a successful iteration: the queue
                    # answered. Recorded here so a quiet dispatcher doesn't
                    # drift into 'stalled' and fail its own liveness probe.
                    if self._worker_health:
                        self._worker_health.record_success()
                    continue
                member, payload = result
                # The guild's queue is held while its item runs, retries included, and handed back however it ends.
                async with self._work_queue.serving(payload):
                    try:
                        await self._dispatch_item(member, payload)
                    except asyncio.CancelledError:
                        # Only the pod's shutdown cancels a worker, once its drain budget is spent. The dequeue took
                        # the item off the queue, so put it back for this pool's next start or another pod. If its
                        # Discord call had already landed, the retry repeats it: a rare duplicate beats a lost item.
                        await asyncio.shield(self._requeue_cancelled(member, payload))
                        raise
                # Recorded after the dispatch, not after the dequeue: a worker
                # that reads the queue fine but fails every item is not healthy.
                if self._worker_health:
                    self._worker_health.record_success()
            except Exception as exc:
                if self._worker_health:
                    self._worker_health.record_error()
                self.logger.error(
                    'MessageDispatcher :: worker loop error, backing off %ss and continuing: %s',
                    _WORKER_ERROR_BACKOFF_SECONDS, exc, exc_info=True,
                )
                # Backoff, but wake immediately if shutdown is requested mid-sleep.
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        self._shutdown.wait(), timeout=_WORKER_ERROR_BACKOFF_SECONDS,
                    )

    async def _recover_work_if_due(self) -> None:
        '''Put back stranded work, at most once per interval across the workers.'''
        now = asyncio.get_running_loop().time()
        if now < self._next_recover:
            return
        self._next_recover = now + _RECOVER_INTERVAL_SECONDS
        await self._recover_work()

    async def _recover_work(self) -> None:
        '''Put back a guild a dead worker left unserved, and work an older pod left in the shared queue.'''
        if recovered := await self._work_queue.recover():
            self.logger.warning('MessageDispatcher :: put back %d stranded queue entries', recovered)

    async def _requeue_cancelled(self, member: str, payload: dict) -> None:
        '''Put an item whose worker was cancelled mid-dispatch back on the work queue.'''
        for prefix, priority, unique in _REQUEUE_AS:
            if member.startswith(prefix):
                break
        else:
            self.logger.error('MessageDispatcher :: cancelled on unknown queue member %s, dropped', member)
            return
        self.logger.warning('MessageDispatcher :: %s cancelled at shutdown, putting it back', member)
        try:
            if unique:
                # overwrite=False: a newer payload for the same member may have been queued since the dequeue.
                await self._work_queue.enqueue_unique(member, payload, priority, overwrite=False)
            else:
                await self._work_queue.enqueue(member, payload, priority)
        except Exception as exc:
            self.logger.error('MessageDispatcher :: could not put %s back, work item dropped: %s',
                              member, exc, exc_info=True)

    async def _dispatch_item(self, member: str, payload: dict):
        '''Route a work queue item to the appropriate handler based on its member prefix.'''
        if member.startswith(_MEMBER_MUTABLE):
            await self._process_mutable(member[len(_MEMBER_MUTABLE):], payload)
        elif member.startswith(_MEMBER_REMOVE):
            await self._remove_mutable(member[len(_MEMBER_REMOVE):])
        elif member.startswith(_MEMBER_SEND):
            await self._process_send(payload)
        elif member.startswith(_MEMBER_DELETE):
            await self._process_delete(payload)
        elif member.startswith(_MEMBER_UPDATE_CHANNEL):
            await self._process_update_channel(member[len(_MEMBER_UPDATE_CHANNEL):], payload)
        elif member.startswith(_MEMBER_FETCH_HISTORY):
            await self._process_fetch_history(member[len(_MEMBER_FETCH_HISTORY):], payload)
        elif member.startswith(_MEMBER_FETCH_EMOJIS):
            await self._process_fetch_emojis(member[len(_MEMBER_FETCH_EMOJIS):], payload)
        elif member.startswith(_MEMBER_GUILD_ROLES):
            await self._process_guild_roles(member[len(_MEMBER_GUILD_ROLES):], payload)
        elif member.startswith(_MEMBER_SCHEDULED_DELETE):
            await self._perform_scheduled_delete(PendingDelete(**payload))
        else:
            self.logger.warning('MessageDispatcher :: unknown queue member: %s', member)

    # ------------------------------------------------------------------
    # Item handlers
    # ------------------------------------------------------------------

    async def _process_mutable(self, key: str, payload: dict):
        '''Load bundle from store, acquire lock, execute mutable update, save.'''
        acquired = await self._work_queue.acquire_lock(key)
        if not acquired:
            # overwrite=False: this payload may be stale by now (a newer update can
            # land while the lock is held). Re-queue the member without clobbering a
            # fresher payload, so the newest bundle render still wins.
            await self._work_queue.enqueue_unique(f'{_MEMBER_MUTABLE}{key}', payload,
                                                  DispatchPriority.HIGH, overwrite=False)
            return
        try:
            # Ordered vs _remove_mutable under the same per-key lock: if a remove
            # tombstoned this key, a trailing (stale) mutable must NOT re-create the
            # just-removed bundle and re-send an orphaned status message. Drop it.
            if await self._is_tombstoned(key):
                self.logger.info(
                    'MessageDispatcher :: dropping mutable for tombstoned (already-removed) '
                    'key=%s — prevented orphan re-create', key,
                )
                return
            async with consumer_span('message_dispatcher.process_mutable', DISPATCH_QUEUE,
                                               attributes={'key': key, 'discord.guild': payload.get('guild_id', 0)}):
                bundle_dict = await self._bundle_store.load(key)
                if bundle_dict is not None:
                    self.logger.debug('MessageDispatcher :: updating existing bundle for key=%s', key)
                    bundle = MessageMutableBundle.from_dict(bundle_dict)
                else:
                    channel_id = payload.get('channel_id')
                    if channel_id is None:
                        self.logger.info('MessageDispatcher :: cannot create bundle "%s" without channel_id', key)
                        return
                    # Smoking gun for a re-create: a NEW bundle where a remove should
                    # have already torn one down.
                    self.logger.debug('MessageDispatcher :: creating NEW bundle for key=%s', key)
                    bundle = MessageMutableBundle(
                        guild_id=payload['guild_id'],
                        channel_id=channel_id,
                        sticky_messages=payload.get('sticky', True),
                    )

                new_channel_id = payload.get('channel_id')
                if new_channel_id and bundle.channel_id != new_channel_id:
                    delete_funcs = bundle.update_text_channel(
                        payload['guild_id'], new_channel_id, self.bot.get_partial_messageable
                    )
                    await self._execute_funcs(delete_funcs)

                check_func, send_func = self._make_channel_funcs(bundle.channel_id)
                content = payload['content']
                delete_after = payload.get('delete_after')

                should_clear = False
                if bundle.sticky_messages or len(content) <= len(bundle.message_contexts):
                    should_clear = await async_retry_discord_message_command(
                        partial(bundle.should_clear_messages, check_func)
                    )

                funcs = bundle.get_message_dispatch(
                    content, send_func, self.bot.get_partial_messageable,
                    clear_existing=should_clear, delete_after=delete_after,
                )

                results = []
                for func in funcs:
                    if hasattr(func, 'keywords') and 'content' in func.keywords:
                        content_val = func.keywords['content']
                        if len(content_val) > 2000:
                            self.logger.info('MessageDispatcher :: truncating message over 2000 chars for bundle "%s"', key)
                            new_kwargs = func.keywords.copy()
                            new_kwargs['content'] = content_val[:1900]
                            func = partial(func.func, *func.args, **new_kwargs)
                    result = await async_retry_discord_message_command(func)
                    if result and hasattr(result, 'id'):
                        results.append(result)

                contexts_needing_refs = [ctx for ctx in bundle.message_contexts if ctx.message_id is None]
                for i, message in enumerate(results):
                    if i < len(contexts_needing_refs):
                        contexts_needing_refs[i].set_message(message)

                if delete_after is not None:
                    await self._schedule_bundle_deletes(bundle, delete_after)
                    await self._delete_bundle_from_store(key)
                else:
                    await self._save_bundle_to_store(key, bundle)
        finally:
            await self._work_queue.release_lock(key)

    async def _remove_mutable(self, key: str):
        '''Delete all messages for a bundle and remove it from the store.

        Acquires the same per-key execution lock as :meth:`_process_mutable` so
        a remove cannot run concurrently with an in-flight create/update for the
        same bundle. Without the lock a remove issued during the Discord round-trip
        of a create (e.g. the search→enqueue status-message handoff) loads the
        bundle before the create has persisted it, deletes nothing, and the
        message the create then sends is orphaned on screen — surfacing as a
        duplicate status message. On contention we re-enqueue so the remove runs
        after the create finishes and has saved the message_id.
        '''
        acquired = await self._work_queue.acquire_lock(key)
        if not acquired:
            # overwrite=False for parity with the mutable retry path; the remove
            # payload is constant so this only avoids a redundant payload write.
            await self._work_queue.enqueue_unique(f'{_MEMBER_REMOVE}{key}', {'key': key},
                                                  DispatchPriority.HIGH, overwrite=False)
            return
        try:
            async with consumer_span('message_dispatcher.remove_mutable', DISPATCH_QUEUE, attributes={'key': key}):
                bundle_dict = await self._bundle_store.load(key)
                found_bundle = bool(bundle_dict)
                had_message_id = False
                deleted_count = 0
                if bundle_dict:
                    bundle = MessageMutableBundle.from_dict(bundle_dict)
                    # Read counts before clear_all_messages empties message_contexts.
                    had_message_id = any(ctx.message_id is not None for ctx in bundle.message_contexts)
                    delete_funcs = bundle.clear_all_messages(self.bot.get_partial_messageable)
                    deleted_count = len(delete_funcs)
                    await self._execute_funcs(delete_funcs)
                await self._delete_bundle_from_store(key)
                # Tombstone UNCONDITIONALLY (even when the store held nothing): the
                # orphan case is remove-finds-nothing then a trailing mutable creates,
                # so the tombstone must be set regardless of whether a bundle existed.
                await self._tombstone(key)
                self.logger.debug(
                    'MessageDispatcher :: remove_mutable outcome key=%s found_bundle=%s '
                    'had_message_id=%s deleted=%d tombstoned=%s',
                    key, found_bundle, had_message_id, deleted_count, await self._is_tombstoned(key),
                )
        finally:
            await self._work_queue.release_lock(key)

    async def _process_send(self, payload: dict):
        '''Execute a send_message from queue payload.'''
        channel = self.bot.get_partial_messageable(payload['channel_id'])
        async with consumer_span('message_dispatcher.send', DISPATCH_QUEUE,
                                           attributes={'discord.channel': payload['channel_id'],
                                                       'discord.guild': payload['guild_id']},
                                           span_contexts=[payload.get('span_context')]):
            message = await async_retry_discord_message_command(
                partial(channel.send, content=payload['content']),
                allow_404=payload.get('allow_404', False),
            )
            delete_after = payload.get('delete_after')
            if delete_after is not None and hasattr(message, 'id'):
                await self._schedule_delete(payload['guild_id'], payload['channel_id'], message.id, delete_after)

    async def _process_delete(self, payload: dict):
        '''Execute a delete_message from queue payload.'''
        async with consumer_span('message_dispatcher.delete', DISPATCH_QUEUE,
                                           attributes={'discord.channel': payload['channel_id'],
                                                       'discord.guild': payload['guild_id']},
                                           span_contexts=[payload.get('span_context')]):
            try:
                await async_retry_discord_message_command(partial(self._delete_message, payload))
            except NotFound:
                pass
            # Deleted (or already gone): a still-pending delete_after has nothing left to do.
            await self._cancel_scheduled_delete(payload['guild_id'], payload['channel_id'], payload['message_id'])

    async def _delete_message(self, payload: dict) -> None:
        '''One attempt at deleting the message a delete item names.'''
        channel = await self.bot.fetch_channel(payload['channel_id'])
        await channel.get_partial_message(payload['message_id']).delete()

    async def _process_update_channel(self, key: str, payload: dict):
        '''Move a bundle to a new channel and save updated state to the store.'''
        async with consumer_span('message_dispatcher.update_mutable_channel', DISPATCH_QUEUE,
                                           attributes={'key': key, 'discord.guild': payload['guild_id'],
                                                       'discord.channel': payload['new_channel_id']}):
            bundle_dict = await self._bundle_store.load(key)
            if not bundle_dict:
                return
            bundle = MessageMutableBundle.from_dict(bundle_dict)
            delete_funcs = bundle.update_text_channel(
                payload['guild_id'], payload['new_channel_id'], self.bot.get_partial_messageable
            )
            await self._execute_funcs(delete_funcs)
            await self._save_bundle_to_store(key, bundle)

    async def _process_fetch_history(self, request_id: str, payload: dict):
        '''Execute channel history fetch and store the result under request_id.'''
        async with consumer_span('message_dispatcher.fetch_history', DISPATCH_QUEUE,
                                           attributes={'discord.guild': payload['guild_id'],
                                                       'discord.channel': payload['channel_id']},
                                           span_contexts=[payload.get('span_context')]):
            try:
                # A read, so a repeat is safe: a 5xx is retried here, and only the last failure is a fault.
                result = await async_retry_discord_message_command(partial(self._dispatch_history_and_collect, payload))
            except Exception as exc:
                _mark_fault(exc)
                # Intentional broad catch: result must always be written so callers do not hang.
                _log_fetch_failure(
                    self.logger, f"fetch history failed for channel {payload['channel_id']} in server {payload['guild_id']}", exc)
                # 'error' stays a plain string for wire compatibility; error_detail
                # is what lets the caller tell a recoverable 404 from a real failure.
                result = DispatchErrorResultBody(
                    error=str(exc), error_detail=encode_error(exc)).model_dump()
            await self._work_queue.store_result(request_id, result)

    async def _process_fetch_emojis(self, request_id: str, payload: dict):
        '''Execute guild emoji fetch and store the result under request_id.'''
        async with consumer_span('message_dispatcher.fetch_emojis', DISPATCH_QUEUE,
                                           attributes={'discord.guild': payload['guild_id']},
                                           span_contexts=[payload.get('span_context')]):
            try:
                result = await async_retry_discord_message_command(
                    partial(self._dispatch_emojis_and_collect, payload),
                    max_retries=payload.get('max_retries', 3))
            except Exception as exc:
                _mark_fault(exc)
                # Intentional broad catch: same reasoning as _process_fetch_history.
                _log_fetch_failure(self.logger, f"fetch emojis failed for server {payload['guild_id']}", exc)
                result = DispatchErrorResultBody(
                    error=str(exc), error_detail=encode_error(exc)).model_dump()
            await self._work_queue.store_result(request_id, result)

    async def _process_guild_roles(self, request_id: str, payload: dict):
        '''Run one guild-roles call and store its result; a failure is stored as the result.'''
        kind = payload['kind']
        params = payload['params']
        async with consumer_span('message_dispatcher.guild_roles', DISPATCH_QUEUE,
                                           attributes={'discord.guild': params['guild_id'],
                                                       'dispatch.call': kind},
                                           span_contexts=[payload.get('span_context')]):
            try:
                result = await async_retry_discord_message_command(partial(self._guild_roles.run, kind, params))
            except Exception as exc:
                _mark_fault(exc)
                # Intentional broad catch: same reasoning as _process_fetch_history.
                self.logger.error('MessageDispatcher :: %s failed for server %s: %s',
                                  kind, params['guild_id'], exc, exc_info=True)
                result = DispatchErrorResultBody(
                    error=str(exc), error_detail=encode_error(exc)).model_dump()
            await self._work_queue.store_result(request_id, result)

    # ------------------------------------------------------------------
    # Fetch helpers
    # ------------------------------------------------------------------

    async def _fetch_history_queued(self, payload: dict) -> dict:
        '''
        A history fetch for the delete-messages scan, run through the guild's queue like any other fetch.

        The scan queues it, then waits for the result a worker stores, so this makes no Discord call of its own.
        '''
        request_id = str(uuid.uuid4())
        await self._work_queue.enqueue(
            f'{_MEMBER_FETCH_HISTORY}{request_id}', payload, DispatchPriority.LOW)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _HISTORY_WAIT_SECONDS
        while (result := await self._work_queue.get_result(request_id)) is None:
            if loop.time() >= deadline:
                raise TimeoutError(f'history fetch for channel {payload["channel_id"]} was not served in '
                                   f'{_HISTORY_WAIT_SECONDS:.0f}s')
            await asyncio.sleep(_HISTORY_POLL_SECONDS)
        if 'error' in result:
            raise RuntimeError(result['error'])
        return result

    async def _dispatch_history_and_collect(self, payload: dict) -> dict:
        '''Execute a channel history fetch and return a JSON-safe result dict.'''
        after_dt = datetime.fromisoformat(payload['after']) if payload.get('after') else None
        before_dt = datetime.fromisoformat(payload['before']) if payload.get('before') else None
        channel = await self.bot.fetch_channel(int(payload['channel_id']))
        after_obj = after_dt
        if payload.get('after_message_id') is not None:
            after_obj = await channel.fetch_message(int(payload['after_message_id']))
        messages = [m async for m in channel.history(
            limit=int(payload['limit']),
            before=before_dt,
            after=after_obj,
            oldest_first=bool(payload.get('oldest_first', True)),
        )]
        fetched = [
            FetchedMessage(id=m.id, content=m.content, created_at=m.created_at, author_bot=m.author.bot)
            for m in messages
        ]
        return ChannelHistoryResultBody(
            guild_id=int(payload['guild_id']),
            channel_id=int(payload['channel_id']),
            after_message_id=payload.get('after_message_id'),
            messages=fetched,
        ).model_dump()

    async def _dispatch_emojis_and_collect(self, payload: dict) -> dict:
        '''Execute a guild emoji fetch and return a JSON-safe result dict.'''
        guild = await self.bot.fetch_guild(int(payload['guild_id']))
        emojis = await guild.fetch_emojis()
        return GuildEmojisResultBody(
            guild_id=int(payload['guild_id']),
            emojis=[{'id': e.id, 'name': e.name, 'animated': e.animated} for e in emojis],
        ).model_dump()

    # ------------------------------------------------------------------
    # Channel function factories
    # ------------------------------------------------------------------

    def _make_channel_funcs(self, channel_id: int):
        '''
        Build and return (check_last_message_func, send_function) as closures
        that resolve the channel at call-time via self.bot.get_partial_messageable.
        '''
        async def check_last_message_func(count: int):
            channel = self.bot.get_partial_messageable(channel_id)
            async def fetch_messages():
                return [m async for m in channel.history(limit=count)]
            return await async_retry_discord_message_command(fetch_messages)

        async def send_function(**kwargs):
            channel = self.bot.get_partial_messageable(channel_id)
            return await async_retry_discord_message_command(partial(channel.send, **kwargs))

        return check_last_message_func, send_function

    # ------------------------------------------------------------------
    # Utility
    # ------------------------------------------------------------------

    async def _execute_funcs(self, funcs: List[Callable]):
        for func in funcs:
            await async_retry_discord_message_command(func)

    async def _tombstone(self, key: str) -> None:
        '''Record *key* as recently-removed so a trailing mutable can't re-create it.

        Only request_bundle- keys are tombstoned (one-shot; never legitimately
        recreated). Other keys (e.g. play_order-) are left alone so their normal
        remove -> recreate lifecycle still works.
        '''
        if not key.startswith(_TOMBSTONE_KEY_PREFIX):
            return
        loop_time = asyncio.get_running_loop().time()
        self._tombstones[key] = loop_time + _TOMBSTONE_TTL_SECONDS
        # Opportunistically prune expired entries so the dict can't grow unbounded.
        if len(self._tombstones) > _TOMBSTONE_PRUNE_THRESHOLD:
            self._tombstones = {
                k: expiry for k, expiry in self._tombstones.items() if expiry > loop_time
            }
        # For the other pods: a trailing update may be served by any of them. A tombstone that cannot be written is
        # logged, and this pod's own still holds.
        try:
            await self._work_queue.tombstone(key)
        except Exception as exc:
            self.logger.warning('MessageDispatcher :: could not share the tombstone of bundle %s: %s', key, exc)

    async def _is_tombstoned(self, key: str) -> bool:
        '''Return True if *key* was recently removed, here or on another pod, and its tombstone has not expired.'''
        expiry = self._tombstones.get(key)
        if expiry is not None:
            if asyncio.get_running_loop().time() < expiry:
                return True
            del self._tombstones[key]
        if not key.startswith(_TOMBSTONE_KEY_PREFIX):
            return False
        try:
            return await self._work_queue.is_tombstoned(key)
        except Exception as exc:
            self.logger.warning('MessageDispatcher :: could not read the tombstone of bundle %s: %s', key, exc)
            return False

    # ------------------------------------------------------------------
    # Delayed deletes (delete_after)
    # ------------------------------------------------------------------

    async def _schedule_delete(self, guild_id: int, channel_id: int, message_id: int, delay: int) -> None:
        '''Record a delayed delete; logs and swallows any error (the message is already sent).'''
        try:
            await self._delete_schedule.schedule(guild_id, channel_id, message_id, delay)
        except Exception as exc:
            self.logger.error('MessageDispatcher :: failed to schedule delete of message %s in channel %s: %s',
                              message_id, channel_id, exc)

    async def _cancel_scheduled_delete(self, guild_id: int, channel_id: int, message_id: int) -> None:
        '''Forget a pending delete; logs and swallows any error (a stale entry just 404s later).'''
        try:
            await self._delete_schedule.cancel(guild_id, channel_id, message_id)
        except Exception as exc:
            self.logger.error('MessageDispatcher :: failed to cancel delete of message %s in channel %s: %s',
                              message_id, channel_id, exc)

    async def _schedule_bundle_deletes(self, bundle: MessageMutableBundle, delay: int) -> None:
        '''Schedule every message the bundle now holds; each was just sent or edited.'''
        for context in bundle.message_contexts:
            if context.message_id is not None:
                await self._schedule_delete(context.guild_id, context.channel_id, context.message_id, delay)

    async def _delete_sweeper_loop(self):
        '''Delete scheduled messages as they fall due, until shutdown.

        Runs in every dispatcher pod; claims are atomic in the schedule, so a delete
        is performed by one pod. Errors are logged and backed off like _worker_loop so
        a Redis blip cannot kill the task.
        '''
        while not self._shutdown.is_set():
            try:
                await self._sweep_due_deletes()
                wait = _DELETE_SWEEP_INTERVAL_SECONDS
            except Exception as exc:
                self.logger.error('MessageDispatcher :: delete sweeper error, backing off: %s', exc, exc_info=True)
                wait = _WORKER_ERROR_BACKOFF_SECONDS
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._shutdown.wait(), timeout=wait)

    async def _sweep_due_deletes(self) -> None:
        '''
        Claim every currently-due delete and queue it in its guild's queue, where a worker performs it.

        The sweeper makes no Discord call of its own, so a guild's deletes wait their turn behind its other requests.
        A delete still queued when its lease runs out is claimed again but not queued twice, and keeps the attempt
        count it was queued with, so waiting in a backlog is not counted as failing.
        '''
        claimed = await self._delete_schedule.claim_due(_DELETE_SWEEP_BATCH, _DELETE_LEASE_SECONDS)
        for entry in claimed:
            await self._work_queue.enqueue_unique(
                f'{_MEMBER_SCHEDULED_DELETE}{entry.member}', asdict(entry), DispatchPriority.LOW, overwrite=False)

    async def _perform_scheduled_delete(self, entry: PendingDelete) -> None:
        '''
        Delete one claimed message.

        Success and 404 (already gone) complete the entry. A failure that survives the
        retry helper leaves it leased, so it is retried after the lease; once it has been
        claimed _DELETE_MAX_ATTEMPTS times it is dropped and logged instead of looping.
        '''
        async with consumer_span('message_dispatcher.scheduled_delete', DELETE_SCHEDULE_QUEUE,
                                 attributes={DiscordContextNaming.CHANNEL.value: entry.channel_id}) as span:
            await self._delete_scheduled_message(entry, span)

    async def _delete_scheduled_message(self, entry: PendingDelete, span) -> None:
        '''Body of `_perform_scheduled_delete`, under its span: a delete that failed or was given up on is ERROR.'''
        if entry.attempts > _DELETE_MAX_ATTEMPTS:
            # Only reachable when claimers keep dying mid-delete, so no failure was seen.
            span.set_status(StatusCode.ERROR)
            self.logger.error('MessageDispatcher :: giving up on scheduled delete of message %s in channel %s '
                              'after %d claims', entry.message_id, entry.channel_id, entry.attempts - 1)
            await self._delete_schedule.complete(entry)
            return
        channel = self.bot.get_partial_messageable(entry.channel_id)
        try:
            await async_retry_discord_message_command(
                channel.get_partial_message(entry.message_id).delete, allow_404=True,
            )
        except (HTTPException, TimeoutError, ServerDisconnectedError) as exc:
            span.set_status(StatusCode.ERROR)
            if entry.attempts >= _DELETE_MAX_ATTEMPTS:
                self.logger.error('MessageDispatcher :: giving up on scheduled delete of message %s in channel %s '
                                  'after %d attempts: %s', entry.message_id, entry.channel_id, entry.attempts, exc)
                await self._delete_schedule.complete(entry)
            else:
                self.logger.warning('MessageDispatcher :: scheduled delete of message %s in channel %s failed '
                                    '(attempt %d/%d), will retry: %s', entry.message_id, entry.channel_id,
                                    entry.attempts, _DELETE_MAX_ATTEMPTS, exc)
            return
        await self._delete_schedule.complete(entry)

    async def _save_bundle_to_store(self, key: str, bundle: MessageMutableBundle) -> None:
        '''Persist *bundle* to the bundle store; logs and swallows any error.'''
        try:
            await self._bundle_store.save(key, bundle.to_dict())
        except Exception as exc:
            self.logger.error('MessageDispatcher :: failed to save bundle "%s": %s', key, exc)

    async def _delete_bundle_from_store(self, key: str) -> None:
        '''Remove *key* from the bundle store; logs and swallows any error.'''
        try:
            await self._bundle_store.delete(key)
        except Exception as exc:
            self.logger.error('MessageDispatcher :: failed to delete bundle "%s": %s', key, exc)
