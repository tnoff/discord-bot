import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import fakeredis.aioredis
import pytest
import redis
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from discord.errors import DiscordServerError, Forbidden, NotFound

from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import CogMissingRequiredArg
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.workers.redis_queues import RedisWorkQueue


from discord_dispatcher.workers.delete_messages import DeleteMessagesConfig, DeleteMessagesLoop, ScanLock
from discord_dispatcher.workers.delete_schedule import PendingDelete, delete_member
from discord_dispatcher.workers.message_dispatcher import (
    MessageDispatcher, MessageMutableBundle, MessageContext, DispatchPriority,
    LOOP_MESSAGE_DISPATCHER,
)

from testing.pod_state_support import worker_healthy_of
from testing.tracing_support import record_spans
from testing.fakes.asyncio_queues import AsyncioBundleStore, AsyncioWorkQueue
from testing.fakes.asyncio_delete_schedule import AsyncioDeleteSchedule
from testing.helpers import (
    fake_bot_yielder, FakeChannel, FakeGuild, FakeMessage, FakeResponse,
    generate_fake_context,
)


def make_dispatcher(channels=None, settings=None, delete_schedule=None):
    '''Return a fresh MessageDispatcher backed by the Asyncio bundle store, work queue and delete schedule.'''
    bot = fake_bot_yielder(channels=channels or [])()
    return MessageDispatcher(bot, settings or {}, AsyncioBundleStore(), AsyncioWorkQueue(idle_wait=0.02),
                             delete_schedule or AsyncioDeleteSchedule())


async def drain_dispatcher(dispatcher, timeout=5.0):
    '''
    Wait until the work queue is empty and all in-flight work has completed.

    First yields once to let any pending asyncio.create_task enqueue calls run,
    then polls until the queue is empty.  After the queue empties, waits briefly
    for any in-flight _dispatch_item that was already dequeued to finish, then
    re-checks before returning.
    '''
    # Let pending enqueue create_tasks run first
    await asyncio.sleep(0)

    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        q = dispatcher._work_queue._queue  # pylint: disable=protected-access
        if q.empty():
            # A worker may still be processing the item it already dequeued.
            await asyncio.sleep(0.05)
            if q.empty():
                return
        await asyncio.sleep(0.01)
    raise asyncio.TimeoutError('drain_dispatcher timed out')


async def sweep_deletes(dispatcher):
    '''One sweep, then the workers' part: every delete it queued is run, as a worker would.'''
    await dispatcher._sweep_due_deletes()  # pylint: disable=protected-access
    while (item := await dispatcher._work_queue.dequeue(timeout=0.01)) is not None:  # pylint: disable=protected-access
        await dispatcher._dispatch_item(*item)  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# Constructor
# ---------------------------------------------------------------------------

def test_message_dispatcher_raises_when_disabled():
    '''MessageDispatcher raises CogMissingRequiredArg when include.message_dispatcher is false.'''
    bot = fake_bot_yielder()()
    with pytest.raises(CogMissingRequiredArg, match='MessageDispatcher not enabled'):
        MessageDispatcher(
            bot,
            {'general': {'include': {'message_dispatcher': False}}},
            AsyncioBundleStore(),
            AsyncioWorkQueue(),
            AsyncioDeleteSchedule(),
        )


def test_num_workers_default_is_2():
    '''_num_workers defaults to 2 when not configured.'''
    assert make_dispatcher()._num_workers == 2  # pylint: disable=protected-access


def test_num_workers_from_settings():
    '''_num_workers reads dispatch_worker_count from settings.'''
    d = make_dispatcher(settings={'general': {'dispatch_worker_count': 8}})
    assert d._num_workers == 8  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# start() / stop() lifecycle
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_start_spawns_worker_tasks():
    '''start() creates _num_workers running tasks.'''
    dispatcher = make_dispatcher(settings={'general': {'dispatch_worker_count': 2}})
    await dispatcher.start()
    assert len(dispatcher._worker_tasks) == 2  # pylint: disable=protected-access
    assert all(not t.done() for t in dispatcher._worker_tasks)  # pylint: disable=protected-access
    await dispatcher.stop()


@pytest.mark.asyncio
async def test_stop_drains_and_clears_tasks():
    '''stop() waits for workers to finish and clears the task list.'''
    dispatcher = make_dispatcher()
    await dispatcher.start()
    await dispatcher.stop()
    assert not dispatcher._worker_tasks  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_start_draining_takes_no_more_work_but_leaves_it_on_the_queue():
    '''
    From start_draining() the workers dequeue nothing further, so a pod that is draining does not start items
    it would then have to finish; what is still queued stays for the next pod. stop() then has nothing to wait for.
    '''
    dispatcher = make_dispatcher(settings={'general': {'dispatch_worker_count': 2}})
    await dispatcher.start()
    dispatcher.start_draining()
    await asyncio.wait_for(asyncio.gather(*dispatcher._worker_tasks), timeout=5)  # pylint: disable=protected-access
    assert all(task.done() for task in dispatcher._worker_tasks)  # pylint: disable=protected-access
    await dispatcher.stop()
    assert not dispatcher._worker_tasks  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_worker_heartbeat_tracks_worker_lifecycle():
    '''No series before start; 1 while workers run; still 1 after a deliberate drain.'''
    dispatcher = make_dispatcher(settings={'general': {'dispatch_worker_count': 2}})

    # Nothing registered yet, so this process emits no dispatcher heartbeat at
    # all — rather than a 0 that would read as "the pool died".
    assert worker_healthy_of(LOOP_MESSAGE_DISPATCHER) is None

    await dispatcher.start()
    assert worker_healthy_of(LOOP_MESSAGE_DISPATCHER) == 1

    # stop() is a deliberate drain, not a wedge: health stays green so the pod
    # doesn't fail its own liveness probe (and get killed) while draining.
    await dispatcher.stop()
    assert worker_healthy_of(LOOP_MESSAGE_DISPATCHER) == 1


@pytest.mark.asyncio
async def test_worker_heartbeat_drops_when_workers_stop_progressing():
    '''A pool that stops completing dequeue cycles reports 0 even though its tasks live.'''
    dispatcher = make_dispatcher(settings={'general': {'dispatch_worker_count': 1}})
    await dispatcher.start()
    try:
        health = LOOP_HEALTH.get(LOOP_MESSAGE_DISPATCHER)
        health._last_success -= health.stale_after_seconds + 1
        assert worker_healthy_of(LOOP_MESSAGE_DISPATCHER) == 0
    finally:
        await dispatcher.stop()


@pytest.mark.asyncio
async def test_stop_cancels_stuck_workers(mocker):
    '''stop() cancels workers that exceed the drain timeout.'''
    dispatcher = make_dispatcher()
    mocker.patch('discord_dispatcher.workers.message_dispatcher._DRAIN_TIMEOUT_SECONDS', 0.05)

    async def _blocking():
        await asyncio.sleep(9999)

    task = asyncio.create_task(_blocking())
    dispatcher._worker_tasks.append(task)  # pylint: disable=protected-access

    await dispatcher.stop()

    assert task.cancelled() or task.done()


# ---------------------------------------------------------------------------
# Fire-and-forget enqueue tracking
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_spawn_enqueue_tracks_then_releases_the_task():
    '''
    Detached enqueues are held in a strong-referenced set until they finish.

    The event loop only weakly references a running task, so an untracked one
    can be garbage-collected mid-flight — and stop() would have nothing to wait
    on. The done-callback keeps the set from growing without bound.
    '''
    dispatcher = make_dispatcher()
    started = asyncio.Event()
    release = asyncio.Event()

    async def _slow_enqueue():
        started.set()
        await release.wait()

    dispatcher._spawn_enqueue(_slow_enqueue())  # pylint: disable=protected-access
    await started.wait()
    assert len(dispatcher._enqueue_tasks) == 1  # pylint: disable=protected-access

    release.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert not dispatcher._enqueue_tasks  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_stop_flushes_accepted_enqueues_into_the_work_queue(fake_context):
    '''
    Work accepted by send_message reaches the queue even if stop() lands first.

    send_message returns immediately behind a 202, so an enqueue still in flight
    at shutdown is work the caller already believes succeeded. Redis is still
    open at this point in stop(), so flushing keeps it recoverable.
    '''
    dispatcher = make_dispatcher()
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id

    dispatcher.send_message(guild_id, channel.id, 'hello')
    # Deliberately do NOT yield here — the enqueue task has not run yet, which is
    # exactly the race a rolling update hits. Before stop() flushed them, this
    # item was lost when the loop tore down.
    await dispatcher.stop()

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    _priority, _seq, member, payload = q.get_nowait()
    assert member.startswith('send:')
    assert payload['content'] == 'hello'


@pytest.mark.asyncio
async def test_stop_warns_when_enqueue_flush_times_out(mocker):
    '''A wedged enqueue is reported as lost rather than silently swallowed.'''
    dispatcher = make_dispatcher()
    mocker.patch('discord_dispatcher.workers.message_dispatcher._ENQUEUE_DRAIN_TIMEOUT_SECONDS', 0.05)

    async def _blocking():
        await asyncio.sleep(9999)

    dispatcher._spawn_enqueue(_blocking())  # pylint: disable=protected-access
    await asyncio.sleep(0)

    await dispatcher.stop()

    # caplog is unreliable on discord_bot.* (propagate=False), so assert the
    # behavioural outcome: stop() returned rather than hanging on the wedged
    # enqueue, and the task was left pending rather than awaited forever.
    assert not dispatcher._worker_tasks  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# send_message / delete_message enqueue to work_queue
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_send_message_enqueues_to_work_queue(fake_context):
    '''send_message puts a send: item into the work queue at NORMAL priority.'''
    dispatcher = make_dispatcher()
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id

    dispatcher.send_message(guild_id, channel.id, 'hello')
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    priority, _seq, member, payload = q.get_nowait()
    assert priority == DispatchPriority.NORMAL
    assert member.startswith('send:')
    assert payload['content'] == 'hello'
    assert payload['channel_id'] == channel.id


@pytest.mark.asyncio
async def test_delete_message_enqueues_to_work_queue(fake_context):
    '''delete_message puts a delete: item into the work queue at NORMAL priority.'''
    dispatcher = make_dispatcher()
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id

    dispatcher.delete_message(guild_id, channel.id, 12345)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    priority, _seq, member, payload = q.get_nowait()
    assert priority == DispatchPriority.NORMAL
    assert member.startswith('delete:')
    assert payload['message_id'] == 12345


@pytest.mark.asyncio
async def test_delete_message_for_the_same_message_collapses_to_one_queue_entry(fake_context):
    '''Re-submitting a delete that is still queued (a backlog re-swept) adds no second entry.'''
    dispatcher = make_dispatcher()
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id

    dispatcher.delete_message(guild_id, channel.id, 12345)
    dispatcher.delete_message(guild_id, channel.id, 12345)
    dispatcher.delete_message(guild_id, channel.id, 54321)
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert q.qsize() == 2


@pytest.mark.asyncio
async def test_spawn_enqueue_bounds_concurrent_enqueues(mocker):
    '''Only _ENQUEUE_CONCURRENCY enqueues run at once; the rest wait for a slot.'''
    mocker.patch('discord_dispatcher.workers.message_dispatcher._ENQUEUE_CONCURRENCY', 2)
    dispatcher = make_dispatcher()
    running = 0
    peak = 0
    release = asyncio.Event()

    async def _enqueue():
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await release.wait()
        running -= 1

    for _ in range(6):
        dispatcher._spawn_enqueue(_enqueue())  # pylint: disable=protected-access
    for _ in range(5):
        await asyncio.sleep(0)
    assert peak == 2
    release.set()
    await dispatcher._flush_enqueue_tasks()  # pylint: disable=protected-access
    assert peak == 2
    assert running == 0


@pytest.mark.asyncio
async def test_spawn_enqueue_logs_a_failed_enqueue_and_keeps_going(mocker):
    '''A failing enqueue (e.g. Redis MaxConnectionsError) is logged, not left as an unretrieved task error.'''
    dispatcher = make_dispatcher()
    dispatcher.logger = mocker.MagicMock()
    done = []

    async def _boom():
        raise ConnectionError('Too many connections')

    async def _ok():
        done.append(True)

    dispatcher._spawn_enqueue(_boom())  # pylint: disable=protected-access
    dispatcher._spawn_enqueue(_ok())  # pylint: disable=protected-access
    await dispatcher._flush_enqueue_tasks()  # pylint: disable=protected-access

    assert dispatcher.logger.error.call_count == 1
    assert done == [True]
    assert not dispatcher._enqueue_tasks  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_update_mutable_enqueues_unique_high_priority(fake_context):
    '''update_mutable puts a mutable: item into the queue at HIGH priority.'''
    dispatcher = make_dispatcher()
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'play_order-{guild_id}'

    dispatcher.update_mutable(key, guild_id, ['line1'], channel.id)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    priority, _seq, member, payload = q.get_nowait()
    assert priority == DispatchPriority.HIGH
    assert member == f'mutable:{key}'
    assert payload['content'] == ['line1']


@pytest.mark.asyncio
async def test_update_mutable_dedup_same_key(fake_context):
    '''Rapid-fire update_mutable calls for the same key collapse to one queue entry.'''
    dispatcher = make_dispatcher()
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'play_order-{guild_id}'

    dispatcher.update_mutable(key, guild_id, ['line1'], channel.id)
    dispatcher.update_mutable(key, guild_id, ['line2'], channel.id)
    dispatcher.update_mutable(key, guild_id, ['line3'], channel.id)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert q.qsize() == 1


@pytest.mark.asyncio
async def test_update_mutable_empty_content_enqueues_remove(fake_context):
    '''update_mutable with empty content enqueues a remove: item instead.'''
    dispatcher = make_dispatcher()
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'play_order-{guild_id}'

    dispatcher.update_mutable(key, guild_id, [], channel.id)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    _priority, _seq, member, _payload = q.get_nowait()
    assert member.startswith('remove:')


@pytest.mark.asyncio
async def test_remove_mutable_enqueues_remove_item(fake_context):
    '''remove_mutable enqueues a remove: item at HIGH priority.'''
    dispatcher = make_dispatcher()
    guild_id = fake_context['guild'].id
    key = f'play_order-{guild_id}'

    dispatcher.remove_mutable(key)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    priority, _seq, member, _payload = q.get_nowait()
    assert priority == DispatchPriority.HIGH
    assert member == f'remove:{key}'


@pytest.mark.asyncio
async def test_update_mutable_channel_enqueues_unique(fake_context):
    '''update_mutable_channel enqueues a unique update_channel: item.'''
    dispatcher = make_dispatcher()
    guild_id = fake_context['guild'].id
    key = f'key-{guild_id}'

    dispatcher.update_mutable_channel(key, guild_id, 999)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    _priority, _seq, member, payload = q.get_nowait()
    assert member == f'update_channel:{key}'
    assert payload['new_channel_id'] == 999


# ---------------------------------------------------------------------------
# Priority ordering
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_priority_ordering_high_before_normal(fake_context):
    '''A HIGH item queued after a NORMAL item still comes out first.'''
    dispatcher = make_dispatcher()
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'key-{guild_id}'

    # NORMAL first, then HIGH
    dispatcher.send_message(guild_id, channel.id, 'normal')
    dispatcher.update_mutable(key, guild_id, ['high'], channel.id)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    pri1, _, _, _ = q.get_nowait()
    pri2, _, _, _ = q.get_nowait()
    assert pri1 == DispatchPriority.HIGH
    assert pri2 == DispatchPriority.NORMAL


# ---------------------------------------------------------------------------
# End-to-end: workers process items
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_send_message_executes_via_worker(fake_context):
    '''send_message causes the worker to deliver the message to the channel.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    dispatcher.send_message(guild_id, channel.id, 'world')
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert len(channel.messages) == 1
    assert channel.messages[0].content == 'world'


@pytest.mark.asyncio
async def test_delete_message_executes_via_worker(fake_context):
    '''delete_message causes the worker to delete the message from the channel.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    fake_message = FakeMessage(channel=channel)
    channel.messages = [fake_message]
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    dispatcher.delete_message(guild_id, channel.id, fake_message.id)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert fake_message.deleted is True
    assert fake_message not in channel.messages


@pytest.mark.asyncio
async def test_delete_item_not_found_silently_ignored(fake_context):
    '''Deleting a message that is already gone (404) does not crash the worker.'''
    guild_id = fake_context['guild'].id
    channel = fake_context['channel']

    mock_msg = AsyncMock()
    mock_msg.delete.side_effect = NotFound(FakeResponse(), 'unknown message')
    mock_channel = MagicMock()
    mock_channel.id = channel.id
    mock_channel.get_partial_message.return_value = mock_msg

    dispatcher = make_dispatcher(channels=[mock_channel])
    await dispatcher.start()
    dispatcher.delete_message(guild_id, channel.id, 99999)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()


@pytest.mark.asyncio
async def test_update_mutable_dispatches_message(fake_context):
    '''update_mutable causes the worker to send a message to the channel.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'e2e-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    dispatcher.update_mutable(key, guild_id, ['hello world'], channel.id, sticky=False)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert len(channel.messages) == 1
    assert channel.messages[0].content == 'hello world'


@pytest.mark.asyncio
async def test_long_content_truncated_to_1900(fake_context):
    '''Content longer than 2000 chars is truncated to 1900 before send.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'trunc-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    dispatcher.update_mutable(key, guild_id, ['x' * 2500], channel.id, sticky=False)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert len(channel.messages) == 1
    assert len(channel.messages[0].content) == 1900


@pytest.mark.asyncio
async def test_ephemeral_bundle_removed_after_dispatch(fake_context):
    '''A bundle with delete_after is removed from the bundle_store after processing.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'ephemeral-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    dispatcher.update_mutable(key, guild_id, ['bye'], channel.id, sticky=False, delete_after=5)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    # Bundle removed from the store since delete_after was set
    bundle_dict = await dispatcher._bundle_store.load(key)  # pylint: disable=protected-access
    assert bundle_dict is None


@pytest.mark.asyncio
async def test_remove_mutable_deletes_tracked_messages(fake_context):
    '''remove_mutable schedules deletion of all messages the bundle has sent.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'remove-msgs-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    dispatcher.update_mutable(key, guild_id, ['tracked message'], channel.id, sticky=False)
    await drain_dispatcher(dispatcher)
    assert len(channel.messages) == 1

    dispatcher.remove_mutable(key)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert len(channel.messages) == 0


@pytest.mark.asyncio
async def test_process_mutable_sticky_check_edits_in_place(fake_context):
    '''Second dispatch on a sticky bundle edits in place rather than re-sending.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'sticky-e2e-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    dispatcher.update_mutable(key, guild_id, ['first'], channel.id, sticky=True)
    await drain_dispatcher(dispatcher)
    assert channel.messages[0].content == 'first'

    dispatcher.update_mutable(key, guild_id, ['second'], channel.id, sticky=True)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert len(channel.messages) == 1
    assert channel.messages[0].content == 'second'


@pytest.mark.asyncio
async def test_process_mutable_migrates_channel_when_payload_has_new_channel_id(fake_context):
    '''_process_mutable migrates the bundle when payload carries a different channel_id.'''
    channel_a = fake_context['channel']
    channel_b = FakeChannel(guild=channel_a.guild)
    guild_id = fake_context['guild'].id
    key = f'inline-migrate-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel_a, channel_b])

    await dispatcher.start()
    # Establish bundle on channel_a
    dispatcher.update_mutable(key, guild_id, ['v1'], channel_a.id, sticky=False)
    await drain_dispatcher(dispatcher)
    assert len(channel_a.messages) == 1

    # update_mutable with a different channel_id triggers the migration branch inside _process_mutable
    dispatcher.update_mutable(key, guild_id, ['v2'], channel_b.id, sticky=False)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert len(channel_b.messages) == 1


@pytest.mark.asyncio
async def test_process_update_channel_no_bundle_returns_early(fake_context):
    '''_process_update_channel returns early when no bundle exists for the key.'''
    guild_id = fake_context['guild'].id
    channel = fake_context['channel']
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    # Call update_mutable_channel on a key that has no bundle — should not raise
    dispatcher.update_mutable_channel('nonexistent-key', guild_id, channel.id)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()
    # No exception and nothing was sent
    assert len(channel.messages) == 0


@pytest.mark.asyncio
async def test_update_mutable_channel_migrates_to_new_channel(fake_context):
    '''update_mutable_channel moves the bundle and sends to the new channel.'''
    channel_a = fake_context['channel']
    channel_b = FakeChannel(guild=channel_a.guild)
    guild_id = fake_context['guild'].id
    key = f'channel-change-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel_a, channel_b])

    await dispatcher.start()
    # First send establishes the bundle on channel_a
    dispatcher.update_mutable(key, guild_id, ['hello'], channel_a.id, sticky=False)
    await drain_dispatcher(dispatcher)
    assert len(channel_a.messages) == 1

    # Now move to channel_b
    dispatcher.update_mutable_channel(key, guild_id, channel_b.id)
    await drain_dispatcher(dispatcher)

    # Send to channel_b
    dispatcher.update_mutable(key, guild_id, ['world'], channel_b.id, sticky=False)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert len(channel_b.messages) == 1


# ---------------------------------------------------------------------------
# Bundle persistence via bundle_store
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_mutable_saves_bundle_to_store(fake_context):
    '''After drain, the bundle is persisted to bundle_store.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'store-save-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    dispatcher.update_mutable(key, guild_id, ['hello'], channel.id, sticky=False)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    bundle_dict = await dispatcher._bundle_store.load(key)  # pylint: disable=protected-access
    assert bundle_dict is not None
    assert bundle_dict['channel_id'] == channel.id


@pytest.mark.asyncio
async def test_remove_mutable_deletes_bundle_from_store(fake_context):
    '''remove_mutable removes the bundle from the store.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'store-remove-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher.start()
    dispatcher.update_mutable(key, guild_id, ['hello'], channel.id, sticky=False)
    await drain_dispatcher(dispatcher)

    dispatcher.remove_mutable(key)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    bundle_dict = await dispatcher._bundle_store.load(key)  # pylint: disable=protected-access
    assert bundle_dict is None


@pytest.mark.asyncio
async def test_remove_mutable_lock_not_acquired_reenqueues(mocker):
    '''_remove_mutable re-enqueues when acquire_lock returns False (e.g. Redis contention).

    Regression for the duplicate "Processing" status-message bug: a remove that
    ran concurrently with an in-flight create deleted nothing and orphaned the
    just-sent message. The remove must wait on the same per-key lock instead.
    '''
    dispatcher = make_dispatcher()
    mocker.patch.object(dispatcher._work_queue, 'acquire_lock', return_value=False)  # pylint: disable=protected-access
    bundle = MessageMutableBundle(guild_id=1, channel_id=100, sticky_messages=False)
    await dispatcher._bundle_store.save('k', bundle.to_dict())  # pylint: disable=protected-access

    await dispatcher._remove_mutable('k')  # pylint: disable=protected-access

    # Bundle still present (nothing deleted) and the remove was re-queued.
    assert await dispatcher._bundle_store.load('k') is not None  # pylint: disable=protected-access
    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    _pri, _seq, member, _payload = q.get_nowait()
    assert member == 'remove:k'


@pytest.mark.asyncio
async def test_remove_mutable_releases_lock(mocker):
    '''_remove_mutable releases the per-key lock after completing.'''
    dispatcher = make_dispatcher()
    release_spy = mocker.spy(dispatcher._work_queue, 'release_lock')  # pylint: disable=protected-access
    bundle = MessageMutableBundle(guild_id=1, channel_id=100, sticky_messages=False)
    await dispatcher._bundle_store.save('k', bundle.to_dict())  # pylint: disable=protected-access

    await dispatcher._remove_mutable('k')  # pylint: disable=protected-access

    release_spy.assert_awaited_with('k')
    assert await dispatcher._bundle_store.load('k') is None  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_save_bundle_to_store_error_is_swallowed(mocker):
    '''_save_bundle_to_store logs and swallows exceptions from the store.'''
    dispatcher = make_dispatcher()
    mocker.patch.object(
        dispatcher._bundle_store, 'save',  # pylint: disable=protected-access
        side_effect=Exception('store down'),
    )
    await dispatcher._save_bundle_to_store('key', MessageMutableBundle(1, 100))  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_delete_bundle_from_store_error_is_swallowed(mocker):
    '''_delete_bundle_from_store logs and swallows exceptions from the store.'''
    dispatcher = make_dispatcher()
    mocker.patch.object(
        dispatcher._bundle_store, 'delete',  # pylint: disable=protected-access
        side_effect=Exception('store down'),
    )
    await dispatcher._delete_bundle_from_store('key')  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# _dispatch_item routing (unit tests using mocker)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_dispatch_item_routes_mutable(mocker):
    '''_dispatch_item with mutable: prefix calls _process_mutable.'''
    dispatcher = make_dispatcher()
    mock_handler = AsyncMock()
    mocker.patch.object(dispatcher, '_process_mutable', new=mock_handler)
    await dispatcher._dispatch_item('mutable:mykey', {'key': 'mykey'})  # pylint: disable=protected-access
    mock_handler.assert_called_once_with('mykey', {'key': 'mykey'})


@pytest.mark.asyncio
async def test_dispatch_item_routes_remove(mocker):
    '''_dispatch_item with remove: prefix calls _remove_mutable.'''
    dispatcher = make_dispatcher()
    mock_handler = AsyncMock()
    mocker.patch.object(dispatcher, '_remove_mutable', new=mock_handler)
    await dispatcher._dispatch_item('remove:mykey', {})  # pylint: disable=protected-access
    mock_handler.assert_called_once_with('mykey')


@pytest.mark.asyncio
async def test_dispatch_item_routes_send(mocker):
    '''_dispatch_item with send: prefix calls _process_send.'''
    dispatcher = make_dispatcher()
    mock_handler = AsyncMock()
    mocker.patch.object(dispatcher, '_process_send', new=mock_handler)
    payload = {'guild_id': 1}
    await dispatcher._dispatch_item('send:uuid', payload)  # pylint: disable=protected-access
    mock_handler.assert_called_once_with(payload)


@pytest.mark.asyncio
async def test_dispatch_item_routes_delete(mocker):
    '''_dispatch_item with delete: prefix calls _process_delete.'''
    dispatcher = make_dispatcher()
    mock_handler = AsyncMock()
    mocker.patch.object(dispatcher, '_process_delete', new=mock_handler)
    payload = {'guild_id': 1}
    await dispatcher._dispatch_item('delete:uuid', payload)  # pylint: disable=protected-access
    mock_handler.assert_called_once_with(payload)


@pytest.mark.asyncio
async def test_dispatch_item_routes_update_channel(mocker):
    '''_dispatch_item with update_channel: prefix calls _process_update_channel.'''
    dispatcher = make_dispatcher()
    mock_handler = AsyncMock()
    mocker.patch.object(dispatcher, '_process_update_channel', new=mock_handler)
    payload = {'guild_id': 1}
    await dispatcher._dispatch_item('update_channel:mykey', payload)  # pylint: disable=protected-access
    mock_handler.assert_called_once_with('mykey', payload)


@pytest.mark.asyncio
async def test_dispatch_item_routes_fetch_history(mocker):
    '''_dispatch_item with fetch_history: prefix calls _process_fetch_history.'''
    dispatcher = make_dispatcher()
    mock_handler = AsyncMock()
    mocker.patch.object(dispatcher, '_process_fetch_history', new=mock_handler)
    payload = {'guild_id': 1}
    await dispatcher._dispatch_item('fetch_history:req-1', payload)  # pylint: disable=protected-access
    mock_handler.assert_called_once_with('req-1', payload)


@pytest.mark.asyncio
async def test_dispatch_item_routes_fetch_emojis(mocker):
    '''_dispatch_item with fetch_emojis: prefix calls _process_fetch_emojis.'''
    dispatcher = make_dispatcher()
    mock_handler = AsyncMock()
    mocker.patch.object(dispatcher, '_process_fetch_emojis', new=mock_handler)
    payload = {'guild_id': 1}
    await dispatcher._dispatch_item('fetch_emojis:req-2', payload)  # pylint: disable=protected-access
    mock_handler.assert_called_once_with('req-2', payload)


@pytest.mark.asyncio
async def test_dispatch_item_unknown_prefix_logs_warning():
    '''_dispatch_item with an unknown prefix logs a warning and does not raise.'''
    dispatcher = make_dispatcher()
    await dispatcher._dispatch_item('unknown:whatever', {})  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# _process_mutable: lock contention
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_process_mutable_lock_not_acquired_reenqueues(mocker):
    '''_process_mutable re-enqueues when acquire_lock returns False (e.g. Redis contention).'''
    dispatcher = make_dispatcher()
    mocker.patch.object(dispatcher._work_queue, 'acquire_lock', return_value=False)  # pylint: disable=protected-access

    await dispatcher._process_mutable('mykey', {  # pylint: disable=protected-access
        'key': 'mykey', 'guild_id': 1, 'content': ['hi'], 'channel_id': 100,
    })

    # The item should have been re-enqueued
    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    _pri, _seq, member, _payload = q.get_nowait()
    assert member == 'mutable:mykey'


@pytest.mark.asyncio
async def test_process_mutable_lock_retry_reenqueues_without_overwrite(mocker):
    '''Lock-retry must re-enqueue with overwrite=False.

    Regression for the frozen-bundle bug: the dequeued payload may be stale by the
    time the lock is contended, so re-enqueuing it must not clobber a newer render
    that arrived meanwhile (which would freeze the status message and skip its delete).
    '''
    dispatcher = make_dispatcher()
    mocker.patch.object(dispatcher._work_queue, 'acquire_lock', return_value=False)  # pylint: disable=protected-access
    spy = mocker.spy(dispatcher._work_queue, 'enqueue_unique')  # pylint: disable=protected-access

    await dispatcher._process_mutable('mykey', {  # pylint: disable=protected-access
        'key': 'mykey', 'guild_id': 1, 'content': ['stale'], 'channel_id': 100,
    })

    assert spy.call_count == 1
    assert spy.call_args.kwargs.get('overwrite') is False


@pytest.mark.asyncio
async def test_process_mutable_no_channel_id_no_bundle_returns_early():
    '''_process_mutable returns early when no bundle exists and channel_id absent.'''
    dispatcher = make_dispatcher()

    # No bundle in store, no channel_id → early return, lock must be released
    await dispatcher._process_mutable('newkey', {  # pylint: disable=protected-access
        'key': 'newkey', 'guild_id': 1, 'content': ['hi'],
    })

    # Queue is empty (no re-enqueue), lock was released
    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert q.empty()


@pytest.mark.asyncio
async def test_process_mutable_creates_new_bundle_and_sends():
    '''_process_mutable creates a bundle and sends when none exists.'''
    channel = FakeChannel(id=100)
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher._process_mutable('k', {  # pylint: disable=protected-access
        'key': 'k', 'guild_id': 1, 'content': ['hello'], 'channel_id': 100, 'sticky': False,
    })

    assert len(channel.messages) == 1
    assert channel.messages[0].content == 'hello'


@pytest.mark.asyncio
async def test_process_mutable_loads_existing_bundle():
    '''_process_mutable loads an existing bundle from the store and sends.'''
    channel = FakeChannel(id=100)
    dispatcher = make_dispatcher(channels=[channel])

    # Pre-seed a bundle in the store
    bundle = MessageMutableBundle(guild_id=1, channel_id=100, sticky_messages=False)
    await dispatcher._bundle_store.save('k', bundle.to_dict())  # pylint: disable=protected-access

    await dispatcher._process_mutable('k', {  # pylint: disable=protected-access
        'key': 'k', 'guild_id': 1, 'content': ['world'], 'channel_id': 100,
    })

    assert len(channel.messages) == 1


# ---------------------------------------------------------------------------
# Fetch workers: enqueue, a worker runs the fetch, the result is stored under the request id
# ---------------------------------------------------------------------------

async def stored_result(dispatcher, request_id, timeout=5.0):
    '''Wait for the worker to store the result for *request_id* and return it.'''
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        result = await dispatcher._work_queue.get_result(request_id)  # pylint: disable=protected-access
        if result is not None:
            return result
        await asyncio.sleep(0.01)
    raise AssertionError(f'no result stored for {request_id}')


@pytest.mark.asyncio
async def test_fetch_history_worker_stores_the_messages(fake_context):
    '''A queued fetch_history runs on a worker and its messages are stored under the request id.'''
    channel = fake_context['channel']
    msg = FakeMessage(channel=channel)
    channel.messages = [msg]
    dispatcher = make_dispatcher(channels=[channel])
    await dispatcher.start()
    await dispatcher.enqueue_fetch_history('req-ok', fake_context['guild'].id, channel.id, 10, None, None, True)
    result = await stored_result(dispatcher, 'req-ok')
    await dispatcher.stop()

    assert 'error' not in result
    assert [m['id'] for m in result['messages']] == [msg.id]


@pytest.mark.asyncio
async def test_fetch_history_worker_reads_after_a_message_id(fake_context):
    '''A fetch_history with after_message_id resolves that message and echoes the id in the result.'''
    channel = fake_context['channel']
    msg = FakeMessage(channel=channel)
    channel.messages = [msg]
    dispatcher = make_dispatcher(channels=[channel])
    await dispatcher.start()
    await dispatcher.enqueue_fetch_history('req-after', fake_context['guild'].id, channel.id, 10, None, msg.id, True)
    result = await stored_result(dispatcher, 'req-after')
    await dispatcher.stop()

    assert result['after_message_id'] == msg.id


@pytest.mark.asyncio
async def test_fetch_history_worker_stores_a_failure_as_the_result(fake_context):
    '''A failed fetch_history stores an error result, so the caller polling for it is not left waiting.'''
    dispatcher = make_dispatcher()  # no channels: fetch_channel finds nothing
    await dispatcher.start()
    await dispatcher.enqueue_fetch_history('req-bad', fake_context['guild'].id, 999999, 10, None, None, True)
    result = await stored_result(dispatcher, 'req-bad')
    await dispatcher.stop()

    assert result['error']
    assert 'error_detail' in result


@pytest.mark.asyncio
async def test_fetch_emojis_worker_stores_the_emojis(fake_context):
    '''A queued fetch_emojis runs on a worker and its emojis are stored under the request id.'''
    guild = fake_context['guild']
    emoji = MagicMock()
    emoji.id = 1
    emoji.name = 'wave'
    emoji.animated = False
    guild.emojis = [emoji]
    dispatcher = make_dispatcher()
    dispatcher.bot.guilds = [guild]
    await dispatcher.start()
    await dispatcher.enqueue_fetch_emojis('req-emoji', guild.id, 3)
    result = await stored_result(dispatcher, 'req-emoji')
    await dispatcher.stop()

    assert 'error' not in result
    assert len(result['emojis']) == 1


@pytest.mark.asyncio
async def test_fetch_emojis_worker_stores_a_failure_as_the_result(fake_context):
    '''A failed fetch_emojis stores an error result.'''
    dispatcher = make_dispatcher()  # no guilds: fetch_guild finds nothing
    await dispatcher.start()
    await dispatcher.enqueue_fetch_emojis('req-emoji-bad', fake_context['guild'].id, 3)
    result = await stored_result(dispatcher, 'req-emoji-bad')
    await dispatcher.stop()

    assert result['error']


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['history', 'emojis'])
async def test_a_fetch_whose_target_is_gone_is_logged_as_info_and_a_fault_as_an_error(fake_context, mocker, caplog, kind):
    '''A 404 is the caller's to handle and is not a fault of ours, so no ERROR and no traceback; a 503 is both.'''
    mocker.patch('discord_core.utils.retry.async_sleep', new=AsyncMock())
    guild_id = fake_context['guild'].id
    collect = '_dispatch_history_and_collect' if kind == 'history' else '_dispatch_emojis_and_collect'
    dispatcher = make_dispatcher()
    for request_id, failure in (('gone', NotFound(FakeResponse(), 'Unknown Message')),
                                ('down', DiscordServerError(UnavailableResponse(), 'upstream connect error'))):
        mocker.patch.object(dispatcher, collect, new=AsyncMock(side_effect=failure))
        caplog.clear()
        with caplog.at_level('INFO', logger='main'):
            if kind == 'history':
                await dispatcher._process_fetch_history(  # pylint: disable=protected-access
                    request_id, {'guild_id': guild_id, 'channel_id': 5})
            else:
                await dispatcher._process_fetch_emojis(  # pylint: disable=protected-access
                    request_id, {'guild_id': guild_id})
        (record,) = [r for r in caplog.records if 'failed' in r.getMessage()]
        assert (record.levelname, record.exc_info is not None) == (
            ('INFO', False) if request_id == 'gone' else ('ERROR', True))


@pytest.mark.asyncio
async def test_a_processed_item_is_a_consumer_span_on_the_dispatch_queue(fake_context, mocker):
    '''Every item a worker takes is counted under the consumer error rate, whichever kind it is.'''
    exporter = record_spans(mocker)
    guild = fake_context['guild']
    emoji = MagicMock()
    emoji.id, emoji.name, emoji.animated = 1, 'wave', False
    guild.emojis = [emoji]
    dispatcher = make_dispatcher()
    dispatcher.bot.guilds = [guild]
    await dispatcher.start()
    await dispatcher.enqueue_fetch_emojis('req-span', guild.id, 3)
    await stored_result(dispatcher, 'req-span')
    await dispatcher.stop()

    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'message_dispatcher.fetch_emojis']
    assert span.kind is SpanKind.CONSUMER
    assert span.attributes['queue'] == 'dispatch'
    assert span.status.status_code is StatusCode.OK


@pytest.mark.asyncio
async def test_a_failure_stored_as_the_result_is_an_error_span(fake_context, mocker):
    '''The handler answers the caller with the failure instead of raising, so it has to mark the span itself.'''
    exporter = record_spans(mocker)
    dispatcher = make_dispatcher()  # no guilds: fetch_guild finds nothing
    await dispatcher.start()
    await dispatcher.enqueue_fetch_emojis('req-fault', fake_context['guild'].id, 3)
    await stored_result(dispatcher, 'req-fault')
    await dispatcher.stop()

    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'message_dispatcher.fetch_emojis']
    assert span.status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
async def test_a_discord_404_stored_as_the_result_is_not_an_error_span(fake_context, mocker):
    '''A channel or message that is gone is something the caller handles, not a fault of this pod.'''
    exporter = record_spans(mocker)
    dispatcher = make_dispatcher()
    mocker.patch.object(dispatcher, '_dispatch_emojis_and_collect',
                        AsyncMock(side_effect=NotFound(MagicMock(status=404), 'gone')))
    await dispatcher.start()
    await dispatcher.enqueue_fetch_emojis('req-gone', fake_context['guild'].id, 3)
    result = await stored_result(dispatcher, 'req-gone')
    await dispatcher.stop()

    assert result['error_detail']['status'] == 404
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'message_dispatcher.fetch_emojis']
    assert span.status.status_code is StatusCode.OK


# ---------------------------------------------------------------------------
# enqueue_fetch_history / enqueue_fetch_emojis direct API
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_enqueue_fetch_history_adds_to_queue():
    '''enqueue_fetch_history adds a fetch_history: item to the work queue.'''
    dispatcher = make_dispatcher()
    await dispatcher.enqueue_fetch_history('req-1', 1, 100, 10, None, None, True)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    _pri, _seq, member, _payload = q.get_nowait()
    assert member == 'fetch_history:req-1'


@pytest.mark.asyncio
async def test_enqueue_fetch_emojis_adds_to_queue():
    '''enqueue_fetch_emojis adds a fetch_emojis: item to the work queue.'''
    dispatcher = make_dispatcher()
    await dispatcher.enqueue_fetch_emojis('req-2', 1, 3)
    await asyncio.sleep(0)

    q = dispatcher._work_queue._queue  # pylint: disable=protected-access
    assert not q.empty()
    _pri, _seq, member, _payload = q.get_nowait()
    assert member == 'fetch_emojis:req-2'


# ---------------------------------------------------------------------------
# _dispatch_history_and_collect / _dispatch_emojis_and_collect
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_dispatch_history_and_collect_basic():
    '''_dispatch_history_and_collect returns messages from the channel.'''
    channel = FakeChannel(id=77)
    msg = FakeMessage(channel=channel)
    channel.messages = [msg]

    dispatcher = make_dispatcher(channels=[channel])
    result = await dispatcher._dispatch_history_and_collect({  # pylint: disable=protected-access
        'guild_id': channel.guild.id,
        'channel_id': channel.id,
        'limit': 10,
        'after': None,
        'after_message_id': None,
        'oldest_first': True,
    })

    assert result['channel_id'] == channel.id
    assert len(result['messages']) == 1


@pytest.mark.asyncio
async def test_dispatch_history_and_collect_with_after():
    '''_dispatch_history_and_collect parses the after ISO string into a datetime.'''
    channel = FakeChannel(id=77)
    msg = FakeMessage(channel=channel)
    channel.messages = [msg]

    dispatcher = make_dispatcher(channels=[channel])
    after_ts = datetime(2024, 1, 1, tzinfo=timezone.utc).isoformat()
    result = await dispatcher._dispatch_history_and_collect({  # pylint: disable=protected-access
        'guild_id': channel.guild.id,
        'channel_id': channel.id,
        'limit': 10,
        'after': after_ts,
        'after_message_id': None,
        'oldest_first': True,
    })

    assert result['channel_id'] == channel.id
    assert len(result['messages']) == 1


@pytest.mark.asyncio
async def test_dispatch_history_and_collect_passes_before_to_discord(mocker):
    '''A before ISO string becomes a datetime for channel.history, and an absent one stays None.'''
    channel = FakeChannel(id=77)
    history = mocker.spy(channel, 'history')
    dispatcher = make_dispatcher(channels=[channel])
    before_ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
    payload = {'guild_id': channel.guild.id, 'channel_id': channel.id, 'limit': 10, 'oldest_first': False}

    await dispatcher._dispatch_history_and_collect(payload | {'before': before_ts.isoformat()})  # pylint: disable=protected-access
    assert history.call_args.kwargs['before'] == before_ts
    assert history.call_args.kwargs['oldest_first'] is False

    await dispatcher._dispatch_history_and_collect(payload)  # pylint: disable=protected-access
    assert history.call_args.kwargs['before'] is None


@pytest.mark.asyncio
async def test_dispatch_emojis_and_collect():
    '''_dispatch_emojis_and_collect fetches guild emojis and returns a JSON-safe dict.'''
    fake_guild = FakeGuild()
    fake_emoji = MagicMock()
    fake_emoji.id = 42
    fake_emoji.name = 'wave'
    fake_emoji.animated = True
    fake_guild.emojis = [fake_emoji]

    dispatcher = make_dispatcher()
    dispatcher.bot.guilds = [fake_guild]

    result = await dispatcher._dispatch_emojis_and_collect({  # pylint: disable=protected-access
        'guild_id': fake_guild.id, 'max_retries': 1,
    })

    assert result['guild_id'] == fake_guild.id
    assert result['emojis'] == [{'id': 42, 'name': 'wave', 'animated': True}]


# ---------------------------------------------------------------------------
# MessageContext unit tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_message_context_delete_message_no_message_id():
    '''delete_message returns False when message_id is None.'''
    ctx = MessageContext(guild_id=1, channel_id=100)
    result = await ctx.delete_message(lambda _: MagicMock())
    assert result is False


@pytest.mark.asyncio
async def test_message_context_delete_message_channel_not_found():
    '''delete_message returns False when get_channel returns None.'''
    ctx = MessageContext(guild_id=1, channel_id=100, message_id=999)
    result = await ctx.delete_message(lambda _: None)
    assert result is False


@pytest.mark.asyncio
async def test_message_context_delete_message_not_found_exception():
    '''delete_message swallows NotFound and returns True.'''
    mock_msg = AsyncMock()
    mock_msg.delete.side_effect = NotFound(FakeResponse(), 'unknown message')
    mock_channel = MagicMock()
    mock_channel.get_partial_message.return_value = mock_msg

    ctx = MessageContext(guild_id=1, channel_id=100, message_id=999)
    result = await ctx.delete_message(lambda _: mock_channel)
    assert result is True


@pytest.mark.asyncio
async def test_message_context_edit_message_no_message_id():
    '''edit_message returns False when message_id is None.'''
    ctx = MessageContext(guild_id=1, channel_id=100)
    result = await ctx.edit_message(lambda _: MagicMock(), content='new')
    assert result is False


@pytest.mark.asyncio
async def test_message_context_edit_message_channel_not_found():
    '''edit_message returns False when get_channel returns None.'''
    ctx = MessageContext(guild_id=1, channel_id=100, message_id=999)
    result = await ctx.edit_message(lambda _: None, content='new')
    assert result is False


# ---------------------------------------------------------------------------
# should_clear_messages
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_should_clear_messages_non_sticky_returns_false():
    '''should_clear_messages returns False immediately when sticky_messages is False.'''
    bundle = MessageMutableBundle(1, 100, sticky_messages=False)
    bundle.message_contexts = [MessageContext(guild_id=1, channel_id=100, message_id=10)]
    never_called = MagicMock()
    result = await bundle.should_clear_messages(never_called)
    assert result is False
    never_called.assert_not_called()


@pytest.mark.asyncio
async def test_should_clear_messages_more_history_than_contexts():
    '''index < 0 guard: extra history messages beyond context count do not trigger a clear.'''
    bundle = MessageMutableBundle(1, 100, sticky_messages=True)
    bundle.message_contexts = [MessageContext(guild_id=1, channel_id=100, message_id=42)]

    hist_match = MagicMock()
    hist_match.id = 42
    hist_extra = MagicMock()
    hist_extra.id = 99

    async def check_func(_count):
        return [hist_match, hist_extra]

    result = await bundle.should_clear_messages(check_func)
    assert result is False


@pytest.mark.asyncio
async def test_should_clear_messages_id_mismatch_returns_true():
    '''Mismatched message ID causes should_clear_messages to return True.'''
    bundle = MessageMutableBundle(1, 100, sticky_messages=True)
    bundle.message_contexts = [MessageContext(guild_id=1, channel_id=100, message_id=42)]

    hist = MagicMock()
    hist.id = 999

    async def check_func(_count):
        return [hist]

    result = await bundle.should_clear_messages(check_func)
    assert result is True


# ---------------------------------------------------------------------------
# get_message_dispatch — clear_existing / shrink / equal / grow paths
# ---------------------------------------------------------------------------

def test_get_message_dispatch_clear_existing_with_message_ids():
    '''clear_existing=True appends a delete func only for contexts that have a message_id.'''
    bundle = MessageMutableBundle(1, 100)
    bundle.message_contexts = [
        MessageContext(guild_id=1, channel_id=100, message_id=10, message_content='a'),
        MessageContext(guild_id=1, channel_id=100, message_id=None, message_content='b'),
    ]

    funcs = bundle.get_message_dispatch(['x'], MagicMock(), lambda _: MagicMock(), clear_existing=True)

    assert len(funcs) == 2  # 1 delete (message_id=10) + 1 send ('x')
    assert len(bundle.message_contexts) == 1
    assert bundle.message_contexts[0].message_content == 'x'


def test_get_message_dispatch_shrink_deletes_and_edits():
    '''Shrinking 3 → 2: one content match kept, one deleted, one edited.'''
    bundle = MessageMutableBundle(1, 100)
    bundle.message_contexts = [
        MessageContext(guild_id=1, channel_id=100, message_id=10, message_content='a'),
        MessageContext(guild_id=1, channel_id=100, message_id=20, message_content='b'),
        MessageContext(guild_id=1, channel_id=100, message_id=30, message_content='c'),
    ]

    funcs = bundle.get_message_dispatch(['a', 'd'], MagicMock(), lambda _: MagicMock())

    assert len(funcs) == 2  # 1 delete + 1 edit
    assert len(bundle.message_contexts) == 2
    assert {ctx.message_content for ctx in bundle.message_contexts} == {'a', 'd'}


def test_get_message_dispatch_equal_keeps_matching_position():
    '''Same-position content match produces no edit func; mismatched position is edited.'''
    bundle = MessageMutableBundle(1, 100)
    bundle.message_contexts = [
        MessageContext(guild_id=1, channel_id=100, message_id=10, message_content='a'),
        MessageContext(guild_id=1, channel_id=100, message_id=20, message_content='b'),
    ]

    funcs = bundle.get_message_dispatch(['a', 'c'], MagicMock(), lambda _: MagicMock())

    assert len(funcs) == 1  # only the edit for 'b' → 'c'
    assert bundle.message_contexts[0].message_content == 'a'
    assert bundle.message_contexts[1].message_content == 'c'


def test_get_message_dispatch_grow_appends_send_funcs():
    '''Growing 1 → 3: existing edited, two new messages sent.'''
    bundle = MessageMutableBundle(1, 100)
    bundle.message_contexts = [
        MessageContext(guild_id=1, channel_id=100, message_id=10, message_content='old'),
    ]

    funcs = bundle.get_message_dispatch(['new', 'b', 'c'], MagicMock(), lambda _: MagicMock())

    assert len(funcs) == 3  # 1 edit + 2 sends
    assert len(bundle.message_contexts) == 3
    assert bundle.message_contexts[0].message_content == 'new'
    assert bundle.message_contexts[1].message_content == 'b'
    assert bundle.message_contexts[2].message_content == 'c'


# ---------------------------------------------------------------------------
# MessageMutableBundle serialization
# ---------------------------------------------------------------------------

def test_bundle_serialization_roundtrip():
    '''to_dict / from_dict preserves guild_id, channel_id, sticky_messages, message_contexts.'''
    ctx = generate_fake_context()
    guild_id = ctx['guild'].id
    channel = ctx['channel']

    bundle = MessageMutableBundle(guild_id, channel.id, sticky_messages=False)
    bundle.message_contexts = [
        MessageContext(guild_id=guild_id, channel_id=channel.id, message_id=12345, message_content='hello'),
    ]

    restored = MessageMutableBundle.from_dict(bundle.to_dict())

    assert restored.guild_id == guild_id
    assert restored.channel_id == channel.id
    assert restored.sticky_messages is False
    assert len(restored.message_contexts) == 1
    assert restored.message_contexts[0].message_id == 12345
    assert restored.message_contexts[0].message_content == 'hello'


# ---------------------------------------------------------------------------
# _worker_loop resilience
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_worker_loop_survives_transient_error_and_keeps_looping(mocker):
    '''
    A transient ConnectionError from dequeue (e.g. a Valkey master restart) is
    caught; the loop backs off and keeps dequeuing, dispatches the next item,
    then exits cleanly when shutdown is set.

    The loop is driven single-threaded: the fake dequeue advances through
    error -> recovery-item -> shutdown itself, so there is no reliance on a
    concurrent task (awaiting a fast fake coroutine never yields to the loop).
    '''
    dispatcher = make_dispatcher()
    mocker.patch(
        'discord_dispatcher.workers.message_dispatcher._WORKER_ERROR_BACKOFF_SECONDS', 0.0,
    )

    calls = {'n': 0}
    dispatched = []

    async def fake_dequeue(timeout=1.0):  # pylint: disable=unused-argument
        calls['n'] += 1
        if calls['n'] == 1:
            # First dequeue blows up like a mid-restart Redis connection would.
            raise redis.exceptions.ConnectionError('valkey master restart')
        if calls['n'] == 2:
            # The loop must recover and hand the next item off to _dispatch_item.
            return ('send:uuid', {'content': 'after-error'})
        # Third dequeue: request shutdown, then return idle so the loop exits.
        dispatcher._shutdown.set()  # pylint: disable=protected-access
        return None

    async def fake_dispatch(member, payload):
        dispatched.append((member, payload))

    # Drive the real loop with real coroutines (no Mock return-type mismatch).
    dispatcher._work_queue.dequeue = fake_dequeue  # pylint: disable=protected-access
    dispatcher._dispatch_item = fake_dispatch  # pylint: disable=protected-access

    # wait_for guards the test against an accidental infinite loop.
    await asyncio.wait_for(dispatcher._worker_loop(), timeout=5.0)  # pylint: disable=protected-access

    # Loop survived the ConnectionError and kept dequeuing past it.
    assert calls['n'] >= 3
    # The item enqueued after the error was still dispatched (recovery succeeded).
    assert dispatched == [('send:uuid', {'content': 'after-error'})]
    # And it ended by exiting cleanly on shutdown, not by dying with the error.
    assert dispatcher._shutdown.is_set()  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_worker_loop_records_errors_and_successes_on_loop_health(mocker):
    '''Worker outcomes land on LoopHealth: errors count up, a good dispatch resets.

    This is what lets a persistently broken pool report unhealthy without the
    task having to die to say so.
    '''
    dispatcher = make_dispatcher()
    mocker.patch(
        'discord_dispatcher.workers.message_dispatcher._WORKER_ERROR_BACKOFF_SECONDS', 0.0,
    )
    health = LOOP_HEALTH.register(LOOP_MESSAGE_DISPATCHER)
    dispatcher._worker_health = health  # pylint: disable=protected-access
    seen = []

    calls = {'n': 0}

    async def fake_dequeue(timeout=1.0):  # pylint: disable=unused-argument
        calls['n'] += 1
        if calls['n'] == 1:
            raise redis.exceptions.ConnectionError('valkey master restart')
        if calls['n'] == 2:
            seen.append(health.consecutive_errors)  # observed after the failure
            return ('send:uuid', {'content': 'after-error'})
        dispatcher._shutdown.set()  # pylint: disable=protected-access
        return None

    async def fake_dispatch(member, payload):  # pylint: disable=unused-argument
        return None

    dispatcher._work_queue.dequeue = fake_dequeue  # pylint: disable=protected-access
    dispatcher._dispatch_item = fake_dispatch  # pylint: disable=protected-access
    await asyncio.wait_for(dispatcher._worker_loop(), timeout=5.0)  # pylint: disable=protected-access

    assert seen == [1]  # the dequeue error was recorded
    assert health.consecutive_errors == 0  # and cleared by the successful dispatch
    assert health.is_healthy


@pytest.mark.asyncio
async def test_worker_loop_propagates_cancelled_error(mocker):
    '''
    CancelledError from within the loop must propagate (not be swallowed as a
    transient error) so graceful drain / shutdown still works.
    '''
    dispatcher = make_dispatcher()

    async def fake_dequeue(timeout=1.0):
        raise asyncio.CancelledError()

    mocker.patch.object(
        dispatcher._work_queue, 'dequeue',  # pylint: disable=protected-access
        new=AsyncMock(side_effect=fake_dequeue),
    )

    with pytest.raises(asyncio.CancelledError):
        await dispatcher._worker_loop()  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# A worker cancelled at shutdown puts its item back
# ---------------------------------------------------------------------------

async def _cancel_while_dispatching(dispatcher, member, payload):
    '''Run the real worker loop with one dequeued item whose dispatch is cancelled; returns once it has propagated.'''
    dispatcher._work_queue.dequeue = AsyncMock(return_value=(member, payload))  # pylint: disable=protected-access
    dispatcher._dispatch_item = AsyncMock(side_effect=asyncio.CancelledError())  # pylint: disable=protected-access
    dispatcher._work_queue.enqueue = AsyncMock()  # pylint: disable=protected-access
    dispatcher._work_queue.enqueue_unique = AsyncMock()  # pylint: disable=protected-access
    with pytest.raises(asyncio.CancelledError):
        await dispatcher._worker_loop()  # pylint: disable=protected-access


@pytest.mark.asyncio
@pytest.mark.parametrize('member,priority', [
    ('mutable:key', DispatchPriority.HIGH),
    ('remove:key', DispatchPriority.HIGH),
    ('update_channel:key', DispatchPriority.HIGH),
    ('delete:1:2', DispatchPriority.NORMAL),
    ('scheduled_delete:1:2:3', DispatchPriority.LOW),
])
async def test_a_cancelled_unique_item_goes_back_without_clobbering_a_newer_payload(member, priority):
    '''Items keyed on what they act on go back collapsing with any entry queued since, whose payload is newer.'''
    dispatcher = make_dispatcher()
    await _cancel_while_dispatching(dispatcher, member, {'k': 'v'})
    dispatcher._work_queue.enqueue_unique.assert_awaited_once_with(  # pylint: disable=protected-access
        member, {'k': 'v'}, priority, overwrite=False)
    dispatcher._work_queue.enqueue.assert_not_awaited()  # pylint: disable=protected-access


@pytest.mark.asyncio
@pytest.mark.parametrize('member,priority', [
    ('send:abc', DispatchPriority.NORMAL),
    ('fetch_history:abc', DispatchPriority.LOW),
    ('fetch_emojis:abc', DispatchPriority.LOW),
    ('guild_roles:abc', DispatchPriority.LOW),
])
async def test_a_cancelled_one_off_item_goes_back_as_its_own_entry(member, priority):
    '''A send or a fetch is its own entry (its member is a fresh id), so it goes back as one at its priority.'''
    dispatcher = make_dispatcher()
    await _cancel_while_dispatching(dispatcher, member, {'k': 'v'})
    dispatcher._work_queue.enqueue.assert_awaited_once_with(member, {'k': 'v'}, priority)  # pylint: disable=protected-access
    dispatcher._work_queue.enqueue_unique.assert_not_awaited()  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_a_cancelled_item_of_an_unknown_kind_is_logged_and_dropped(caplog):
    '''There is nowhere to put back what the loop does not know how to queue; it says so rather than guessing.'''
    dispatcher = make_dispatcher()
    with caplog.at_level('ERROR'):
        await _cancel_while_dispatching(dispatcher, 'mystery:1', {})
    assert 'unknown queue member mystery:1' in caplog.text
    dispatcher._work_queue.enqueue.assert_not_awaited()  # pylint: disable=protected-access
    dispatcher._work_queue.enqueue_unique.assert_not_awaited()  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_a_put_back_that_fails_is_logged_and_the_cancel_still_propagates(caplog):
    '''Shutdown is not held up by Redis being away: the loss is logged with the member, and the cancel goes on.'''
    dispatcher = make_dispatcher()
    dispatcher._work_queue.dequeue = AsyncMock(return_value=('send:abc', {}))  # pylint: disable=protected-access
    dispatcher._dispatch_item = AsyncMock(side_effect=asyncio.CancelledError())  # pylint: disable=protected-access
    dispatcher._work_queue.enqueue = AsyncMock(side_effect=redis.exceptions.ConnectionError('gone'))  # pylint: disable=protected-access
    with caplog.at_level('ERROR'), pytest.raises(asyncio.CancelledError):
        await dispatcher._worker_loop()  # pylint: disable=protected-access
    assert 'could not put send:abc back' in caplog.text


# ---------------------------------------------------------------------------
# Tombstone: prevent a trailing mutable from re-creating a removed bundle
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_remove_then_mutable_on_request_bundle_key_is_dropped(fake_context):
    '''After removing a request_bundle- bundle, a trailing mutable is dropped.

    Regression for the stranded "Media request queued for download" status
    message: on a cache hit the whole create->complete->remove lifecycle happens
    in ~465ms, so a stale mutable: work item can trail the remove: for the same
    key. Without the tombstone it re-creates the just-removed bundle and re-sends
    the message with no teardown behind it.
    '''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = 'request_bundle-abc123'
    dispatcher = make_dispatcher(channels=[channel])

    # Establish the bundle (create + send), then remove it.
    await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
        'key': key, 'guild_id': guild_id, 'content': ['queued'], 'channel_id': channel.id, 'sticky': False,
    })
    assert len(channel.messages) == 1
    await dispatcher._remove_mutable(key)  # pylint: disable=protected-access
    assert len(channel.messages) == 0
    assert await dispatcher._is_tombstoned(key)  # pylint: disable=protected-access

    # A stale mutable trailing the remove must be dropped: no message, no bundle.
    await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
        'key': key, 'guild_id': guild_id, 'content': ['queued'], 'channel_id': channel.id, 'sticky': False,
    })
    assert len(channel.messages) == 0
    assert await dispatcher._bundle_store.load(key) is None  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_remove_tombstones_even_when_store_empty(fake_context):
    '''_remove_mutable sets the tombstone even when it finds nothing in the store.

    The orphan case is remove-finds-nothing (the create had not persisted yet)
    then a trailing mutable creates, so the tombstone must be set regardless of
    whether a bundle existed.
    '''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = 'request_bundle-empty'
    dispatcher = make_dispatcher(channels=[channel])

    # Remove a key that was never in the store.
    await dispatcher._remove_mutable(key)  # pylint: disable=protected-access
    assert await dispatcher._is_tombstoned(key)  # pylint: disable=protected-access

    # A trailing mutable is still dropped.
    await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
        'key': key, 'guild_id': guild_id, 'content': ['queued'], 'channel_id': channel.id, 'sticky': False,
    })
    assert len(channel.messages) == 0


@pytest.mark.asyncio
async def test_tombstone_does_not_apply_to_play_order_key(fake_context):
    '''play_order- keys are NOT tombstoned: a mutable after a remove still creates/sends.

    The now-playing message is legitimately removed (empty-content update_mutable)
    and re-created on the next song; tombstoning it would suppress it.
    '''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'play_order-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
        'key': key, 'guild_id': guild_id, 'content': ['now playing v1'], 'channel_id': channel.id, 'sticky': False,
    })
    assert len(channel.messages) == 1
    await dispatcher._remove_mutable(key)  # pylint: disable=protected-access
    assert len(channel.messages) == 0
    assert not await dispatcher._is_tombstoned(key)  # pylint: disable=protected-access

    # Next song re-creates and re-sends — must NOT be dropped.
    await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
        'key': key, 'guild_id': guild_id, 'content': ['now playing v2'], 'channel_id': channel.id, 'sticky': False,
    })
    assert len(channel.messages) == 1
    assert channel.messages[0].content == 'now playing v2'


@pytest.mark.asyncio
async def test_expired_tombstone_no_longer_blocks(fake_context, mocker):
    '''An expired tombstone no longer blocks a mutable (and is pruned on read).'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = 'request_bundle-expired'
    dispatcher = make_dispatcher(channels=[channel])
    mocker.patch(
        'discord_dispatcher.workers.message_dispatcher._TOMBSTONE_TTL_SECONDS', 0.0,
    )

    await dispatcher._remove_mutable(key)  # pylint: disable=protected-access
    # TTL of 0 → already expired: _is_tombstoned returns False and drops the entry.
    assert not await dispatcher._is_tombstoned(key)  # pylint: disable=protected-access
    assert key not in dispatcher._tombstones  # pylint: disable=protected-access

    # A later mutable is allowed to create/send again.
    await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
        'key': key, 'guild_id': guild_id, 'content': ['reborn'], 'channel_id': channel.id, 'sticky': False,
    })
    assert len(channel.messages) == 1


@pytest.mark.asyncio
async def test_tombstone_prunes_expired_entries_when_over_threshold(mocker):
    '''_tombstone prunes expired entries once the dict grows past the threshold.'''
    dispatcher = make_dispatcher()
    mocker.patch(
        'discord_dispatcher.workers.message_dispatcher._TOMBSTONE_PRUNE_THRESHOLD', 2,
    )
    loop_time = asyncio.get_running_loop().time()
    # Seed two already-expired entries so the dict is at the threshold.
    dispatcher._tombstones['request_bundle-old1'] = loop_time - 10  # pylint: disable=protected-access
    dispatcher._tombstones['request_bundle-old2'] = loop_time - 10  # pylint: disable=protected-access

    # Adding a live entry pushes past the threshold and triggers the prune.
    await dispatcher._tombstone('request_bundle-new')  # pylint: disable=protected-access

    assert 'request_bundle-old1' not in dispatcher._tombstones  # pylint: disable=protected-access
    assert 'request_bundle-old2' not in dispatcher._tombstones  # pylint: disable=protected-access
    assert 'request_bundle-new' in dispatcher._tombstones  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_dropping_tombstoned_mutable_logs_info(fake_context, caplog):
    '''Dropping a mutable due to a tombstone logs at INFO (alertable in Loki).'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = 'request_bundle-log'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher._remove_mutable(key)  # pylint: disable=protected-access

    with caplog.at_level('INFO', logger='main'):
        await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
            'key': key, 'guild_id': guild_id, 'content': ['queued'], 'channel_id': channel.id, 'sticky': False,
        })
    assert any('tombstoned' in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_process_mutable_logs_create_vs_update(fake_context, caplog):
    '''_process_mutable logs "creating NEW" then "updating existing" at DEBUG.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'play_order-{guild_id}'
    dispatcher = make_dispatcher(channels=[channel])

    with caplog.at_level('DEBUG', logger='main'):
        await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
            'key': key, 'guild_id': guild_id, 'content': ['v1'], 'channel_id': channel.id, 'sticky': False,
        })
        await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
            'key': key, 'guild_id': guild_id, 'content': ['v2'], 'channel_id': channel.id, 'sticky': False,
        })
    messages = [r.getMessage() for r in caplog.records]
    assert any('creating NEW bundle' in m for m in messages)
    assert any('updating existing bundle' in m for m in messages)


@pytest.mark.asyncio
async def test_remove_mutable_logs_outcome(fake_context, caplog):
    '''_remove_mutable logs found_bundle / had_message_id / deleted / tombstoned at DEBUG.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = 'request_bundle-outcome'
    dispatcher = make_dispatcher(channels=[channel])

    await dispatcher._process_mutable(key, {  # pylint: disable=protected-access
        'key': key, 'guild_id': guild_id, 'content': ['queued'], 'channel_id': channel.id, 'sticky': False,
    })

    with caplog.at_level('DEBUG', logger='main'):
        await dispatcher._remove_mutable(key)  # pylint: disable=protected-access
    outcome = [r.getMessage() for r in caplog.records if 'remove_mutable outcome' in r.getMessage()]
    assert outcome
    assert 'found_bundle=True' in outcome[0]
    assert 'had_message_id=True' in outcome[0]
    assert 'tombstoned=True' in outcome[0]


# ---------------------------------------------------------------------------
# Delayed deletes (delete_after) are owned by the dispatcher, not discord.py
# ---------------------------------------------------------------------------

class FakeClock:
    '''Movable "now" for AsyncioDeleteSchedule so a test can pass the due time without sleeping.'''

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def make_scheduled_dispatcher(channel, clock=None, schedule=None):
    '''A dispatcher on a movable clock; several can share one `schedule` to act as separate pods.'''
    clock = clock or FakeClock()
    schedule = schedule or AsyncioDeleteSchedule(clock=clock)
    return make_dispatcher(channels=[channel], delete_schedule=schedule), schedule, clock


@pytest.mark.asyncio
async def test_send_with_delete_after_is_scheduled_not_handed_to_discord(fake_context, mocker):
    '''A plain send keeps discord.py out of the delete: no delete_after kwarg, a schedule entry instead.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    send = mocker.spy(channel, 'send')
    dispatcher, schedule, _clock = make_scheduled_dispatcher(channel)

    await dispatcher.start()
    dispatcher.send_message(guild_id, channel.id, 'bye', delete_after=300)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert 'delete_after' not in send.call_args.kwargs
    assert schedule.pending() == {delete_member(guild_id, channel.id, channel.messages[0].id)}


@pytest.mark.asyncio
async def test_send_without_delete_after_schedules_nothing(fake_context):
    '''A send with no delete_after leaves the schedule empty.'''
    channel = fake_context['channel']
    dispatcher, schedule, _clock = make_scheduled_dispatcher(channel)

    await dispatcher.start()
    dispatcher.send_message(fake_context['guild'].id, channel.id, 'stays')
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert schedule.pending() == set()


@pytest.mark.asyncio
async def test_send_swallowed_404_schedules_nothing(fake_context):
    '''allow_404 sends that come back False (no message) have nothing to schedule.'''
    channel = fake_context['channel']
    dispatcher, schedule, _clock = make_scheduled_dispatcher(channel)
    channel.send = AsyncMock(side_effect=NotFound(FakeResponse(), 'gone'))

    await dispatcher._process_send({  # pylint: disable=protected-access
        'guild_id': fake_context['guild'].id, 'channel_id': channel.id, 'content': 'x',
        'delete_after': 5, 'allow_404': True,
    })

    assert schedule.pending() == set()


@pytest.mark.asyncio
async def test_ephemeral_bundle_messages_are_scheduled(fake_context, mocker):
    '''A bundle sent with delete_after has every message scheduled, even though the bundle itself is dropped.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    send = mocker.spy(channel, 'send')
    dispatcher, schedule, _clock = make_scheduled_dispatcher(channel)

    await dispatcher.start()
    dispatcher.update_mutable(f'ephemeral-{guild_id}', guild_id, ['one', 'two'], channel.id,
                              sticky=False, delete_after=300)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert all('delete_after' not in call.kwargs for call in send.call_args_list)
    assert schedule.pending() == {delete_member(guild_id, channel.id, m.id) for m in channel.messages}
    assert len(schedule.pending()) == 2


@pytest.mark.asyncio
async def test_edit_with_delete_after_is_scheduled_not_handed_to_discord(fake_context):
    '''The final "Completed" edit of a live bundle schedules the delete instead of passing delete_after.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    key = f'bundle-{guild_id}'
    dispatcher, schedule, _clock = make_scheduled_dispatcher(channel)

    await dispatcher.start()
    dispatcher.update_mutable(key, guild_id, ['working'], channel.id, sticky=False)
    await drain_dispatcher(dispatcher)
    message = channel.messages[0]
    assert schedule.pending() == set()

    message.edit = AsyncMock(wraps=message.edit)
    dispatcher.update_mutable(key, guild_id, ['done'], channel.id, sticky=False, delete_after=300)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    message.edit.assert_awaited_once_with(content='done')
    assert schedule.pending() == {delete_member(guild_id, channel.id, message.id)}


@pytest.mark.asyncio
async def test_pending_delete_survives_dispatcher_replacement(fake_context):
    '''The #1115 scenario: the pod that posted is gone before the due time, another pod still deletes it.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    old_pod, schedule, clock = make_scheduled_dispatcher(channel)

    await old_pod.start()
    old_pod.send_message(guild_id, channel.id, 'Completed 20/20', delete_after=300)
    await drain_dispatcher(old_pod)
    await old_pod.stop()
    message = channel.messages[0]

    new_pod, _schedule, _clock = make_scheduled_dispatcher(channel, clock=clock, schedule=schedule)
    clock.now += 299
    await sweep_deletes(new_pod)
    assert message.deleted is False

    clock.now += 2
    await sweep_deletes(new_pod)
    assert message.deleted is True
    assert schedule.pending() == set()


@pytest.mark.asyncio
async def test_two_pods_sweeping_delete_a_due_message_once(fake_context):
    '''Two dispatcher pods sweeping the same due entry perform one delete between them.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    message = FakeMessage(channel=channel)
    channel.messages = [message]
    pod_a, schedule, clock = make_scheduled_dispatcher(channel)
    pod_b, _schedule, _clock = make_scheduled_dispatcher(channel, clock=clock, schedule=schedule)
    await schedule.schedule(guild_id, channel.id, message.id, 10)
    clock.now += 11
    message.delete = AsyncMock()

    await asyncio.gather(sweep_deletes(pod_a), sweep_deletes(pod_b))

    message.delete.assert_awaited_once()


@pytest.mark.asyncio
async def test_already_deleted_message_counts_as_success(fake_context):
    '''A 404 on the scheduled delete completes the entry; it is not retried.'''
    channel = fake_context['channel']
    dispatcher, schedule, clock = make_scheduled_dispatcher(channel)
    channel.get_partial_message = MagicMock(
        return_value=MagicMock(delete=AsyncMock(side_effect=NotFound(FakeResponse(), 'unknown message'))))
    await schedule.schedule(1, channel.id, 3, 0)
    clock.now += 1

    await sweep_deletes(dispatcher)

    assert schedule.pending() == set()


@pytest.mark.asyncio
@pytest.mark.parametrize('error,expected', [(None, StatusCode.OK), (Forbidden(FakeResponse(), 'missing perms'), StatusCode.ERROR),
                                            (NotFound(FakeResponse(), 'unknown message'), StatusCode.OK)],
                         ids=['deleted', 'forbidden', 'already-gone'])
async def test_a_scheduled_delete_is_a_consumer_span_that_is_error_when_it_failed(mocker, fake_context, error, expected):
    '''The sweeper claims each due delete from the schedule, one span per entry. A failed attempt is ERROR; a
    message that is already gone is the delete having happened.'''
    exporter = record_spans(mocker)
    channel = fake_context['channel']
    dispatcher, schedule, clock = make_scheduled_dispatcher(channel)
    channel.get_partial_message = MagicMock(return_value=MagicMock(delete=AsyncMock(side_effect=error)))
    await schedule.schedule(1, channel.id, 3, 0)
    clock.now += 1
    await sweep_deletes(dispatcher)
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'message_dispatcher.scheduled_delete']
    assert span.kind is SpanKind.CONSUMER
    assert span.attributes['queue'] == 'delete_schedule'
    assert span.status.status_code is expected


@pytest.mark.asyncio
async def test_failed_delete_is_retried_after_lease_then_given_up(fake_context, caplog):
    '''A delete that keeps failing (403) is left leased for retry, then dropped and logged at the cap.'''
    channel = fake_context['channel']
    dispatcher, schedule, clock = make_scheduled_dispatcher(channel)
    channel.get_partial_message = MagicMock(
        return_value=MagicMock(delete=AsyncMock(side_effect=Forbidden(FakeResponse(), 'missing perms'))))
    await schedule.schedule(1, channel.id, 3, 0)

    for _attempt in range(4):
        clock.now += 1000
        await sweep_deletes(dispatcher)
        assert schedule.pending() == {delete_member(1, channel.id, 3)}

    clock.now += 1000
    with caplog.at_level('ERROR'):
        await sweep_deletes(dispatcher)

    assert schedule.pending() == set()
    assert 'giving up on scheduled delete of message 3' in caplog.text


@pytest.mark.asyncio
async def test_server_error_survives_retry_helper_and_stays_scheduled(fake_context, mocker):
    '''A 5xx that outlasts the retry helper's own retries leaves the entry for the next claim.'''
    channel = fake_context['channel']
    dispatcher, schedule, clock = make_scheduled_dispatcher(channel)
    mocker.patch('discord_core.utils.retry.async_sleep', new=AsyncMock())
    channel.get_partial_message = MagicMock(
        return_value=MagicMock(delete=AsyncMock(side_effect=DiscordServerError(FakeResponse(), 'boom'))))
    await schedule.schedule(1, channel.id, 3, 0)
    clock.now += 1

    await sweep_deletes(dispatcher)

    assert schedule.pending() == {delete_member(1, channel.id, 3)}


@pytest.mark.asyncio
async def test_entry_claimed_past_the_cap_is_dropped_without_a_delete(fake_context, caplog):
    '''Claimers that keep dying mid-delete cannot loop an entry forever.'''
    channel = fake_context['channel']
    dispatcher, schedule, _clock = make_scheduled_dispatcher(channel)
    channel.get_partial_message = MagicMock()
    await schedule.schedule(1, channel.id, 3, 0)

    with caplog.at_level('ERROR'):
        await dispatcher._perform_scheduled_delete(  # pylint: disable=protected-access
            PendingDelete(1, channel.id, 3, attempts=6))

    channel.get_partial_message.assert_not_called()
    assert schedule.pending() == set()
    assert 'after 5 claims' in caplog.text


@pytest.mark.asyncio
async def test_explicit_delete_cancels_the_pending_delete(fake_context):
    '''Deleting a message by hand drops its scheduled delete so it is not retried later.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    message = FakeMessage(channel=channel)
    channel.messages = [message]
    dispatcher, schedule, _clock = make_scheduled_dispatcher(channel)
    await schedule.schedule(guild_id, channel.id, message.id, 300)

    await dispatcher.start()
    dispatcher.delete_message(guild_id, channel.id, message.id)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()

    assert message.deleted is True
    assert schedule.pending() == set()


@pytest.mark.asyncio
async def test_schedule_and_cancel_errors_are_swallowed(mocker):
    '''A Redis error recording or cancelling a delete is logged, not raised into the worker.'''
    dispatcher = make_dispatcher()
    mocker.patch.object(dispatcher._delete_schedule, 'schedule', side_effect=Exception('redis down'))  # pylint: disable=protected-access
    mocker.patch.object(dispatcher._delete_schedule, 'cancel', side_effect=Exception('redis down'))  # pylint: disable=protected-access
    await dispatcher._schedule_delete(1, 2, 3, 10)  # pylint: disable=protected-access
    await dispatcher._cancel_scheduled_delete(1, 2, 3)  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_sweeper_loop_runs_deletes_and_stops_with_dispatcher(fake_context, mocker):
    '''start() launches the sweeper, which deletes due messages on its own; stop() ends it.'''
    channel = fake_context['channel']
    message = FakeMessage(channel=channel)
    channel.messages = [message]
    mocker.patch('discord_dispatcher.workers.message_dispatcher._DELETE_SWEEP_INTERVAL_SECONDS', 0.01)
    dispatcher, schedule, clock = make_scheduled_dispatcher(channel)
    await schedule.schedule(fake_context['guild'].id, channel.id, message.id, 5)

    await dispatcher.start()
    await asyncio.sleep(0.05)
    assert message.deleted is False
    clock.now += 6
    await asyncio.sleep(0.05)
    assert message.deleted is True

    sweeper = dispatcher._delete_sweeper_task  # pylint: disable=protected-access
    await dispatcher.stop()
    assert sweeper.done()
    assert dispatcher._delete_sweeper_task is None  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_sweeper_loop_backs_off_and_continues_after_an_error(mocker, caplog):
    '''A transient failure (e.g. Redis blip) is logged and the sweeper keeps going.'''
    mocker.patch('discord_dispatcher.workers.message_dispatcher._WORKER_ERROR_BACKOFF_SECONDS', 0.01)
    dispatcher = make_dispatcher()
    sweep = mocker.patch.object(dispatcher, '_sweep_due_deletes',
                                side_effect=[Exception('redis down'), None, None])

    with caplog.at_level('ERROR'):
        await dispatcher.start()
        await asyncio.sleep(0.05)
        await dispatcher.stop()

    assert sweep.await_count >= 2
    assert 'delete sweeper error' in caplog.text


@pytest.mark.asyncio
async def test_delete_after_is_logged_on_enqueue(fake_context, caplog):
    '''The enqueue debug lines carry delete_after so a missed delete is provable from logs.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    dispatcher, _schedule, _clock = make_scheduled_dispatcher(channel)

    with caplog.at_level('DEBUG'):
        dispatcher.update_mutable('k', guild_id, ['x'], channel.id, delete_after=42)
        dispatcher.send_message(guild_id, channel.id, 'x', delete_after=43)
        await asyncio.sleep(0)

    assert 'delete_after=42' in caplog.text
    assert 'delete_after=43' in caplog.text


# ---------------------------------------------------------------------------
# The delete_messages loop (#1351) starts and stops with the dispatcher
# ---------------------------------------------------------------------------

class _OpenLock(ScanLock):
    async def acquire(self, ttl_seconds: float) -> bool:
        return True


def make_delete_messages_dispatcher(channel, lock=None):
    bot = fake_bot_yielder(channels=[channel])()
    config = DeleteMessagesConfig(loop_sleep_interval=0.01, discord_channels=[
        {'server_id': channel.guild.id, 'channel_id': channel.id, 'delete_after': 1}])
    schedule = AsyncioDeleteSchedule()
    dispatcher = MessageDispatcher(bot, {}, AsyncioBundleStore(), AsyncioWorkQueue(idle_wait=0.02), schedule,
                                   delete_messages=config, delete_messages_lock=lock or _OpenLock())
    return dispatcher, schedule


def test_no_delete_messages_loop_without_config():
    assert make_dispatcher()._delete_messages_loop is None  # pylint: disable=protected-access


def test_delete_messages_config_needs_a_lock():
    config = DeleteMessagesConfig(discord_channels=[])
    with pytest.raises(CogMissingRequiredArg):
        MessageDispatcher(fake_bot_yielder()(), {}, AsyncioBundleStore(), AsyncioWorkQueue(), AsyncioDeleteSchedule(),
                          delete_messages=config)


@pytest.mark.asyncio
async def test_delete_messages_loop_schedules_old_messages_while_running():
    channel = FakeChannel(id=77)
    old = FakeMessage(channel=channel, created_at=datetime(2024, 1, 1, tzinfo=timezone.utc))
    channel.messages = [old]
    dispatcher, schedule = make_delete_messages_dispatcher(channel)
    assert isinstance(dispatcher._delete_messages_loop, DeleteMessagesLoop)  # pylint: disable=protected-access

    await dispatcher.start()
    for _ in range(100):
        if schedule.pending():
            break
        await asyncio.sleep(0.01)
    await dispatcher.stop()

    assert delete_member(channel.guild.id, channel.id, old.id) in schedule.pending()


@pytest.mark.asyncio
async def test_stop_cancels_the_delete_messages_loop():
    channel = FakeChannel(id=77)
    dispatcher, _schedule = make_delete_messages_dispatcher(channel)
    await dispatcher.start()
    task = dispatcher._delete_messages_task  # pylint: disable=protected-access
    assert task is not None and not task.done()

    await dispatcher.stop()

    assert task.cancelled()
    assert dispatcher._delete_messages_task is None  # pylint: disable=protected-access


@pytest.mark.asyncio
@pytest.mark.parametrize('fails', [False, True], ids=['written', 'dropped'])
async def test_an_enqueue_is_a_producer_span_of_its_own_that_is_error_when_the_item_is_dropped(mocker, fails):
    '''The request has answered 202 and ended by the time the write runs, so a failed write shows nowhere but a
    log line unless the write is a span: a root, linked to the request, and ERROR when it failed.'''
    exporter = record_spans(mocker)
    mocker.patch('discord_dispatcher.workers.message_dispatcher.capture_span_context',
                 return_value={'trace_id': 0x0AF7651916CD43DD8448EB211C80319C, 'span_id': 0xB7AD6B7169203331,
                               'trace_flags': 1})
    dispatcher = make_dispatcher()
    dispatcher.logger = mocker.MagicMock()

    async def _write():
        if fails:
            raise ConnectionError('Too many connections')

    dispatcher._spawn_enqueue(_write())  # pylint: disable=protected-access
    await dispatcher._flush_enqueue_tasks()  # pylint: disable=protected-access
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'message_dispatcher.enqueue']
    assert span.kind is SpanKind.PRODUCER
    assert span.parent is None
    assert span.attributes['queue'] == 'dispatch'
    assert [link.context.span_id for link in span.links] == [0xB7AD6B7169203331]
    assert (span.status.status_code is StatusCode.ERROR) is fails


# ---------------------------------------------------------------------------
# One queue per guild, one worker at a time
# ---------------------------------------------------------------------------

class UnavailableResponse(FakeResponse):
    '''What Discord's edge answers during an outage: a 503, which is a fault, unlike FakeResponse's 404.'''

    def __init__(self):
        super().__init__()
        self.status = 503
        self.reason = 'Service Unavailable'


class TrackedChannel(FakeChannel):
    '''A channel whose sends record how many are in flight for its guild, and in what order they started.'''

    def __init__(self, tracker, guild, hold=0.03):
        super().__init__(guild=guild)
        self.tracker = tracker
        self.hold = hold

    async def send(self, content=None, message_content=None, **kwargs):
        in_flight = self.tracker['in_flight'].get(self.guild.id, 0) + 1
        self.tracker['in_flight'][self.guild.id] = in_flight
        self.tracker['peak'][self.guild.id] = max(self.tracker['peak'].get(self.guild.id, 0), in_flight)
        self.tracker['started'].append(content)
        try:
            await asyncio.sleep(self.hold)
            return await super().send(content=content, message_content=message_content, **kwargs)
        finally:
            self.tracker['in_flight'][self.guild.id] -= 1


def make_tracker():
    return {'in_flight': {}, 'peak': {}, 'started': []}


def make_redis_dispatcher(channels, workers=4, delete_schedule=None):
    '''A dispatcher on the real per-guild Redis queue (over fakeredis), as the pod runs it.'''
    bot = fake_bot_yielder(channels=channels)()
    queue = RedisWorkQueue(RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True)),
                           shard_id=0, process_id='test-pod')
    return MessageDispatcher(bot, {'general': {'dispatch_worker_count': workers}}, AsyncioBundleStore(), queue,
                             delete_schedule or AsyncioDeleteSchedule())


async def wait_until(condition, timeout=5.0):
    '''Poll until condition() is true.'''
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError('condition not met in time')
        await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_a_guilds_requests_never_overlap_and_keep_their_order_while_other_guilds_run_alongside():
    '''Four workers: a guild has one request in flight, in the order sent, and another guild is not held behind it.'''
    tracker = make_tracker()
    guild_a, guild_b = FakeGuild(), FakeGuild()
    channel_a, channel_b = TrackedChannel(tracker, guild_a), TrackedChannel(tracker, guild_b)
    dispatcher = make_redis_dispatcher([channel_a, channel_b])
    await dispatcher.start()
    for number in range(4):
        dispatcher.send_message(guild_a.id, channel_a.id, f'a{number}')
        await asyncio.sleep(0.01)  # a queue's order is by the millisecond it was queued in
    dispatcher.send_message(guild_b.id, channel_b.id, 'b0')
    await wait_until(lambda: len(channel_a.messages) == 4 and len(channel_b.messages) == 1)
    await dispatcher.stop()

    assert tracker['peak'][guild_a.id] == 1
    assert [m.content for m in channel_a.messages] == ['a0', 'a1', 'a2', 'a3']
    assert tracker['started'].index('b0') < tracker['started'].index('a3')


@pytest.mark.asyncio
async def test_a_retry_holds_the_guild_so_its_next_request_waits_behind_it(fake_context, mocker):
    '''A fetch that is backing off keeps its guild: the send queued after it does not jump in.'''
    async def backoff(_seconds):
        await asyncio.sleep(0.05)  # a real pause, so another worker has the chance to jump the queue

    mocker.patch('discord_core.utils.retry.async_sleep', new=backoff)
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    order = []

    async def flaky_fetch_channel(_channel_id):
        order.append('fetch')
        if order.count('fetch') == 1:
            raise DiscordServerError(UnavailableResponse(), 'upstream connect error')
        return channel

    real_send = channel.send

    async def recording_send(*args, **kwargs):
        order.append('send')
        return await real_send(*args, **kwargs)

    channel.send = recording_send
    dispatcher = make_redis_dispatcher([channel])
    dispatcher.bot.fetch_channel = flaky_fetch_channel
    await dispatcher.start()
    await dispatcher.enqueue_fetch_history('req', guild_id, channel.id, 10, None, None, True)
    dispatcher.send_message(guild_id, channel.id, 'after')
    await wait_until(lambda: 'send' in order)
    await dispatcher.stop()

    assert order == ['fetch', 'fetch', 'send']


@pytest.mark.asyncio
async def test_a_failing_item_does_not_hold_its_guild(fake_context, mocker):
    '''An item that raises hands its guild back, so the guild's next request is still served.'''
    mocker.patch('discord_dispatcher.workers.message_dispatcher._WORKER_ERROR_BACKOFF_SECONDS', 0.01)
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    real_send = channel.send
    calls = {'send': 0}

    async def flaky_send(*args, **kwargs):
        calls['send'] += 1
        if calls['send'] == 1:
            raise RuntimeError('boom')
        return await real_send(*args, **kwargs)

    channel.send = flaky_send
    dispatcher = make_redis_dispatcher([channel], workers=1)
    await dispatcher.start()
    dispatcher.send_message(guild_id, channel.id, 'first')
    await asyncio.sleep(0.01)  # a queue's order is by the millisecond it was queued in
    dispatcher.send_message(guild_id, channel.id, 'second')
    await wait_until(lambda: [m.content for m in channel.messages] == ['second'])
    await dispatcher.stop()


@pytest.mark.asyncio
async def test_a_worker_cancelled_at_shutdown_puts_its_item_back_and_hands_its_guild_back(fake_context, mocker):
    '''The item goes back in its guild's queue, and the guild is ready for the next start.'''
    mocker.patch('discord_dispatcher.workers.message_dispatcher._DRAIN_TIMEOUT_SECONDS', 0.05)
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    started = asyncio.Event()

    async def stuck_send(*_args, **_kwargs):
        started.set()
        await asyncio.sleep(60)

    channel.send = stuck_send
    dispatcher = make_redis_dispatcher([channel], workers=1)
    await dispatcher.start()
    dispatcher.send_message(guild_id, channel.id, 'stuck')
    await started.wait()
    await dispatcher.stop()

    client = dispatcher._work_queue._manager.client  # pylint: disable=protected-access
    assert await client.zcard(f'discord_bot:dispatch:lane:0:{guild_id}') == 1
    assert await client.zrange('discord_bot:dispatch:ready:0', 0, -1) == [str(guild_id)]
    assert await client.exists(f'discord_bot:dispatch:serving:0:{guild_id}') == 0


@pytest.mark.asyncio
async def test_start_and_the_worker_loop_put_back_stranded_work(fake_context, caplog, mocker):
    '''Stranded work is put back at start, then at most once an interval however many workers poll.'''
    dispatcher = make_dispatcher(channels=[fake_context['channel']])
    recover = mocker.patch.object(dispatcher._work_queue, 'recover',  # pylint: disable=protected-access
                                  new=AsyncMock(side_effect=[2, 0, 0]))
    with caplog.at_level('WARNING'):
        await dispatcher.start()
        await asyncio.sleep(0.1)
        await dispatcher.stop()
    assert recover.await_count == 1
    assert 'put back 2 stranded queue entries' in caplog.text

    mocker.patch('discord_dispatcher.workers.message_dispatcher._RECOVER_INTERVAL_SECONDS', 0.0)
    dispatcher._next_recover = 0.0  # pylint: disable=protected-access
    await dispatcher._recover_work_if_due()  # pylint: disable=protected-access
    await dispatcher._recover_work_if_due()  # pylint: disable=protected-access
    assert recover.await_count == 3


@pytest.mark.asyncio
@pytest.mark.parametrize('failures,expected', [(1, StatusCode.OK), (99, StatusCode.ERROR)], ids=['recovered', 'gave-up'])
async def test_a_fetch_that_fails_with_a_5xx_is_retried_and_only_the_last_failure_is_an_error(
        fake_context, mocker, failures, expected):
    '''A fetch that succeeds on a retry is not a failure; one that never does is, and says so in its result.'''
    mocker.patch('discord_core.utils.retry.async_sleep', new=AsyncMock())
    exporter = record_spans(mocker)
    channel = fake_context['channel']
    calls = {'fetch': 0}

    async def flaky_fetch_channel(_channel_id):
        calls['fetch'] += 1
        if calls['fetch'] <= failures:
            raise DiscordServerError(UnavailableResponse(), 'upstream connect error')
        return channel

    dispatcher = make_dispatcher(channels=[channel])
    dispatcher.bot.fetch_channel = flaky_fetch_channel
    await dispatcher.start()
    await dispatcher.enqueue_fetch_history('req', fake_context['guild'].id, channel.id, 10, None, None, True)
    result = await stored_result(dispatcher, 'req')
    await dispatcher.stop()

    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'message_dispatcher.fetch_history']
    assert span.status.status_code is expected
    assert ('error' in result) is (expected is StatusCode.ERROR)


@pytest.mark.asyncio
async def test_emoji_fetches_and_guild_role_calls_are_retried_on_a_5xx(fake_context, mocker):
    '''The other fetches ride out a 5xx the same way.'''
    mocker.patch('discord_core.utils.retry.async_sleep', new=AsyncMock())
    guild = fake_context['guild']
    calls = {'emojis': 0}

    async def flaky_fetch_guild(_guild_id):
        calls['emojis'] += 1
        if calls['emojis'] == 1:
            raise DiscordServerError(UnavailableResponse(), 'envoy overloaded')
        return MagicMock(fetch_emojis=AsyncMock(return_value=[]))

    dispatcher = make_dispatcher()
    dispatcher.bot.fetch_guild = flaky_fetch_guild
    guild_calls = {'run': 0}

    async def flaky_run(_kind, _params):
        guild_calls['run'] += 1
        if guild_calls['run'] == 1:
            raise DiscordServerError(UnavailableResponse(), 'envoy overloaded')
        return {'ok': True}

    dispatcher._guild_roles.run = flaky_run  # pylint: disable=protected-access
    await dispatcher.start()
    await dispatcher.enqueue_fetch_emojis('emoji-req', guild.id, 3)
    await dispatcher.enqueue_guild_roles_call('roles-req', 'fetch_roles', {'guild_id': guild.id})
    emojis = await stored_result(dispatcher, 'emoji-req')
    roles = await stored_result(dispatcher, 'roles-req')
    await dispatcher.stop()

    assert 'error' not in emojis
    assert calls['emojis'] == 2
    assert roles == {'ok': True}
    assert guild_calls['run'] == 2


@pytest.mark.asyncio
async def test_a_delete_is_retried_on_a_5xx_and_a_404_is_still_not_retried(fake_context, mocker):
    '''A plain delete rides out a 5xx; one whose message is gone is done, not retried.'''
    mocker.patch('discord_core.utils.retry.async_sleep', new=AsyncMock())
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    attempts = {'delete': 0}

    def partial_message(message_id):
        async def delete():
            attempts['delete'] += 1
            if message_id == 1 and attempts['delete'] == 1:
                raise DiscordServerError(UnavailableResponse(), 'upstream connect error')
            if message_id == 2:
                raise NotFound(FakeResponse(), 'gone')
        return MagicMock(delete=delete)

    channel.get_partial_message = partial_message
    dispatcher = make_dispatcher(channels=[channel])
    await dispatcher.start()
    dispatcher.delete_message(guild_id, channel.id, 1)
    await drain_dispatcher(dispatcher)
    assert attempts['delete'] == 2
    dispatcher.delete_message(guild_id, channel.id, 2)
    await drain_dispatcher(dispatcher)
    await dispatcher.stop()
    assert attempts['delete'] == 3


# ---------------------------------------------------------------------------
# Every path to Discord is a queued item
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_the_sweeper_queues_a_due_delete_in_its_guilds_queue_and_makes_no_call_itself(fake_context):
    '''A claimed delete waits its turn as a queue item; nothing is deleted until a worker runs it.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    message = FakeMessage(channel=channel)
    message.delete = AsyncMock()
    channel.messages = [message]
    dispatcher, schedule, clock = make_scheduled_dispatcher(channel)
    await schedule.schedule(guild_id, channel.id, message.id, 0)
    clock.now += 1

    await dispatcher._sweep_due_deletes()  # pylint: disable=protected-access

    message.delete.assert_not_awaited()
    member, payload = await dispatcher._work_queue.dequeue(timeout=0.1)  # pylint: disable=protected-access
    assert member == f'scheduled_delete:{delete_member(guild_id, channel.id, message.id)}'
    assert payload == {'guild_id': guild_id, 'channel_id': channel.id, 'message_id': message.id, 'attempts': 1}


@pytest.mark.asyncio
async def test_a_delete_still_queued_when_its_lease_runs_out_is_queued_once_and_not_counted_as_failing(fake_context):
    '''Waiting in a backlog is not failing: the entry is claimed again but queued once, with its first attempt count.'''
    channel = fake_context['channel']
    dispatcher, schedule, clock = make_scheduled_dispatcher(channel)
    await schedule.schedule(1, channel.id, 3, 0)
    for _ in range(3):
        clock.now += 1000
        await dispatcher._sweep_due_deletes()  # pylint: disable=protected-access

    queue = dispatcher._work_queue  # pylint: disable=protected-access
    _member, payload = await queue.dequeue(timeout=0.1)
    assert payload['attempts'] == 1
    assert await queue.dequeue(timeout=0.05) is None


@pytest.mark.asyncio
async def test_a_scheduled_delete_waits_behind_its_guilds_other_requests(fake_context):
    '''On the real queue: a due delete and a send for one guild never run together.'''
    tracker = make_tracker()
    guild = fake_context['guild']
    channel = TrackedChannel(tracker, guild)
    message = FakeMessage(channel=channel)
    channel.messages = [message]
    peak = {'now': 0, 'max': 0}

    async def slow_delete():
        peak['now'] += tracker['in_flight'].get(guild.id, 0) + 1
        peak['max'] = max(peak['max'], peak['now'])
        await asyncio.sleep(0.03)
        peak['now'] = 0

    channel.get_partial_message = MagicMock(return_value=MagicMock(delete=slow_delete))
    dispatcher, schedule, clock = make_scheduled_dispatcher(channel)
    dispatcher = make_redis_dispatcher([channel], delete_schedule=schedule)
    await schedule.schedule(guild.id, channel.id, message.id, 0)
    clock.now += 1
    await dispatcher.start()
    dispatcher.send_message(guild.id, channel.id, 'hello')
    await wait_until(lambda: len(channel.messages) == 2 and not schedule.pending())
    await dispatcher.stop()

    assert peak['max'] == 1


@pytest.mark.asyncio
async def test_the_delete_scan_fetches_history_through_the_queue(fake_context):
    '''The scan queues its fetch and reads the result a worker stores; it calls Discord itself not at all.'''
    channel = fake_context['channel']
    guild_id = fake_context['guild'].id
    message = FakeMessage(channel=channel)
    channel.messages = [message]
    dispatcher = make_redis_dispatcher([channel], workers=1)
    await dispatcher.start()
    result = await dispatcher._fetch_history_queued(  # pylint: disable=protected-access
        {'guild_id': guild_id, 'channel_id': channel.id, 'limit': 10, 'oldest_first': True})
    await dispatcher.stop()

    assert [m['id'] for m in result['messages']] == [message.id]


@pytest.mark.asyncio
async def test_a_failed_history_fetch_from_the_scan_raises_its_error(fake_context, mocker):
    '''A fetch that fails is stored as an error result, which the scan raises as its own failure for that channel.'''
    mocker.patch('discord_core.utils.retry.async_sleep', new=AsyncMock())
    channel = fake_context['channel']

    async def bad_fetch_channel(_channel_id):
        raise Forbidden(FakeResponse(), 'missing access')

    dispatcher = make_redis_dispatcher([channel], workers=1)
    dispatcher.bot.fetch_channel = bad_fetch_channel
    await dispatcher.start()
    with pytest.raises(RuntimeError, match='missing access'):
        await dispatcher._fetch_history_queued(  # pylint: disable=protected-access
            {'guild_id': fake_context['guild'].id, 'channel_id': channel.id, 'limit': 10})
    await dispatcher.stop()


@pytest.mark.asyncio
async def test_a_history_fetch_nobody_serves_times_out(fake_context, mocker):
    '''With no worker running the scan gives up on the channel instead of waiting for ever.'''
    mocker.patch('discord_dispatcher.workers.message_dispatcher._HISTORY_WAIT_SECONDS', 0.05)
    mocker.patch('discord_dispatcher.workers.message_dispatcher._HISTORY_POLL_SECONDS', 0.01)
    dispatcher = make_dispatcher(channels=[fake_context['channel']])
    with pytest.raises(TimeoutError, match='was not served'):
        await dispatcher._fetch_history_queued(  # pylint: disable=protected-access
            {'guild_id': 1, 'channel_id': fake_context['channel'].id, 'limit': 10})


@pytest.mark.asyncio
async def test_a_removal_joins_the_queue_of_the_guild_the_bundle_was_last_updated_for(fake_context):
    '''Even before the bundle is stored (its update still queued), the removal lands behind that update.'''
    guild_id = fake_context['guild'].id
    dispatcher = make_dispatcher()
    dispatcher.update_mutable('play_order-1', guild_id, ['now playing'], fake_context['channel'].id)
    dispatcher.remove_mutable('play_order-1')
    await asyncio.sleep(0.05)

    queue = dispatcher._work_queue  # pylint: disable=protected-access
    items = [await queue.dequeue(timeout=0.1), await queue.dequeue(timeout=0.1)]
    assert [(member, payload.get('guild_id')) for member, payload in items] == [
        ('mutable:play_order-1', guild_id), ('remove:play_order-1', guild_id)]


@pytest.mark.asyncio
async def test_a_removal_uses_the_stored_bundles_guild_after_a_restart(fake_context):
    '''A pod that did not see the update (it restarted since) finds the guild in the stored bundle.'''
    guild_id = fake_context['guild'].id
    dispatcher = make_dispatcher()
    bundle = MessageMutableBundle(guild_id=guild_id, channel_id=fake_context['channel'].id, sticky_messages=True)
    await dispatcher._bundle_store.save('request_bundle-1', bundle.to_dict())  # pylint: disable=protected-access

    await dispatcher._enqueue_remove('request_bundle-1')  # pylint: disable=protected-access

    assert await dispatcher._work_queue.dequeue(timeout=0.1) == (  # pylint: disable=protected-access
        'remove:request_bundle-1', {'key': 'request_bundle-1', 'guild_id': guild_id})


@pytest.mark.asyncio
async def test_a_removal_of_a_bundle_nobody_knows_is_still_queued_without_a_guild():
    '''With no guild to be found the removal is queued anyway: it tombstones the key, so a late update is dropped.'''
    dispatcher = make_dispatcher()
    await dispatcher._enqueue_remove('request_bundle-none')  # pylint: disable=protected-access
    assert await dispatcher._work_queue.dequeue(timeout=0.1) == (  # pylint: disable=protected-access
        'remove:request_bundle-none', {'key': 'request_bundle-none'})


@pytest.mark.asyncio
async def test_a_removal_is_queued_even_when_the_bundle_store_cannot_be_read(caplog):
    '''A store that fails the lookup must not lose the removal: it is queued without a guild.'''
    dispatcher = make_dispatcher()
    dispatcher._bundle_store.load = AsyncMock(side_effect=redis.exceptions.ConnectionError('gone'))  # pylint: disable=protected-access
    with caplog.at_level('WARNING'):
        await dispatcher._enqueue_remove('request_bundle-1')  # pylint: disable=protected-access
    assert 'could not look up the guild of bundle request_bundle-1' in caplog.text
    assert (await dispatcher._work_queue.dequeue(timeout=0.1))[0] == 'remove:request_bundle-1'  # pylint: disable=protected-access


def test_the_notes_of_which_guild_a_bundle_belongs_to_stay_bounded(mocker):
    '''Past the limit the oldest half of the notes goes, and the newest stay.'''
    mocker.patch('discord_dispatcher.workers.message_dispatcher._TOMBSTONE_PRUNE_THRESHOLD', 4)
    dispatcher = make_dispatcher()
    for number in range(5):
        dispatcher._remember_bundle_guild(f'k{number}', number)  # pylint: disable=protected-access
    assert list(dispatcher._bundle_guilds) == ['k2', 'k3', 'k4']  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# Notes shared through the work queue (#1431): another pod's removal and update
# ---------------------------------------------------------------------------

async def drain_enqueues(dispatcher):
    '''Wait for the fire-and-forget enqueues an update scheduled to reach the work queue.'''
    await dispatcher._flush_enqueue_tasks()  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_an_update_notes_its_guild_for_the_other_pods_before_it_is_queued():
    '''The guild is noted where every pod reads it, then the update is queued, so a removal elsewhere finds the note.'''
    dispatcher = make_dispatcher()
    calls = []
    dispatcher._work_queue.note_bundle_guild = AsyncMock(side_effect=lambda *a: calls.append(('note', a)))  # pylint: disable=protected-access
    real_enqueue = dispatcher._work_queue.enqueue_unique  # pylint: disable=protected-access

    async def enqueue(member, payload, priority, overwrite=True):
        calls.append(('enqueue', member))
        await real_enqueue(member, payload, priority, overwrite=overwrite)

    dispatcher._work_queue.enqueue_unique = enqueue  # pylint: disable=protected-access

    dispatcher.update_mutable('request_bundle-1', 77, ['hello'], 5)
    await drain_enqueues(dispatcher)

    assert calls == [('note', ('request_bundle-1', 77)), ('enqueue', 'mutable:request_bundle-1')]


@pytest.mark.asyncio
async def test_an_update_is_queued_even_when_its_guild_cannot_be_noted(caplog):
    '''A note that fails is logged, and the update still reaches the queue.'''
    dispatcher = make_dispatcher()
    dispatcher._work_queue.note_bundle_guild = AsyncMock(side_effect=redis.exceptions.ConnectionError('gone'))  # pylint: disable=protected-access
    with caplog.at_level('WARNING'):
        dispatcher.update_mutable('request_bundle-1', 77, ['hello'], 5)
        await drain_enqueues(dispatcher)
    assert 'could not note the guild of bundle request_bundle-1' in caplog.text
    assert (await dispatcher._work_queue.dequeue(timeout=0.1))[0] == 'mutable:request_bundle-1'  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_a_removal_uses_the_guild_another_pod_noted():
    '''This pod never saw the update, but the pod that did left the guild in the work queue: the removal joins its lane.'''
    dispatcher = make_dispatcher()
    dispatcher._work_queue.take_bundle_guild = AsyncMock(return_value=77)  # pylint: disable=protected-access
    await dispatcher._enqueue_remove('request_bundle-1')  # pylint: disable=protected-access
    assert await dispatcher._work_queue.dequeue(timeout=0.1) == (  # pylint: disable=protected-access
        'remove:request_bundle-1', {'key': 'request_bundle-1', 'guild_id': 77})


@pytest.mark.asyncio
async def test_a_removal_falls_back_to_the_store_when_the_noted_guild_cannot_be_read(caplog, fake_context):
    '''The shared note failing is logged and the stored bundle's guild is still tried.'''
    guild_id = fake_context['guild'].id
    dispatcher = make_dispatcher()
    bundle = MessageMutableBundle(guild_id=guild_id, channel_id=fake_context['channel'].id, sticky_messages=True)
    await dispatcher._bundle_store.save('request_bundle-1', bundle.to_dict())  # pylint: disable=protected-access
    dispatcher._work_queue.take_bundle_guild = AsyncMock(side_effect=redis.exceptions.ConnectionError('gone'))  # pylint: disable=protected-access
    with caplog.at_level('WARNING'):
        await dispatcher._enqueue_remove('request_bundle-1')  # pylint: disable=protected-access
    assert 'could not read the noted guild of bundle request_bundle-1' in caplog.text
    assert (await dispatcher._work_queue.dequeue(timeout=0.1))[1]['guild_id'] == guild_id  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_a_removal_on_this_pod_does_not_ask_the_work_queue_for_a_guild_it_already_knows():
    '''This pod's own note is read first, so a removal right behind an update costs no Redis read.'''
    dispatcher = make_dispatcher()
    dispatcher._work_queue.take_bundle_guild = AsyncMock(return_value=99)  # pylint: disable=protected-access
    dispatcher._remember_bundle_guild('request_bundle-1', 77)  # pylint: disable=protected-access
    await dispatcher._enqueue_remove('request_bundle-1')  # pylint: disable=protected-access
    dispatcher._work_queue.take_bundle_guild.assert_not_awaited()  # pylint: disable=protected-access
    assert (await dispatcher._work_queue.dequeue(timeout=0.1))[1]['guild_id'] == 77  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_a_removal_shares_its_tombstone_with_the_other_pods():
    '''Removing a request bundle leaves the tombstone in the work queue too, for a trailing update served elsewhere.'''
    dispatcher = make_dispatcher()
    dispatcher._work_queue.tombstone = AsyncMock()  # pylint: disable=protected-access
    await dispatcher._tombstone('request_bundle-1')  # pylint: disable=protected-access
    dispatcher._work_queue.tombstone.assert_awaited_once_with('request_bundle-1')  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_a_tombstone_that_cannot_be_shared_still_holds_on_this_pod(caplog):
    '''A work queue that fails the write is logged; this pod's own tombstone still blocks a trailing update.'''
    dispatcher = make_dispatcher()
    dispatcher._work_queue.tombstone = AsyncMock(side_effect=redis.exceptions.ConnectionError('gone'))  # pylint: disable=protected-access
    with caplog.at_level('WARNING'):
        await dispatcher._tombstone('request_bundle-1')  # pylint: disable=protected-access
    assert 'could not share the tombstone of bundle request_bundle-1' in caplog.text
    assert await dispatcher._is_tombstoned('request_bundle-1')  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_a_trailing_update_is_dropped_when_another_pod_removed_the_bundle():
    '''This pod has no tombstone, but the work queue says another pod removed the bundle.'''
    dispatcher = make_dispatcher()
    dispatcher._work_queue.is_tombstoned = AsyncMock(return_value=True)  # pylint: disable=protected-access
    assert await dispatcher._is_tombstoned('request_bundle-1')  # pylint: disable=protected-access
    dispatcher._work_queue.is_tombstoned.assert_awaited_once_with('request_bundle-1')  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_only_request_bundles_ask_the_work_queue_for_a_tombstone():
    '''Other keys (play_order-) are never tombstoned, so reading one costs no Redis call.'''
    dispatcher = make_dispatcher()
    dispatcher._work_queue.is_tombstoned = AsyncMock(return_value=True)  # pylint: disable=protected-access
    assert not await dispatcher._is_tombstoned('play_order-1')  # pylint: disable=protected-access
    dispatcher._work_queue.is_tombstoned.assert_not_awaited()  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_an_unreadable_tombstone_is_treated_as_none_and_logged(caplog):
    '''A work queue that cannot answer must not stop a bundle from updating: it reads as not tombstoned.'''
    dispatcher = make_dispatcher()
    dispatcher._work_queue.is_tombstoned = AsyncMock(side_effect=redis.exceptions.ConnectionError('gone'))  # pylint: disable=protected-access
    with caplog.at_level('WARNING'):
        assert not await dispatcher._is_tombstoned('request_bundle-1')  # pylint: disable=protected-access
    assert 'could not read the tombstone of bundle request_bundle-1' in caplog.text
