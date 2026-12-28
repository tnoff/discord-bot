import asyncio
import json
from logging import getLogger
from unittest.mock import AsyncMock

import pytest
from opentelemetry.trace import SpanKind, StatusCode

from discord_core.types.command_args import NoArgs
from discord_core.types.command_envelope import CommandEnvelope
from discord_core.utils.loop_health import LoopHealth

from discord_commands.workers import command_claims
from discord_commands.workers.command_executor import MAX_CLAIMS, CommandOutcome, encode
from discord_commands.workers.redelivery import INTERRUPTED_MESSAGE
from testing.command_queue import Notices, fake_manager, make_claims, make_executor
from testing.tracing_support import recording_tracer


def envelope(guild_id=1):
    return CommandEnvelope(guild_id=guild_id, channel_id=2, author_id=3, author_display_name='tyler')


async def settle(executor):
    '''Let every guild's worker run to the end.'''
    while executor._workers:  # pylint: disable=protected-access
        await asyncio.gather(*executor._workers.values())  # pylint: disable=protected-access


async def until(predicate, tries=200):
    '''Let the loop run until ``predicate`` holds.'''
    for _ in range(tries):
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise AssertionError('condition never held')


class Recorder:
    '''A handler that records what it ran, and can be held open.'''

    def __init__(self):
        self.ran = []
        self.release = {}

    def handler(self, name):
        async def run(env, args):
            self.ran.append((name, env.guild_id, args))
            gate = self.release.get(name)
            if gate is not None:
                await gate.wait()
        return run


@pytest.mark.asyncio
async def test_serves_only_the_commands_it_has_handlers_for():
    executor = make_executor({'skip': Recorder().handler('skip')})
    assert executor.serves('skip')
    assert not executor.serves('play')


@pytest.mark.asyncio
async def test_a_submitted_command_runs_with_its_envelope_and_args():
    recorder = Recorder()
    executor = make_executor({'skip': recorder.handler('skip')})
    args = NoArgs()
    assert await executor.submit('skip', envelope(), args, 'r-1') is False
    await settle(executor)
    assert recorder.ran == [('skip', 1, args)]


@pytest.mark.asyncio
async def test_a_finished_command_leaves_nothing_on_the_lists():
    manager = fake_manager()
    executor = make_executor({'skip': Recorder().handler('skip')}, make_claims(manager))
    await executor.submit('skip', envelope(), NoArgs(), 'r-1')
    await settle(executor)
    client = manager.client
    assert await client.llen(f'{command_claims.QUEUE_PREFIX}1') == 0
    assert await client.llen(f'{command_claims.PROCESSING_PREFIX}w1:1') == 0
    assert await client.smembers(command_claims.GUILDS_KEY) == set()


@pytest.mark.asyncio
async def test_a_guilds_commands_run_in_the_order_they_were_accepted():
    recorder = Recorder()
    recorder.release['clear'] = asyncio.Event()
    executor = make_executor({'clear': recorder.handler('clear'), 'shuffle': recorder.handler('shuffle')})
    await executor.submit('clear', envelope(), NoArgs(), 'r-1')
    await executor.submit('shuffle', envelope(), NoArgs(), 'r-2')
    await until(lambda: recorder.ran)
    # The second waits behind the first, which is still open.
    assert [name for name, _, _ in recorder.ran] == ['clear']
    recorder.release['clear'].set()
    await settle(executor)
    assert [name for name, _, _ in recorder.ran] == ['clear', 'shuffle']


@pytest.mark.asyncio
async def test_a_slow_command_in_one_guild_does_not_hold_up_another():
    recorder = Recorder()
    recorder.release['clear'] = asyncio.Event()
    executor = make_executor({'clear': recorder.handler('clear'), 'shuffle': recorder.handler('shuffle')})
    await executor.submit('clear', envelope(1), NoArgs(), 'r-1')
    await executor.submit('shuffle', envelope(2), NoArgs(), 'r-2')
    await until(lambda: len(recorder.ran) == 2)
    assert sorted((name, guild) for name, guild, _ in recorder.ran) == [('clear', 1), ('shuffle', 2)]
    recorder.release['clear'].set()
    await settle(executor)


@pytest.mark.asyncio
async def test_a_replayed_request_id_is_a_duplicate_and_runs_once():
    recorder = Recorder()
    executor = make_executor({'skip': recorder.handler('skip')})
    assert await executor.submit('skip', envelope(), NoArgs(), 'r-1') is False
    assert await executor.submit('skip', envelope(), NoArgs(), 'r-1') is True
    await settle(executor)
    assert len(recorder.ran) == 1


@pytest.mark.asyncio
async def test_a_duplicate_is_remembered_across_pods():
    '''The dedup lives in Redis, so a retry that lands on another pod is still a duplicate.'''
    manager = fake_manager()
    first = make_executor({'skip': Recorder().handler('skip')}, make_claims(manager, 'a'))
    second = make_executor({'skip': Recorder().handler('skip')}, make_claims(manager, 'b'))
    assert await first.submit('skip', envelope(), NoArgs(), 'r-1') is False
    assert await second.submit('skip', envelope(), NoArgs(), 'r-1') is True
    await settle(first)


@pytest.mark.asyncio
async def test_a_request_id_is_forgotten_after_the_ttl():
    manager = fake_manager()
    recorder = Recorder()
    executor = make_executor({'skip': recorder.handler('skip')}, make_claims(manager), dedup_ttl=10)
    assert await executor.submit('skip', envelope(), NoArgs(), 'r-1') is False
    await settle(executor)
    assert 0 < await manager.client.ttl(f'{command_claims.SEEN_PREFIX}r-1') <= 10
    await manager.client.delete(f'{command_claims.SEEN_PREFIX}r-1')
    # Queued again. It is not run again: the command was started once, and skip is not safe to repeat.
    assert await executor.submit('skip', envelope(), NoArgs(), 'r-1') is False
    await settle(executor)
    assert len(recorder.ran) == 1


@pytest.mark.asyncio
async def test_a_command_that_raises_is_logged_and_the_next_one_still_runs(caplog):
    recorder = Recorder()

    async def boom(_env, _args):
        raise RuntimeError('clear')

    executor = make_executor({'clear': boom, 'skip': recorder.handler('skip')}, logger=getLogger('test'))
    await executor.submit('clear', envelope(), NoArgs(), 'r-1')
    await executor.submit('skip', envelope(), NoArgs(), 'r-2')
    with caplog.at_level('ERROR'):
        await settle(executor)
    assert 'Command "clear" failed in guild 1' in caplog.text
    assert [name for name, _, _ in recorder.ran] == ['skip']


@pytest.mark.asyncio
async def test_a_command_that_cannot_be_stored_is_not_acknowledged():
    '''Redis down means no 202, so the sender retries instead of believing the command is queued.'''
    class Down:
        async def accept(self, *_args):
            raise ConnectionError('redis is down')

    executor = make_executor({'skip': Recorder().handler('skip')}, Down())
    with pytest.raises(ConnectionError):
        await executor.submit('skip', envelope(), NoArgs(), 'r-1')


@pytest.mark.asyncio
async def test_close_lets_the_command_in_hand_finish_and_claims_no_more():
    '''
    A command already running at SIGTERM is finished if there is time. Nothing more is claimed from the list:
    a draining pod takes no new work, and the next pod picks up what is still queued.
    '''
    recorder = Recorder()
    recorder.release['clear'] = asyncio.Event()
    executor = make_executor({'clear': recorder.handler('clear'), 'skip': recorder.handler('skip')}, drain_seconds=5)
    await executor.submit('clear', envelope(), NoArgs(), 'r-1')
    await executor.submit('skip', envelope(), NoArgs(), 'r-2')
    await until(lambda: recorder.ran)
    closing = asyncio.create_task(executor.close())
    await asyncio.sleep(0.01)
    assert not closing.done()
    recorder.release['clear'].set()
    await closing
    assert [name for name, _, _ in recorder.ran] == ['clear']
    assert not executor._workers  # pylint: disable=protected-access
    # The second command was accepted and is still on the list, for the next pod, and the guild is still tracked.
    assert await executor._claims.counts() == (1, 0)  # pylint: disable=protected-access
    assert await executor._claims.guilds() == [1]  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_close_cancels_work_that_outlasts_the_budget_and_leaves_it_on_the_list(caplog):
    manager = fake_manager()
    recorder = Recorder()
    recorder.release['clear'] = asyncio.Event()
    executor = make_executor({'clear': recorder.handler('clear'), 'skip': recorder.handler('skip')},
                             make_claims(manager), logger=getLogger('test'), drain_seconds=0.01)
    await executor.submit('clear', envelope(), NoArgs(), 'r-1')
    await executor.submit('skip', envelope(), NoArgs(), 'r-2')
    await until(lambda: recorder.ran)
    with caplog.at_level('WARNING'):
        await executor.close()
    assert [name for name, _, _ in recorder.ran] == ['clear']
    assert not executor._workers  # pylint: disable=protected-access
    assert 'cancelling 1 task(s) mid-work' in caplog.text
    assert 'guild 1 cancelled mid-command, leaving its commands on the list' in caplog.text
    # Both are back on the list for the next pod: the one cut off first in line, the one behind it after.
    queued = await manager.client.lrange(f'{command_claims.QUEUE_PREFIX}1', 0, -1)
    assert [json.loads(raw)['command'] for raw in reversed(queued)] == ['clear', 'skip']
    assert await manager.client.llen(f'{command_claims.PROCESSING_PREFIX}w1:1') == 0


@pytest.mark.asyncio
async def test_a_cut_off_command_that_is_not_safe_to_repeat_is_not_run_again_and_the_user_is_told():
    manager = fake_manager()
    notices = Notices()
    gate = asyncio.Event()
    old_recorder = Recorder()
    old_recorder.release['skip'] = gate
    old = make_executor({'skip': old_recorder.handler('skip')}, make_claims(manager, 'old'), drain_seconds=0.01)
    await old.submit('skip', envelope(), NoArgs(), 'r-1')
    await until(lambda: old_recorder.ran)
    await old.close()

    new_recorder = Recorder()
    new = make_executor({'skip': new_recorder.handler('skip')}, make_claims(manager, 'new'), notices)
    await new.start()
    await until(lambda: notices.sent)
    await new.close()
    assert not new_recorder.ran
    assert notices.sent == [(1, INTERRUPTED_MESSAGE)]


@pytest.mark.asyncio
async def test_a_cut_off_command_that_is_safe_to_repeat_runs_again():
    manager = fake_manager()
    notices = Notices()
    gate = asyncio.Event()
    old_recorder = Recorder()
    old_recorder.release['hello'] = gate
    old = make_executor({'hello': old_recorder.handler('hello')}, make_claims(manager, 'old'), drain_seconds=0.01)
    await old.submit('hello', envelope(), NoArgs(), 'r-1')
    await until(lambda: old_recorder.ran)
    await old.close()

    new_recorder = Recorder()
    new = make_executor({'hello': new_recorder.handler('hello')}, make_claims(manager, 'new'), notices)
    await new.start()
    await until(lambda: new_recorder.ran)
    await new.close()
    assert [name for name, _, _ in new_recorder.ran] == ['hello']
    assert not notices.sent


@pytest.mark.asyncio
async def test_a_dead_workers_commands_are_picked_up_once_its_lease_lapses():
    '''A pod that died (SIGKILL, no cancel) leaves its claim on its processing list.'''
    manager = fake_manager()
    dead = make_claims(manager, 'dead')
    await dead.accept(1, 'r-1', encode('hello', envelope(), NoArgs(), 'r-1', None), 600)
    assert await dead.claim(1) is not None
    recorder = Recorder()
    new = make_executor({'hello': recorder.handler('hello')}, make_claims(manager, 'new'))
    await new.start()
    # The dead worker's lease was never written, so it counts as lapsed.
    await until(lambda: recorder.ran or not new._workers)  # pylint: disable=protected-access
    await settle(new)
    await new.close()
    assert [name for name, _, _ in recorder.ran] == ['hello']


@pytest.mark.asyncio
async def test_a_live_workers_commands_are_left_alone():
    manager = fake_manager()
    live = make_claims(manager, 'live')
    await live.accept(1, 'r-1', encode('hello', envelope(), NoArgs(), 'r-1', None), 600)
    assert await live.claim(1) is not None
    await live.refresh_lease()
    recorder = Recorder()
    new = make_executor({'hello': recorder.handler('hello')}, make_claims(manager, 'new'))
    await new.start()
    await new.close()
    assert not recorder.ran
    assert await manager.client.llen(f'{command_claims.PROCESSING_PREFIX}live:1') == 1


@pytest.mark.asyncio
async def test_maintenance_starts_a_worker_for_a_guild_that_has_commands_and_none():
    manager = fake_manager()
    other = make_claims(manager, 'other')
    recorder = Recorder()
    executor = make_executor({'hello': recorder.handler('hello')}, make_claims(manager, 'me'),
                             logger=getLogger('test'), maintenance_seconds=0.01)
    await executor.start()
    await other.accept(7, 'r-1', encode('hello', envelope(7), NoArgs(), 'r-1', None), 600)
    await until(lambda: recorder.ran)
    await executor.close()
    assert [guild for _, guild, _ in recorder.ran] == [7]


@pytest.mark.asyncio
async def test_maintenance_keeps_going_after_a_failure(caplog):
    class Flaky:
        '''Refuses the first lease refresh after start, then behaves.'''

        def __init__(self, claims):
            self._claims = claims
            self.calls = 0

        async def refresh_lease(self):
            self.calls += 1
            if self.calls == 2:
                raise ConnectionError('blip')
            await self._claims.refresh_lease()

        def __getattr__(self, name):
            return getattr(self._claims, name)

    claims = Flaky(make_claims())
    executor = make_executor({}, claims, logger=getLogger('test'), maintenance_seconds=0.005)
    with caplog.at_level('ERROR'):
        await executor.start()
        await until(lambda: claims.calls >= 4)
    await executor.close()
    assert 'maintenance failed' in caplog.text


@pytest.mark.asyncio
async def test_reaping_is_logged(caplog):
    manager = fake_manager()
    dead = make_claims(manager, 'dead')
    await dead.accept(1, 'r-1', encode('hello', envelope(), NoArgs(), 'r-1', None), 600)
    await dead.claim(1)
    executor = make_executor({'hello': Recorder().handler('hello')}, make_claims(manager, 'new'),
                             logger=getLogger('test'))
    with caplog.at_level('WARNING'):
        await executor.start()
    await settle(executor)
    await executor.close()
    assert 'put back commands held by a dead worker, guilds [1]' in caplog.text


@pytest.mark.asyncio
async def test_a_command_claimed_too_many_times_is_dropped(caplog):
    manager = fake_manager()
    claims = make_claims(manager)
    notices = Notices()
    recorder = Recorder()
    executor = make_executor({'hello': recorder.handler('hello')}, claims, notices, logger=getLogger('test'))
    for _ in range(MAX_CLAIMS):
        await claims.record_claim('r-1')
    await claims.accept(1, 'r-1', encode('hello', envelope(), NoArgs(), 'r-1', None), 600)
    executor._ensure_worker(1)  # pylint: disable=protected-access
    with caplog.at_level('WARNING'):
        await settle(executor)
    assert not recorder.ran
    assert notices.sent == [(1, INTERRUPTED_MESSAGE)]
    assert 'not running "hello" (r-1) again' in caplog.text


@pytest.mark.asyncio
async def test_a_stored_command_this_build_cannot_read_is_dropped(caplog):
    manager = fake_manager()
    claims = make_claims(manager)
    recorder = Recorder()
    executor = make_executor({'hello': recorder.handler('hello')}, claims, logger=getLogger('test'))
    await claims.accept(1, 'r-1', 'not json', 600)
    executor._ensure_worker(1)  # pylint: disable=protected-access
    with caplog.at_level('ERROR'):
        await settle(executor)
    assert not recorder.ran
    assert 'dropping a stored command it cannot read in guild 1' in caplog.text
    assert await manager.client.llen(f'{command_claims.PROCESSING_PREFIX}w1:1') == 0


@pytest.mark.asyncio
async def test_a_stored_command_with_no_handler_in_this_build_is_dropped(caplog):
    manager = fake_manager()
    claims = make_claims(manager)
    executor = make_executor({'hello': Recorder().handler('hello')}, claims, logger=getLogger('test'))
    await claims.accept(1, 'r-1', encode('skip', envelope(), NoArgs(), 'r-1', None), 600)
    executor._ensure_worker(1)  # pylint: disable=protected-access
    with caplog.at_level('ERROR'):
        await settle(executor)
    assert 'dropping "skip" in guild 1: no handler in this build' in caplog.text


@pytest.mark.asyncio
async def test_a_failed_notice_is_logged_and_the_command_is_still_dropped(caplog):
    async def broken(_envelope, _message):
        raise RuntimeError('dispatcher down')

    manager = fake_manager()
    claims = make_claims(manager)
    recorder = Recorder()
    executor = make_executor({'skip': recorder.handler('skip')}, claims, broken, logger=getLogger('test'))
    await claims.accept(1, 'r-1', encode('skip', envelope(), NoArgs(), 'r-1', None), 600)
    await claims.mark_started('r-1')
    executor._ensure_worker(1)  # pylint: disable=protected-access
    with caplog.at_level('ERROR'):
        await settle(executor)
    assert not recorder.ran
    assert 'could not tell guild 1 a command was interrupted' in caplog.text
    assert await manager.client.llen(f'{command_claims.PROCESSING_PREFIX}w1:1') == 0


@pytest.mark.asyncio
async def test_a_command_that_arrives_as_a_worker_finishes_is_still_run():
    '''The worker found the list empty, and a command landed before it stopped tracking the guild.'''
    claims = make_claims()
    recorder = Recorder()

    class Late:
        '''Accepts a command the moment the worker asks to stop tracking the guild.'''

        def __init__(self):
            self.landed = False

        async def finish_guild(self, guild_id):
            if not self.landed:
                self.landed = True
                await claims.accept(guild_id, 'r-late', encode('hello', envelope(), NoArgs(), 'r-late', None), 600)
            return await claims.finish_guild(guild_id)

        def __getattr__(self, name):
            return getattr(claims, name)

    executor = make_executor({'hello': recorder.handler('hello')}, Late())
    executor._ensure_worker(1)  # pylint: disable=protected-access
    await settle(executor)
    assert [name for name, _, _ in recorder.ran] == ['hello']


@pytest.fixture(name='spans')
def fixture_spans(mocker):
    '''The spans the executor emitted, from a recording tracer.'''
    tracer, exporter = recording_tracer()
    mocker.patch('discord_core.utils.otel.TRACER', tracer)
    return exporter


def _named(exporter, name):
    return [span for span in exporter.get_finished_spans() if span.name == name]


@pytest.mark.asyncio
async def test_a_first_run_is_a_first_delivery_and_drops_nothing(spans):
    executor = make_executor({'hello': Recorder().handler('hello')})
    await executor.submit('hello', envelope(), NoArgs(), 'r-1')
    await settle(executor)
    (run,) = _named(spans, 'commands.run')
    assert run.attributes['command.delivery'] == 'first'
    assert not _named(spans, 'commands.drop')


@pytest.mark.asyncio
async def test_a_repeat_that_runs_again_is_a_rerun_delivery(spans):
    claims = make_claims()
    await claims.mark_started('r-1')
    executor = make_executor({'hello': Recorder().handler('hello')}, claims)
    await claims.accept(1, 'r-1', encode('hello', envelope(), NoArgs(), 'r-1', None), 600)
    executor._ensure_worker(1)  # pylint: disable=protected-access
    await settle(executor)
    (run,) = _named(spans, 'commands.run')
    assert run.attributes['command.delivery'] == 'rerun'
    assert not _named(spans, 'commands.drop')


@pytest.mark.asyncio
async def test_a_repeat_that_is_not_run_is_dropped_as_interrupted_without_an_error(spans):
    claims = make_claims()
    await claims.mark_started('r-1')
    executor = make_executor({'skip': Recorder().handler('skip')}, claims)
    await claims.accept(1, 'r-1', encode('skip', envelope(), NoArgs(), 'r-1', None), 600)
    executor._ensure_worker(1)  # pylint: disable=protected-access
    await settle(executor)
    (drop,) = _named(spans, 'commands.drop')
    assert drop.attributes['command.outcome'] == 'interrupted'
    assert drop.attributes['command.name'] == 'skip'
    assert drop.kind == SpanKind.CONSUMER
    assert drop.status.status_code == StatusCode.OK
    assert not _named(spans, 'commands.run')


@pytest.mark.asyncio
async def test_a_command_claimed_too_often_is_dropped_as_given_up_with_an_error(spans):
    claims = make_claims()
    for _ in range(MAX_CLAIMS):
        await claims.record_claim('r-1')
    executor = make_executor({'hello': Recorder().handler('hello')}, claims)
    await claims.accept(1, 'r-1', encode('hello', envelope(), NoArgs(), 'r-1', None), 600)
    executor._ensure_worker(1)  # pylint: disable=protected-access
    await settle(executor)
    (drop,) = _named(spans, 'commands.drop')
    assert drop.attributes['command.outcome'] == CommandOutcome.GIVEN_UP.value
    assert drop.attributes['command.claims'] == MAX_CLAIMS + 1
    assert drop.status.status_code == StatusCode.ERROR


@pytest.mark.asyncio
async def test_commands_dropped_unrun_are_spans_by_reason_and_errors(spans):
    claims = make_claims()
    executor = make_executor({'hello': Recorder().handler('hello')}, claims)
    await claims.accept(1, 'r-1', 'not json', 600)
    await claims.accept(1, 'r-2', encode('skip', envelope(), NoArgs(), 'r-2', None), 600)
    executor._ensure_worker(1)  # pylint: disable=protected-access
    await settle(executor)
    drops = _named(spans, 'commands.drop')
    assert [d.attributes['command.outcome'] for d in drops] == ['unreadable', 'no_handler']
    assert all(d.status.status_code == StatusCode.ERROR for d in drops)


@pytest.mark.asyncio
async def test_commands_put_back_from_a_dead_worker_are_one_reap_span_with_their_count(spans):
    manager = fake_manager()
    dead = make_claims(manager, 'dead')
    await dead.accept(1, 'r-1', encode('hello', envelope(), NoArgs(), 'r-1', None), 600)
    await dead.accept(1, 'r-2', encode('hello', envelope(), NoArgs(), 'r-2', None), 600)
    await dead.claim(1)
    executor = make_executor({'hello': Recorder().handler('hello')}, make_claims(manager, 'new'))
    await executor.start()
    await settle(executor)
    await executor.close()
    (reap,) = _named(spans, 'commands.reap')
    assert reap.attributes['commands.reaped'] == 1


@pytest.mark.asyncio
async def test_a_draining_executor_starts_no_worker_for_a_command_submitted_late():
    '''A submit that slips in after close() is accepted onto the list but gets no worker: the next pod runs it.'''
    recorder = Recorder()
    executor = make_executor({'hello': recorder.handler('hello')})
    await executor.close()
    await executor.submit('hello', envelope(), NoArgs(), 'r-1')
    assert not executor._workers  # pylint: disable=protected-access
    assert not recorder.ran
    assert await executor._claims.counts() == (1, 0)  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_the_maintenance_task_reports_into_the_health_it_is_given():
    '''A pass that completes is a success and one that raises is an error, and neither stops the loop.'''
    health = LoopHealth('command_executor')
    executor = make_executor({'hello': Recorder().handler('hello')}, maintenance_seconds=0.01)
    executor.watch(health)
    await executor.start()
    await asyncio.sleep(0.05)
    assert health.consecutive_errors == 0
    assert health.seconds_since_success < 0.05
    executor._claims.refresh_lease = AsyncMock(side_effect=RuntimeError('redis blip'))  # pylint: disable=protected-access
    await until(lambda: health.consecutive_errors > 0)
    await executor.close()


@pytest.mark.asyncio
async def test_a_guilds_worker_does_not_inherit_the_span_of_the_request_that_started_it(mocker):
    '''The worker is started by a request and runs every later command for the guild. In the request's context the
    commands' spans would all be children of that one request's span.'''
    tracer, exporter = recording_tracer()
    mocker.patch('discord_core.utils.otel.TRACER', tracer)
    recorder = Recorder()
    executor = make_executor({'hello': recorder.handler('hello')}, make_claims())
    with tracer.start_as_current_span('POST /v1/commands/{command}') as request:
        await executor.submit('hello', envelope(), NoArgs(), 'r-1')
    await settle(executor)
    (run,) = [span for span in exporter.get_finished_spans() if span.name == 'commands.run']
    assert run.kind is SpanKind.CONSUMER
    assert run.parent is None
    assert run.context.trace_id != request.get_span_context().trace_id
