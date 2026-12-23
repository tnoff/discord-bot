import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from discord_core.types.clear_guild_result import ClearGuildResult

from discord_commands.workers import command_claims
from discord_commands.workers.guild_teardown import GuildTeardown

from testing.command_queue import fake_manager, make_claims
from testing.guild_teardown_support import tear_down
from testing.tracing_support import record_spans


def teardown_of(download_client, search_client, broker_client, enqueuer, logger, claims=None, **kwargs):
    '''A teardown over fake Redis.'''
    return GuildTeardown(download_client, search_client, broker_client, enqueuer, claims or make_claims(), logger,
                         **kwargs)


@pytest.mark.asyncio
async def test_each_queue_is_blocked_only_after_both_are_cleared():
    """A clear restores the items it keeps with put_nowait, which raises once the queue is blocked."""
    download_client, search_client = (
        MagicMock(clear_guild_queue=AsyncMock(return_value=ClearGuildResult(dropped=[])),
                  block_guild=AsyncMock()) for _ in range(2))
    order = MagicMock()
    order.attach_mock(download_client.clear_guild_queue, 'clear_download')
    order.attach_mock(search_client.clear_guild_queue, 'clear_search')
    order.attach_mock(download_client.block_guild, 'block_download')
    order.attach_mock(search_client.block_guild, 'block_search')
    broker_client = MagicMock(list_bundles_for_guild=AsyncMock(return_value=[]))

    await tear_down(teardown_of(download_client, search_client, broker_client, MagicMock(), MagicMock()), 7)

    assert [call[0] for call in order.mock_calls] == [
        'clear_download', 'clear_search', 'block_download', 'block_search']
    download_client.block_guild.assert_awaited_once_with(7)


@pytest.mark.asyncio
async def test_bundles_the_worker_pods_report_as_kept_are_not_deleted():
    """The predicate runs on the worker pod, so the pod reports which bundles it kept."""
    download_client = MagicMock(clear_guild_queue=AsyncMock(
        return_value=ClearGuildResult(dropped=[], preserved_bundle_uuids={'keep-bundle'})),
        block_guild=AsyncMock())
    search_client = MagicMock(clear_guild_queue=AsyncMock(
        return_value=ClearGuildResult(dropped=[], preserved_bundle_uuids={'keep-too'})),
        block_guild=AsyncMock())
    broker_client = MagicMock(list_bundles_for_guild=AsyncMock(
        return_value=['keep-bundle', 'keep-too', 'drop-bundle']), delete_bundle=AsyncMock())

    await tear_down(teardown_of(download_client, search_client, broker_client, MagicMock(),
                                  MagicMock()), 4242)

    broker_client.delete_bundle.assert_awaited_once_with('drop-bundle')


@pytest.mark.asyncio
async def test_a_failure_is_logged_and_does_not_reach_the_caller():
    download_client = MagicMock(clear_guild_queue=AsyncMock(side_effect=RuntimeError('worker down')))
    logger = MagicMock()
    teardown = teardown_of(download_client, MagicMock(), MagicMock(), MagicMock(), logger)

    await tear_down(teardown, 4242)

    logger.exception.assert_called_once()
    assert '4242' in logger.exception.call_args.args[0]


@pytest.mark.asyncio
async def test_a_request_that_cannot_be_discarded_does_not_stop_the_rest():
    first, second = MagicMock(uuid='a'), MagicMock(uuid='b')
    download_client = MagicMock(clear_guild_queue=AsyncMock(
        return_value=ClearGuildResult(dropped=[first, second])), block_guild=AsyncMock())
    search_client = MagicMock(clear_guild_queue=AsyncMock(return_value=ClearGuildResult(dropped=[])),
                              block_guild=AsyncMock())
    enqueuer = MagicMock(push_state=AsyncMock(side_effect=[RuntimeError('unknown request'), None]))
    broker_client = MagicMock(list_bundles_for_guild=AsyncMock(return_value=[]))
    logger = MagicMock()

    await tear_down(teardown_of(download_client, search_client, broker_client, enqueuer, logger), 7)

    assert enqueuer.push_state.await_count == 2
    logger.exception.assert_called_once()
    assert 'a' in logger.exception.call_args.args[0]
    download_client.block_guild.assert_awaited_once_with(7)


@pytest.mark.asyncio
async def test_a_second_request_for_a_guild_being_torn_down_is_dropped():
    release = asyncio.Event()

    async def clear(*_args, **_kwargs):
        await release.wait()
        return ClearGuildResult(dropped=[])

    download_client = MagicMock(clear_guild_queue=clear, block_guild=AsyncMock())
    search_client = MagicMock(clear_guild_queue=AsyncMock(return_value=ClearGuildResult(dropped=[])),
                              block_guild=AsyncMock())
    broker_client = MagicMock(list_bundles_for_guild=AsyncMock(return_value=[]))
    teardown = teardown_of(download_client, search_client, broker_client, MagicMock(), MagicMock())

    assert await teardown.submit(7)
    assert not await teardown.submit(7)
    assert await teardown.submit(8)  # another guild is not held up by it
    release.set()
    await teardown.close()
    # Done, so the guild can be torn down again.
    assert await teardown.submit(7)
    await teardown.close()


@pytest.mark.asyncio
async def test_close_cancels_a_teardown_that_outlasts_the_grace():
    started = asyncio.Event()

    async def clear(*_args, **_kwargs):
        started.set()
        await asyncio.Event().wait()

    teardown = teardown_of(MagicMock(clear_guild_queue=clear), MagicMock(), MagicMock(), MagicMock(),
                             MagicMock(), grace=0.01)
    await teardown.submit(7)
    await started.wait()

    await teardown.close()

    assert not teardown._tasks  #pylint:disable=protected-access


@pytest.mark.asyncio
async def test_close_with_nothing_running_returns():
    await teardown_of(MagicMock(), MagicMock(), MagicMock(), MagicMock(), MagicMock()).close()


def _quiet_clients():
    download_client, search_client = (
        MagicMock(clear_guild_queue=AsyncMock(return_value=ClearGuildResult(dropped=[])),
                  block_guild=AsyncMock()) for _ in range(2))
    return download_client, search_client, MagicMock(list_bundles_for_guild=AsyncMock(return_value=[]))


@pytest.mark.asyncio
async def test_a_finished_teardown_is_forgotten():
    claims = make_claims()
    teardown = teardown_of(*_quiet_clients(), MagicMock(), MagicMock(), claims=claims)
    await tear_down(teardown, 7)
    assert await claims.pending_teardowns() == []


@pytest.mark.asyncio
async def test_a_teardown_that_failed_is_forgotten_too():
    claims = make_claims()
    download_client = MagicMock(clear_guild_queue=AsyncMock(side_effect=RuntimeError('worker down')))
    await tear_down(teardown_of(download_client, MagicMock(), MagicMock(), MagicMock(), MagicMock(), claims=claims), 7)
    assert await claims.pending_teardowns() == []


@pytest.mark.asyncio
async def test_a_teardown_the_drain_cuts_off_is_left_for_the_next_pod():
    started = asyncio.Event()

    async def clear(*_args, **_kwargs):
        started.set()
        await asyncio.Event().wait()

    claims = make_claims()
    teardown = teardown_of(MagicMock(clear_guild_queue=clear), MagicMock(), MagicMock(), MagicMock(), MagicMock(),
                           claims=claims, grace=0.01)
    await teardown.submit(7)
    await started.wait()
    await teardown.close()
    assert await claims.pending_teardowns() == [7]


@pytest.mark.asyncio
async def test_start_runs_the_teardowns_a_previous_pod_left():
    manager = fake_manager()
    await make_claims(manager, 'old').add_teardown(7)
    claims = make_claims(manager, 'new')
    download_client, search_client, broker_client = _quiet_clients()
    teardown = teardown_of(download_client, search_client, broker_client, MagicMock(), MagicMock(), claims=claims)
    await teardown.start()
    await teardown.close()
    download_client.block_guild.assert_awaited_once_with(7)
    assert await claims.pending_teardowns() == []
    assert await manager.client.smembers(command_claims.TEARDOWNS_KEY) == set()


class SlowRecord:
    '''Claims whose teardown record takes a moment, so two requests can both be mid-record.'''

    def __init__(self, claims):
        self._claims = claims

    async def add_teardown(self, guild_id):
        await asyncio.sleep(0.01)
        await self._claims.add_teardown(guild_id)

    def __getattr__(self, name):
        return getattr(self._claims, name)


@pytest.mark.asyncio
async def test_a_request_that_lands_while_the_first_is_being_recorded_is_dropped():
    teardown = teardown_of(*_quiet_clients(), MagicMock(), MagicMock(), claims=SlowRecord(make_claims()))
    results = await asyncio.gather(teardown.submit(7), teardown.submit(7))
    assert sorted(results) == [False, True]
    await teardown.close()


@pytest.mark.asyncio
async def test_start_leaves_a_teardown_that_is_already_running_alone():
    release = asyncio.Event()

    async def clear(*_args, **_kwargs):
        await release.wait()
        return ClearGuildResult(dropped=[])

    claims = make_claims()
    download_client = MagicMock(clear_guild_queue=clear, block_guild=AsyncMock())
    search_client = MagicMock(clear_guild_queue=AsyncMock(return_value=ClearGuildResult(dropped=[])),
                              block_guild=AsyncMock())
    broker_client = MagicMock(list_bundles_for_guild=AsyncMock(return_value=[]))
    teardown = teardown_of(download_client, search_client, broker_client, MagicMock(), MagicMock(), claims=claims)
    await teardown.submit(7)
    await teardown.start()
    release.set()
    await teardown.close()
    download_client.block_guild.assert_awaited_once_with(7)


@pytest.mark.asyncio
@pytest.mark.parametrize('fails', [False, True], ids=['cleared', 'failed'])
async def test_a_teardown_is_a_consumer_span_that_is_error_when_it_failed(mocker, fails):
    """The failure is swallowed (logged, never raised), which would leave the span OK; it is marked."""
    exporter = record_spans(mocker)
    clear = AsyncMock(side_effect=RuntimeError('worker down')) if fails else AsyncMock(
        return_value=ClearGuildResult(dropped=[]))
    download_client = MagicMock(clear_guild_queue=clear, block_guild=AsyncMock())
    search_client = MagicMock(clear_guild_queue=AsyncMock(return_value=ClearGuildResult(dropped=[])),
                              block_guild=AsyncMock())
    broker_client = MagicMock(list_bundles_for_guild=AsyncMock(return_value=[]))
    teardown = teardown_of(download_client, search_client, broker_client, MagicMock(), MagicMock())
    await tear_down(teardown, 4242)
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'commands.guild_teardown']
    assert span.kind is SpanKind.CONSUMER
    assert span.attributes['queue'] == 'guild_teardown'
    assert (span.status.status_code is StatusCode.ERROR) is fails
