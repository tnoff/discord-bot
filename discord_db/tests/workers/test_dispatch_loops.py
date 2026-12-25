import asyncio
from logging import getLogger
from unittest.mock import AsyncMock, MagicMock

import pytest

from discord_core.types.dispatch_request import FetchChannelHistoryRequest, FetchGuildEmojisRequest
from discord_core.types.dispatch_result import ChannelHistoryResult, GuildEmojisResult
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.peekable_queue import PeekableQueue
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase

from testing.pod_state_support import clean_pod_state, oldest_wait_of, queue_depth_of, worker_healthy_of  # pylint: disable=unused-import

from discord_db.loop_logic.markov import MarkovLoop
from discord_db.workers.dispatch_loops import (
    COG_MARKOV, LEASE_MARKOV, LOOP_MARKOV_CHECK, LOOP_MARKOV_RESULT, DispatchLoopPair, build_dispatch_loops, emojis_requester,
    history_requester,
)

LOGGER = getLogger('test')
INCLUDE_BOTH = {'general': {'include': {'markov': True, 'delete_messages': True}},
                'markov': {'loop_sleep_interval': 7, 'message_check_limit': 5, 'history_retention_days': 9}}


def make_dispatcher():
    dispatcher = MagicMock()
    dispatcher.register_cog_queue = MagicMock(side_effect=lambda name: PeekableQueue())
    dispatcher.submit_request = AsyncMock()
    return dispatcher


def make_pair(process=None, request=None, dispatcher=None, grace=5.0):
    async def idle():
        await asyncio.sleep(0)
    return DispatchLoopPair(dispatcher or make_dispatcher(), LOGGER, COG_MARKOV, LOOP_MARKOV_CHECK, LOOP_MARKOV_RESULT, 1.0,
                            request or idle, process or AsyncMock(), 'Cog', grace=grace)


async def wait_for(condition):
    for _ in range(200):
        if condition():
            return
        await asyncio.sleep(0.005)
    raise AssertionError('condition never held')


@pytest.mark.asyncio()
async def test_a_stalled_markov_loop_does_fail_the_pods_probes():
    '''The markov loops are a core service of this pod, unlike the backup: a wedged one is the pod's to restart.'''
    pair = make_pair()
    pair.start(asyncio.Event())
    try:
        LOOP_HEALTH.get(LOOP_MARKOV_CHECK)._last_success -= 10 ** 6  # pylint: disable=protected-access
        assert LOOP_HEALTH.stalled_names() == [LOOP_MARKOV_CHECK]
        assert not LOOP_HEALTH.is_healthy
    finally:
        await pair.stop()


@pytest.mark.asyncio()
async def test_start_registers_the_cog_queue_and_both_loops():
    dispatcher = make_dispatcher()
    pair = make_pair(dispatcher=dispatcher)
    pair.start(asyncio.Event())
    await asyncio.sleep(0)
    dispatcher.register_cog_queue.assert_called_once_with(COG_MARKOV)
    assert len(pair.tasks) == 2
    assert LOOP_HEALTH.get(LOOP_MARKOV_CHECK) is not None
    assert LOOP_HEALTH.get(LOOP_MARKOV_RESULT) is not None
    for job in (LOOP_MARKOV_CHECK, LOOP_MARKOV_RESULT):
        assert worker_healthy_of(job) is not None
    await pair.stop()


@pytest.mark.asyncio()
async def test_results_reach_the_processor_and_count_as_success():
    process = AsyncMock()
    pair = make_pair(process=process)
    pair.start(asyncio.Event())
    pair.queue.put_nowait('one')
    pair.queue.put_nowait('two')
    await wait_for(lambda: process.await_count == 2)
    assert [call.args for call in process.await_args_list] == [('one',), ('two',)]
    assert LOOP_HEALTH.get(LOOP_MARKOV_RESULT).consecutive_errors == 0
    await pair.stop()


@pytest.mark.asyncio()
async def test_a_bad_result_is_logged_and_the_next_is_still_taken(caplog):
    handled = []

    async def process(result):
        if result == 'bad':
            raise RuntimeError('boom')
        handled.append(result)
    pair = make_pair(process=process)
    pair.start(asyncio.Event())
    pair.queue.put_nowait('bad')
    pair.queue.put_nowait('good')
    await wait_for(lambda: handled == ['good'])
    assert 'Cog :: error processing dispatch result' in caplog.text
    await pair.stop()


@pytest.mark.asyncio()
async def test_stop_cancels_the_loops_and_the_pods_drain_reads_them_as_stopped():
    pair = make_pair()
    pair.start(asyncio.Event())
    await asyncio.sleep(0)
    tasks = list(pair.tasks)
    await pair.stop()
    assert all(task.done() for task in tasks)
    assert not pair.tasks
    # Stopping them is not what marks them stopped (a loop that died for another reason should go stalled);
    # the pod's drain does
    assert LOOP_HEALTH.get(LOOP_MARKOV_CHECK).status == 'ok'
    POD_LIFECYCLE.advance(Phase.DRAINING)
    assert LOOP_HEALTH.get(LOOP_MARKOV_CHECK).status == 'stopped'
    assert LOOP_HEALTH.get(LOOP_MARKOV_RESULT).status == 'stopped'


@pytest.mark.asyncio()
async def test_stop_lets_the_result_in_hand_finish_and_takes_no_other():
    '''A markov write under way at SIGTERM completes; what is queued waits for the next pod.'''
    gate = asyncio.Event()
    handled = []

    async def process(result):
        await gate.wait()
        handled.append(result)
    pair = make_pair(process=process)
    pair.start(asyncio.Event())
    pair.queue.put_nowait('first')
    pair.queue.put_nowait('second')
    await asyncio.sleep(0.01)
    stopping = asyncio.create_task(pair.stop())
    await asyncio.sleep(0.01)
    assert not stopping.done()
    gate.set()
    await stopping
    assert handled == ['first']


@pytest.mark.asyncio()
async def test_stop_cancels_a_result_that_outlasts_the_grace(caplog):
    async def process(_result):
        await asyncio.Event().wait()
    pair = make_pair(process=process, grace=0.01)
    pair.start(asyncio.Event())
    pair.queue.put_nowait('stuck')
    await asyncio.sleep(0.01)
    tasks = list(pair.tasks)
    with caplog.at_level('WARNING'):
        await pair.stop()
    assert all(task.done() for task in tasks)
    assert 'Cog result loop :: drain budget of 0s spent, cancelling 1 task(s) mid-work' in caplog.text


@pytest.mark.asyncio()
async def test_stop_before_start_does_nothing():
    pair = make_pair()
    await pair.stop()
    assert not pair.tasks


@pytest.mark.asyncio()
async def test_the_request_loop_runs_until_the_pod_stops():
    calls = []

    async def request():
        calls.append(1)
        await asyncio.sleep(0)
    pair = make_pair(request=request)
    stop_event = asyncio.Event()
    pair.start(stop_event)
    await wait_for(lambda: len(calls) >= 2)
    stop_event.set()
    await pair.stop()


@pytest.mark.asyncio
async def test_queue_depth_reports_the_result_queue():
    pair = make_pair()
    stop_event = asyncio.Event()
    pair.start(stop_event)
    pair.queue.put_nowait('a')
    pair.queue.put_nowait('b')
    assert queue_depth_of(LOOP_MARKOV_RESULT) == 2
    stop_event.set()
    await pair.stop()


@pytest.mark.asyncio
async def test_the_result_queue_reports_an_oldest_wait_of_its_head():
    '''Every queue reports one: 0 for an empty queue, and a reading (from the watched head) for a full one.'''
    pair = make_pair()
    stop_event = asyncio.Event()
    pair.start(stop_event)
    assert oldest_wait_of(LOOP_MARKOV_RESULT) == 0.0
    pair.queue.put_nowait('a')
    assert oldest_wait_of(LOOP_MARKOV_RESULT) == 0.0
    assert pair.queue.head() == 'a'
    stop_event.set()
    await pair.stop()


@pytest.mark.asyncio()
async def test_history_requester_submits_a_history_request_for_the_cog():
    dispatcher = make_dispatcher()
    await history_requester(dispatcher, 'markov')(1, 2, limit=5, after_message_id=9)
    request = dispatcher.submit_request.await_args.args[0]
    assert request == FetchChannelHistoryRequest(guild_id=1, channel_id=2, limit=5, cog_name='markov',
                                                 after_message_id=9, span_context=request.span_context)


@pytest.mark.asyncio()
async def test_history_requester_defaults_match_the_cogs():
    dispatcher = make_dispatcher()
    await history_requester(dispatcher, 'markov')(1, 2)
    request = dispatcher.submit_request.await_args.args[0]
    assert (request.limit, request.after, request.oldest_first) == (100, None, True)


@pytest.mark.asyncio()
async def test_emojis_requester_submits_an_emoji_request_for_the_cog():
    dispatcher = make_dispatcher()
    await emojis_requester(dispatcher, 'markov')(1, max_retries=5)
    request = dispatcher.submit_request.await_args.args[0]
    assert request == FetchGuildEmojisRequest(guild_id=1, cog_name='markov', max_retries=5,
                                              span_context=request.span_context)


def test_nothing_runs_unless_included():
    assert not build_dispatch_loops({}, make_dispatcher(), MagicMock(), MagicMock(), LOGGER)
    assert not build_dispatch_loops({'general': {'include': {'markov': False}}}, make_dispatcher(),
                                    MagicMock(), MagicMock(), LOGGER)


def test_only_the_included_loops_are_built():
    markov = build_dispatch_loops({'general': {'include': {'markov': True}}}, make_dispatcher(), MagicMock(), MagicMock(), LOGGER)
    assert [(pair.cog_name, pair.check_job, pair.result_job) for pair in markov] == [
        (COG_MARKOV, LOOP_MARKOV_CHECK, LOOP_MARKOV_RESULT)]
    assert markov[0].sleep_interval == 300.0


def test_the_markov_loop_takes_its_config_and_delete_messages_is_not_built_here():
    loops = build_dispatch_loops(INCLUDE_BOTH, make_dispatcher(), MagicMock(), MagicMock(), LOGGER)
    assert len(loops) == 1
    markov = loops[0]
    assert (markov.cog_name, markov.sleep_interval) == (COG_MARKOV, 7)
    loop = markov.request.__self__
    assert (loop.loop_sleep_interval, loop.message_check_limit, loop.history_retention_days) == (7, 5, 9)


@pytest.mark.asyncio()
async def test_markov_results_are_routed_by_type(mocker):
    emojis = mocker.patch.object(MarkovLoop, 'process_emojis_result', new_callable=AsyncMock)
    history = mocker.patch.object(MarkovLoop, 'process_history_result', new_callable=AsyncMock)
    markov = build_dispatch_loops(INCLUDE_BOTH, make_dispatcher(), MagicMock(), MagicMock(), LOGGER)[0]
    emoji_result = GuildEmojisResult(guild_id=1, emojis=[])
    history_result = ChannelHistoryResult(guild_id=1, channel_id=2, messages=[])
    for result in (emoji_result, history_result, 'something else'):
        await markov.process(result)
    emojis.assert_awaited_once_with(emoji_result)
    history.assert_awaited_once_with(history_result)


@pytest.mark.asyncio()
async def test_the_scan_takes_the_markov_lease_for_one_interval():
    lease = MagicMock()
    lease.acquire = AsyncMock(return_value=True)
    markov = build_dispatch_loops(INCLUDE_BOTH, make_dispatcher(), MagicMock(), lease, LOGGER)[0]
    assert await markov.request.__self__.take_lease() is True
    lease.acquire.assert_awaited_once_with(LEASE_MARKOV, 7)


@pytest.mark.asyncio()
async def test_the_loop_reports_closed_only_once_stopped():
    pair = make_pair()
    assert not pair.is_closed()
    await pair.wait_until_ready()
    stop_event = asyncio.Event()
    pair.start(stop_event)
    assert not pair.is_closed()
    stop_event.set()
    assert pair.is_closed()
    await pair.stop()
