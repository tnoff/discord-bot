'''
The pod skeleton's contract: what starting, draining and closing mean, the same for every pod.

The draining tests are the point of the file. DRAINING stops every worker taking new work and does not end until
every worker has finished the run it was on.
'''
import asyncio
import signal
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from discord_core.cli._lib import pod_runner
from discord_core.cli._lib.pod_runner import PodSpec, Worker, run_pod
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase


@pytest.fixture(autouse=True, name='seam')
def _seam():
    '''Keep the real meter out of the lifecycle gauges, and the seam checks off the network.'''
    with patch('discord_core.utils.pod_lifecycle.create_observable_gauge'), \
            patch.object(pod_runner, 'start_seam_checks') as seam:
        yield seam


@pytest.fixture(autouse=True)
def clean_registry():
    '''Keep the process-wide registries clean around each test.'''
    LOOP_HEALTH.reset()
    POD_LIFECYCLE.reset()
    yield
    LOOP_HEALTH.reset()
    POD_LIFECYCLE.reset()


def _server(events=None, name='server'):
    '''A fake HTTP server that notes in ``events`` when it starts serving and when it has drained.'''
    server = MagicMock()
    server.serve = AsyncMock(side_effect=lambda: events.append(f'{name} serving') if events is not None else None)
    server.drain_and_stop = AsyncMock(side_effect=lambda: events.append(f'{name} drained') if events is not None else None)
    return server


def _redis(events=None):
    '''A RedisManager stand-in that notes when it starts and closes.'''
    manager = MagicMock()
    manager.start = AsyncMock(side_effect=lambda: events.append('redis started') if events is not None else None)
    manager.close = AsyncMock(side_effect=lambda: events.append('redis closed') if events is not None else None)
    return manager


def _terminate_after(signals, delay=0.0):
    '''A coroutine that delivers SIGTERM to the pod, as Kubernetes does.'''
    async def trigger():
        await asyncio.sleep(delay)
        signals[signal.SIGTERM](signal.SIGTERM, None)
    return trigger()


@pytest.mark.asyncio
async def test_startup_runs_in_order_and_the_pod_walks_the_lifecycle(captured_signals):
    '''Redis, the start steps, the seam probes, then the servers and workers; RUNNING only once they are up.'''
    events = []
    phases = {}
    redis = _redis(events)
    http = _server(events)
    health = _server(events, 'health')

    async def sweep():
        events.append('sweep')
        phases['on_start'] = POD_LIFECYCLE.phase

    def start(_stop, _health):
        phases['worker start'] = POD_LIFECYCLE.phase
        events.append('worker started')
        return [_terminate_after(captured_signals)]

    http.drain_and_stop = AsyncMock(side_effect=lambda: phases.setdefault('drain', POD_LIFECYCLE.phase))
    closer = AsyncMock(side_effect=lambda: phases.setdefault('close', POD_LIFECYCLE.phase))
    redis.close = AsyncMock(side_effect=lambda: phases.setdefault('redis close', POD_LIFECYCLE.phase))

    await asyncio.wait_for(run_pod(PodSpec(
        'search', redis_manager=redis, health_server=health, servers=[http], workers=[Worker('loop', start)],
        on_start=[sweep], closers=[closer])), timeout=5)

    assert events[:2] == ['redis started', 'sweep']
    assert phases == {'on_start': Phase.STARTING, 'worker start': Phase.STARTING, 'drain': Phase.DRAINING,
                      'close': Phase.CLOSING, 'redis close': Phase.CLOSING}
    assert POD_LIFECYCLE.phase == Phase.STOPPED
    [observation] = POD_LIFECYCLE.observations()
    assert observation.attributes == {'pod': 'search'}
    health.serve.assert_awaited_once()
    http.serve.assert_awaited_once()
    health.track_servers.assert_called_once_with([http])


@pytest.mark.asyncio
async def test_a_pod_with_nothing_but_a_name_still_runs_and_stops(captured_signals):
    '''No redis, health server, servers or workers: the skeleton alone starts and drains.'''
    async def trigger_soon():
        await asyncio.sleep(0)
        captured_signals[signal.SIGINT](signal.SIGINT, None)

    task = asyncio.create_task(trigger_soon())
    await asyncio.wait_for(run_pod(PodSpec('bare')), timeout=5)
    await task
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio
async def test_workers_are_told_to_stop_before_the_pod_is_draining(captured_signals):
    '''The stop event is set by the time the pod reads DRAINING, so no worker claims another item after it.'''
    seen = {}

    def start(stop, _health):
        async def worker():
            await stop.wait()
            seen['phase when told to stop'] = POD_LIFECYCLE.phase
        return [worker(), _terminate_after(captured_signals)]

    await asyncio.wait_for(run_pod(PodSpec('p', workers=[Worker('loop', start)])), timeout=5)
    # The signal handler sets the event, then run_pod advances: a worker waking on it sees RUNNING or DRAINING,
    # never STARTING, and the event is set in both.
    assert seen['phase when told to stop'] in (Phase.RUNNING, Phase.DRAINING)


@pytest.mark.asyncio
@pytest.mark.usefixtures('captured_signals')
async def test_a_startup_failure_still_stops_workers_and_drains():
    '''If a step fails before RUNNING the stop event is set anyway, so nothing already started keeps taking work.'''
    http = _server()
    stop_seen = []

    def start(stop, _health):
        async def worker():
            await stop.wait()
            stop_seen.append(stop.is_set())
        return [worker()]

    async def broken():
        raise RuntimeError('boom')

    spec = PodSpec('p', servers=[http], workers=[Worker('loop', start)], on_start=[broken])
    with pytest.raises(RuntimeError, match='boom'):
        await run_pod(spec)
    # The worker was never started (on_start failed first), and the pod still drained and stopped.
    assert not stop_seen
    http.drain_and_stop.assert_awaited_once()
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio
@pytest.mark.usefixtures('captured_signals')
async def test_a_failure_while_starting_workers_stops_the_ones_already_started():
    '''A later worker failing to start sets the stop event for an earlier one, which then finishes and is awaited.'''
    finished = []

    def first(stop, _health):
        async def worker():
            await stop.wait()
            finished.append('first')
        return [worker()]

    def second(_stop, _health):
        raise RuntimeError('second broke')

    spec = PodSpec('p', workers=[Worker('first', first), Worker('second', second)])
    with pytest.raises(RuntimeError, match='second broke'):
        await run_pod(spec)
    assert finished == ['first']


@pytest.mark.asyncio
async def test_a_queue_worker_takes_nothing_new_once_draining_and_the_pod_waits_for_its_item(captured_signals):
    '''
    The rule, end to end. A worker is holding item 1 when SIGTERM lands and item 2 is waiting. Item 1 finishes,
    item 2 is never claimed, and nothing closes until item 1 is done.
    '''
    events = []
    queue = ['item 2']
    release = asyncio.Event()
    redis = _redis(events)

    def start(stop, _health):
        async def worker():
            events.append('claimed item 1')
            await release.wait()
            events.append('finished item 1')
            while not stop.is_set():
                if queue:
                    events.append(f'claimed {queue.pop()}')
                await asyncio.sleep(0)
        return [worker(), _terminate_after(captured_signals), _release_soon(release)]

    async def _release_soon(gate):
        await asyncio.sleep(0.05)
        gate.set()

    await asyncio.wait_for(run_pod(PodSpec(
        'p', redis_manager=redis, workers=[Worker('loop', start)], closers=[AsyncMock(
            side_effect=lambda: events.append('client closed'))])), timeout=5)

    assert events == ['redis started', 'claimed item 1', 'finished item 1', 'client closed', 'redis closed']
    assert queue == ['item 2']


@pytest.mark.asyncio
async def test_requests_are_refused_before_the_workers_are_told_to_stop(captured_signals):
    '''
    No request is accepted after a worker has stopped taking work. The workers' event is the pod's own, set only
    once every server is refusing, even though SIGTERM has already landed by then.
    '''
    events = []
    server = _server()
    server.start_draining = MagicMock(side_effect=lambda: events.append('server refusing'))

    def start(stop, _health):
        async def worker():
            await stop.wait()
            events.append('worker told to stop')
        return [worker(), _terminate_after(captured_signals)]

    await asyncio.wait_for(run_pod(PodSpec('p', servers=[server], workers=[Worker('loop', start)])), timeout=5)
    assert events == ['server refusing', 'worker told to stop']


@pytest.mark.asyncio
async def test_together_drains_the_server_and_the_workers_side_by_side(captured_signals):
    '''Neither waits for the other: both are under way before either finishes.'''
    events = []
    server = _server()

    async def slow_server():
        events.append('server draining')
        await asyncio.sleep(0.02)
        events.append('server drained')
    server.drain_and_stop = slow_server

    def start(stop, _health):
        async def worker():
            await stop.wait()
            events.append('worker draining')
            await asyncio.sleep(0.02)
            events.append('worker finished')
        return [worker(), _terminate_after(captured_signals)]

    await asyncio.wait_for(run_pod(PodSpec('p', servers=[server], workers=[Worker('loop', start)])), timeout=5)
    assert set(events[:2]) == {'server draining', 'worker draining'}
    assert set(events[2:]) == {'server drained', 'worker finished'}


@pytest.mark.asyncio
async def test_a_worker_past_its_budget_is_cancelled_and_the_pod_still_stops(captured_signals):
    '''The budget is per worker: a stuck worker is cancelled (and logged) while a quick one is left to finish.'''
    cancelled = []

    def stuck(_stop, _health):
        async def worker():
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                cancelled.append('stuck')
                raise
        return [worker(), _terminate_after(captured_signals)]

    def quick(stop, _health):
        async def worker():
            await stop.wait()
            await asyncio.sleep(0.02)
            cancelled.append('quick finished')
        return [worker()]

    with patch.object(pod_runner, 'logger'):
        await asyncio.wait_for(run_pod(PodSpec('p', workers=[
            Worker('stuck', stuck, drain_seconds=0.05), Worker('quick', quick, drain_seconds=5)])), timeout=5)
    assert sorted(cancelled) == ['quick finished', 'stuck']


@pytest.mark.asyncio
async def test_after_drain_runs_once_drained_and_before_the_clients_close(captured_signals):
    '''Clean-up that needs the clients open runs after the drain and before CLOSING.'''
    events = []
    server = _server()
    server.drain_and_stop = AsyncMock(side_effect=lambda: events.append('drained'))

    def start(_stop, _health):
        return [_terminate_after(captured_signals)]

    await asyncio.wait_for(run_pod(PodSpec(
        'p', servers=[server], workers=[Worker('loop', start)],
        after_drain=[AsyncMock(side_effect=lambda: events.append(f'after drain in {POD_LIFECYCLE.phase.name}'))],
        closers=[AsyncMock(side_effect=lambda: events.append(f'closed in {POD_LIFECYCLE.phase.name}'))])), timeout=5)
    assert events == ['drained', 'after drain in DRAINING', 'closed in CLOSING']


@pytest.mark.asyncio
async def test_each_worker_is_registered_for_health_under_its_own_name(captured_signals, seam):
    '''A worker gets a LoopHealth entry under its name, which is what worker_healthy reports, so none can run unwatched.'''
    health_seen = {}

    def start(_stop, health):
        health_seen['plain'] = health
        return [_terminate_after(captured_signals)]

    def start_slow(_stop, health):
        health_seen['slow'] = health
        return []

    await asyncio.wait_for(run_pod(PodSpec('p', workers=[
        Worker('plain', start),
        Worker('slow', start_slow, interval_seconds=600)])), timeout=5)

    assert health_seen['plain'] is LOOP_HEALTH.get('plain')
    assert health_seen['slow'] is LOOP_HEALTH.get('slow')
    # A slow worker gets three missed runs, not the default window.
    assert health_seen['slow'].stale_after_seconds == 1800
    seam.assert_called_once_with()


@pytest.mark.asyncio
async def test_a_worker_that_does_not_gate_registers_as_one(captured_signals):
    '''``gating=False`` reaches the registry, for a plain worker and one on a slow interval alike.'''
    def start(_stop, _health):
        return [_terminate_after(captured_signals)]

    await asyncio.wait_for(run_pod(PodSpec('p', workers=[
        Worker('plain', start, gating=False),
        Worker('slow', lambda _stop, _health: [], interval_seconds=600, gating=False),
        Worker('core', lambda _stop, _health: [])])), timeout=5)

    assert [LOOP_HEALTH.get(name).gating for name in ('plain', 'slow', 'core')] == [False, False, True]


@pytest.mark.asyncio
async def test_an_unwatched_worker_registers_nothing_but_is_still_started_and_drained(captured_signals):
    '''A poller (or a worker that registers its own health) gets no entry from the runner.'''
    seen = {}

    def start(stop, health):
        seen['health'] = health

        async def poller():
            await stop.wait()
            seen['stopped'] = True
        return [poller(), _terminate_after(captured_signals)]

    await asyncio.wait_for(run_pod(PodSpec('p', workers=[Worker('poller', start, watched=False)])), timeout=5)
    assert seen == {'health': None, 'stopped': True}
    assert LOOP_HEALTH.get('poller') is None


@pytest.mark.asyncio
async def test_a_worker_that_owns_its_tasks_is_started_and_stopped_by_the_pod(captured_signals):
    '''start returns nothing; its stop is awaited at the drain, once the servers are refusing, and before closing.'''
    events = []
    server = _server()
    server.start_draining = MagicMock(side_effect=lambda: events.append('server refusing'))

    def start(_stop, _health):
        events.append('owner started')
        asyncio.get_running_loop().call_soon(captured_signals[signal.SIGTERM], signal.SIGTERM, None)

    async def stop():
        await asyncio.sleep(0.01)
        events.append('owner stopped')

    closer = AsyncMock(side_effect=lambda: events.append('closed'))
    await asyncio.wait_for(run_pod(PodSpec('p', servers=[server], closers=[closer], workers=[
        Worker('owner', start, watched=False, stop=stop)])), timeout=5)
    assert events == ['owner started', 'server refusing', 'owner stopped', 'closed']


@pytest.mark.asyncio
async def test_a_stop_that_outlives_the_budget_is_logged_and_the_pod_moves_on(captured_signals):
    '''The budget bounds a worker's own stop as it does its tasks.'''
    def start(_stop, _health):
        asyncio.get_running_loop().call_soon(captured_signals[signal.SIGTERM], signal.SIGTERM, None)

    async def stuck_stop():
        await asyncio.sleep(60)

    with patch.object(pod_runner, 'logger') as log:
        await asyncio.wait_for(run_pod(PodSpec('p', workers=[
            Worker('owner', start, watched=False, stop=stuck_stop, drain_seconds=0.05)])), timeout=5)
    assert 'stop did not finish' in log.warning.call_args.args[0]
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio
async def test_contexts_are_entered_before_the_start_steps_and_left_after_the_closers(captured_signals):
    '''A bot's `async with` brackets the pod: set up before anything starts, torn down after the clients close.'''
    events = []

    @asynccontextmanager
    async def bot():
        events.append('entered')
        try:
            yield
        finally:
            events.append(f'left in {POD_LIFECYCLE.phase.name}')

    def start(_stop, _health):
        events.append('worker started')
        return [_terminate_after(captured_signals)]

    await asyncio.wait_for(run_pod(PodSpec(
        'p', contexts=[bot()], workers=[Worker('loop', start)],
        on_start=[AsyncMock(side_effect=lambda: events.append('on start'))],
        closers=[AsyncMock(side_effect=lambda: events.append('closed'))])), timeout=5)
    assert events == ['entered', 'on start', 'worker started', 'closed', 'left in CLOSING']


@pytest.mark.asyncio
async def test_a_pod_that_is_not_ready_until_told_stays_starting_until_it_advances_itself(captured_signals):
    '''The gateway is ready when its bot is, not when its tasks are scheduled: the runner leaves RUNNING to it.'''
    seen = {}

    def start(_stop, _health):
        async def connect_then_stop():
            await asyncio.sleep(0)
            seen['before'] = POD_LIFECYCLE.phase
            POD_LIFECYCLE.advance(Phase.RUNNING)
            seen['after'] = POD_LIFECYCLE.phase
            captured_signals[signal.SIGTERM](signal.SIGTERM, None)
        return [connect_then_stop()]

    await asyncio.wait_for(run_pod(PodSpec('p', workers=[Worker('bot', start, watched=False)],
                                           advance_running=False)), timeout=5)
    assert seen == {'before': Phase.STARTING, 'after': Phase.RUNNING}
    assert POD_LIFECYCLE.phase == Phase.STOPPED


def _binding_server(serving_after=0.02):
    '''A fake server that is not accepting requests until ``serving_after`` seconds after it starts to serve.'''
    server = _server()
    server.is_serving = False

    async def serve():
        await asyncio.sleep(serving_after)
        server.is_serving = True
    server.serve = serve
    return server


@pytest.mark.asyncio
async def test_running_waits_for_the_servers_to_be_bound(captured_signals):
    '''The lifecycle reads STARTING until every server is accepting requests, and RUNNING from then on.'''
    server = _binding_server()
    health = _binding_server(serving_after=0.04)
    seen = []

    def start(_stop, _health):
        async def watcher():
            seen.append(POD_LIFECYCLE.phase)
            while not (server.is_serving and health.is_serving):
                await asyncio.sleep(0.005)
            await asyncio.sleep(0.05)
            seen.append(POD_LIFECYCLE.phase)
            captured_signals[signal.SIGTERM](signal.SIGTERM, None)
        return [watcher()]

    await asyncio.wait_for(run_pod(PodSpec(
        'p', health_server=health, servers=[server], workers=[Worker('loop', start)])), timeout=5)
    assert seen == [Phase.STARTING, Phase.RUNNING]


@pytest.mark.asyncio
async def test_a_pod_told_to_stop_while_starting_never_reads_running(captured_signals):
    '''A SIGTERM before the server is bound ends the wait: the pod goes STARTING to DRAINING without RUNNING.'''
    server = _binding_server(serving_after=60)
    phases = []
    server.drain_and_stop = AsyncMock(side_effect=lambda: phases.append(POD_LIFECYCLE.phase))

    def start(_stop, _health):
        return [_terminate_after(captured_signals, 0.02)]

    with patch.object(POD_LIFECYCLE, 'advance', wraps=POD_LIFECYCLE.advance) as advance:
        await asyncio.wait_for(run_pod(PodSpec('p', servers=[server], workers=[Worker('loop', start)])), timeout=5)
    assert Phase.RUNNING not in [call.args[0] for call in advance.call_args_list]
    assert phases == [Phase.DRAINING]


@pytest.mark.asyncio
@pytest.mark.usefixtures('captured_signals')
async def test_a_server_that_cannot_bind_ends_the_pod_and_the_failure_is_raised():
    '''A serve() that raises (the port is taken) is not left to die unseen: the pod drains and exits with the error.'''
    server = _server()
    server.is_serving = False
    server.serve = AsyncMock(side_effect=OSError('address already in use'))
    stopped = []

    def start(stop, _health):
        async def worker():
            await stop.wait()
            stopped.append('worker stopped')
        return [worker()]

    with pytest.raises(OSError, match='address already in use'):
        await asyncio.wait_for(run_pod(PodSpec('p', servers=[server], workers=[Worker('loop', start)])), timeout=5)
    server.drain_and_stop.assert_awaited_once()
    assert stopped == ['worker stopped']
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio
@pytest.mark.usefixtures('captured_signals')
async def test_a_health_server_that_cannot_bind_ends_the_pod():
    '''The health server is watched like any other: a pod no probe can reach is not left running.'''
    health = _server()
    health.is_serving = False
    health.serve = AsyncMock(side_effect=OSError('address already in use'))
    with pytest.raises(OSError, match='address already in use'):
        await asyncio.wait_for(run_pod(PodSpec('p', health_server=health)), timeout=5)
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio
@pytest.mark.usefixtures('captured_signals')
async def test_a_worker_that_raises_out_of_its_loop_ends_the_pod():
    '''An essential worker that dies takes the pod down, drained in order, rather than leaving it RUNNING without it.'''
    closed = []

    def start(_stop, _health):
        async def worker():
            await asyncio.sleep(0.01)
            raise RuntimeError('the loop is gone')
        return [worker()]

    with pytest.raises(RuntimeError, match='the loop is gone'):
        await asyncio.wait_for(run_pod(PodSpec(
            'p', workers=[Worker('loop', start)], closers=[AsyncMock(side_effect=lambda: closed.append('closed'))])),
            timeout=5)
    assert closed == ['closed']
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio
async def test_a_worker_that_is_not_essential_fails_without_ending_the_pod(captured_signals):
    '''A one-shot startup job that raises is logged; the pod keeps running until it is told to stop.'''
    def start(_stop, _health):
        async def once():
            raise RuntimeError('resume failed')
        return [once(), _terminate_after(captured_signals, 0.05)]

    with patch.object(pod_runner, 'logger') as log:
        await asyncio.wait_for(run_pod(PodSpec('p', workers=[Worker('once', start, watched=False, essential=False)])),
                               timeout=5)
    assert any('once worker failed' in call.args[0] % call.args[1:] for call in log.error.call_args_list)
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio
async def test_a_task_that_fails_while_the_pod_is_stopping_is_logged_and_not_raised(captured_signals):
    '''Once the stop event is set the pod is already ending: what a task raises on the way out is not a new failure.'''
    def start(stop, _health):
        async def worker():
            await stop.wait()
            raise RuntimeError('broke while draining')
        return [worker(), _terminate_after(captured_signals)]

    with patch.object(pod_runner, 'logger') as log:
        await asyncio.wait_for(run_pod(PodSpec('p', workers=[Worker('loop', start)])), timeout=5)
    assert log.error.called
