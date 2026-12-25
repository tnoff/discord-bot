'''Tests for the standalone search CLI entrypoint (the shared search pod).'''
import asyncio
import signal
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock

import pytest

# RedisManager + the health server are constructed by the shared worker-pod
# scaffolding now (cli/_lib/worker_pod.py), so that is where they are patched.
from discord_core.cli._lib import pod_runner, worker_pod
from discord_core.utils import otel
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase, PodName

from discord_search.workers.search_input_queue import SearchInputQueue
from discord_search.workers.search_input_worker import SearchInputWorker
from discord_search.workers.search_track_worker import SearchTrackWorker
from discord_search.cli import search as search_cli
from discord_search.servers.composite_server import CompositeHttpServer

from testing.worker_pod_cli_support import (
    GeneralConfig, WorkerPodCliSuite, assert_pod_served, health_server_mock, shutdown_mocks,
)
from testing.signal_support import capture_signals, fire_sigterm
from testing.loop_lag_support import runs_beside_the_loop_lag_monitor
from testing.fakes.broker_mock import enqueue_broker_mock
from testing.helpers import fake_context, fake_media_download  # pylint: disable=unused-import


def _settings(*, broker_url='http://broker:8081', extra_download=None, extra_general=None):
    '''Build a minimal raw settings dict for run().'''
    download = dict(extra_download or {})
    general = dict(extra_general or {})
    return {
        'general': general,
        'music': {
            'broker_client': {'url': broker_url},
            'download': download,
        },
    }


def _patch_collaborators(mocker):
    '''Patch every constructor/helper run() touches; return the mocks.'''
    return {
        'setup_observability': mocker.patch.object(search_cli, 'setup_observability'),
        'RedisManager': mocker.patch.object(worker_pod, 'RedisManager'),
        'HttpBrokerClient': mocker.patch.object(search_cli, 'HttpBrokerClient'),
        'YoutubeMusicClient': mocker.patch.object(search_cli, 'YoutubeMusicClient'),
        'RedisYoutubeMusicSearchWorker': mocker.patch.object(
            search_cli, 'RedisYoutubeMusicSearchWorker'),
        'YoutubeMusicSearchHttpServer': mocker.patch.object(
            search_cli, 'YoutubeMusicSearchHttpServer'),
        'MediaSearchHttpServer': mocker.patch.object(search_cli, 'MediaSearchHttpServer'),
        'RedisPingHealthServer': mocker.patch.object(worker_pod, 'RedisPingHealthServer'),
        'SearchMetrics': mocker.patch.object(search_cli, 'SearchMetrics'),
        'ExpansionMetrics': mocker.patch.object(search_cli, 'ExpansionMetrics'),
        'YoutubeMusicSearchDriver': mocker.patch.object(search_cli, 'YoutubeMusicSearchDriver'),
        'run_search': mocker.patch.object(search_cli, 'run_search'),
    }


class TestSearchCli(WorkerPodCliSuite):
    '''The shared worker-pod CLI cases, against the search pod.'''
    cli = search_cli
    run_loop_mock = 'run_search'

    def patch_collaborators(self, mocker):
        return _patch_collaborators(mocker)

    def settings(self):
        return _settings()

    def make_runner(self, mocker, run):
        driver = mocker.Mock()
        driver.run_once = run
        return driver

    async def drive(self, runner, stop_event, log, health):
        await search_cli._drive_search(runner, stop_event, log, health)  # pylint: disable=protected-access

    def runner_run(self, runner):
        return runner.run_once


def test_run_wires_collaborators(mocker):
    '''run() builds redis/broker/worker/server/driver and calls run_search.'''
    mocks = _patch_collaborators(mocker)
    redis_manager = mocks['RedisManager'].from_general_config.return_value
    broker_client = mocks['HttpBrokerClient'].return_value
    worker = mocks['RedisYoutubeMusicSearchWorker'].return_value
    server = mocks['YoutubeMusicSearchHttpServer'].return_value
    driver = mocks['YoutubeMusicSearchDriver'].return_value

    general = GeneralConfig()
    search_cli.run(_settings(), general)

    mocks['setup_observability'].assert_called_once_with(general, PodName.SEARCH)
    mocks['RedisManager'].from_general_config.assert_called_once_with(general)
    # No bucket_name: the search pod never checks media out of S3.
    mocks['HttpBrokerClient'].assert_called_once_with('http://broker:8081')

    # Worker wiring: the injected ytmusic client + redis manager + backoff defaults.
    worker_args, worker_kwargs = mocks['RedisYoutubeMusicSearchWorker'].call_args
    assert worker_args[1] is mocks['YoutubeMusicClient'].return_value
    assert worker_args[3] == 30  # youtube_wait_period_minimum
    assert worker_args[4] == 10  # youtube_wait_period_max_variance
    assert worker_kwargs['redis_manager'] is redis_manager

    # The driver pops straight off the worker (no client indirection in the pod)
    # and reports back through the HTTP broker client.
    driver_args, driver_kwargs = mocks['YoutubeMusicSearchDriver'].call_args
    assert driver_args[0] is worker
    assert driver_args[1] is broker_client
    assert driver_kwargs['max_retries'] == 3
    assert driver_kwargs['queue_priority'] == {}

    # Server wiring: worker + default port 8084 + default host.
    server_args, server_kwargs = mocks['YoutubeMusicSearchHttpServer'].call_args
    assert server_args[0] is worker
    assert server_kwargs['port'] == 8084
    assert server_kwargs['host'] == '0.0.0.0'

    mocks['SearchMetrics'].assert_called_once_with(worker)
    # No monitoring -> no health server.
    mocks['RedisPingHealthServer'].assert_not_called()
    # What run_search receives is the composite, not the ytmusic server: the pod
    # binds once and fronts both route families from it.
    run_args, run_kwargs = mocks['run_search'].call_args
    assert run_args[0] is driver
    composite = run_args[1]
    assert isinstance(composite, CompositeHttpServer)
    assert run_args[2] is None
    assert run_args[3] is redis_manager
    assert run_args[4] is mocks['SearchMetrics'].return_value
    # broker_client is forwarded so the drain path can close its session, and the
    # worker so the pod can sweep stale guild blocks before it serves.
    # No music.download_client.url in these settings, so the pod does not consume `!play` inputs.
    expansion_metrics = mocks['ExpansionMetrics'].return_value
    assert run_kwargs == {'broker_client': broker_client, 'worker': worker, 'expansion': None,
                          'expansion_metrics': expansion_metrics}

    # Both families are fronted on the one bind, and marking the composite up
    # marks each child up with it -- otherwise their heartbeats read 0 on a
    # healthy pod, which is the whole reason CompositeHttpServer exists.
    media_args, media_kwargs = mocks['MediaSearchHttpServer'].call_args
    assert media_args[0] is not None
    assert isinstance(media_kwargs.pop('input_sink'), SearchInputQueue)
    assert media_kwargs == {'host': '0.0.0.0', 'port': 8084}
    composite.set_serving(True)
    server.set_serving.assert_called_with(True)
    mocks['MediaSearchHttpServer'].return_value.set_serving.assert_called_with(True)


def test_media_search_routes_get_the_configured_credentials(mocker):
    '''Provider credentials off music.download reach the media-search client.'''
    mocks = _patch_collaborators(mocker)
    build = mocker.patch.object(search_cli, 'build_media_search_client')
    search_cli.run(_settings(extra_download={
        'spotify_credentials': {'client_id': 'cid', 'client_secret': 'secret'},
        'youtube_api_key': 'ytkey',
    }), GeneralConfig())
    build.assert_called_once_with(spotify_client_id='cid', spotify_client_secret='secret',
                                  youtube_api_key='ytkey')
    assert mocks['run_search'].called


def test_media_search_credentials_are_optional(mocker):
    '''
    A pod with no provider credentials still serves the routes.

    The route then answers MISSING_CREDENTIALS, which the cog renders into the
    same message a credential-less bot shows today -- so "are credentials
    configured" stays a question the pod answers rather than one the bot guesses.
    '''
    _patch_collaborators(mocker)
    build = mocker.patch.object(search_cli, 'build_media_search_client')
    search_cli.run(_settings(), GeneralConfig())
    build.assert_called_once_with(spotify_client_id=None, spotify_client_secret=None,
                                  youtube_api_key=None)


def test_run_forwards_backoff_and_retry_config(mocker):
    '''music.download backoff / retry / failure-tracking config reaches the worker.'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_download={
        'youtube_wait_period_minimum': 45,
        'youtube_wait_period_max_variance': 20,
        'max_youtube_music_search_retries': 5,
        'failure_tracking_max_size': 42,
        'failure_tracking_max_age_seconds': 900,
    })
    search_cli.run(settings, GeneralConfig())

    worker_args, _ = mocks['RedisYoutubeMusicSearchWorker'].call_args
    assert worker_args[3] == 45
    assert worker_args[4] == 20
    failure_queue = worker_args[2]
    assert failure_queue.queue.maxsize == 42
    assert failure_queue.max_age_seconds == 900
    assert mocks['YoutubeMusicSearchDriver'].call_args.kwargs['max_retries'] == 5


def test_run_forwards_server_queue_priority(mocker):
    '''
    Guild priorities reach the driver, so a retried request keeps its priority.

    The re-enqueue happens on the pod now, out of reach of the cog's own priority
    map — without this a prioritised guild's retries would silently drop to the
    default bucket.
    '''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_download={'server_queue_priority': [
        {'server_id': '42', 'priority': 1},
        {'server_id': 77, 'priority': 5},
    ]})
    search_cli.run(settings, GeneralConfig())
    assert mocks['YoutubeMusicSearchDriver'].call_args.kwargs['queue_priority'] == {42: 1, 77: 5}


def test_run_respects_configured_server_host_and_port(mocker):
    '''general.search_server overrides host/port.'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_general={'search_server': {'host': '127.0.0.1', 'port': 9099}})
    search_cli.run(settings, GeneralConfig())
    _, server_kwargs = mocks['YoutubeMusicSearchHttpServer'].call_args
    assert server_kwargs['host'] == '127.0.0.1'
    assert server_kwargs['port'] == 9099


def _shutdown_collaborators(mocker):
    '''Build the async collaborator mocks main_loop drives.'''
    redis_manager, server, metrics = shutdown_mocks(mocker)
    driver = mocker.Mock()

    async def _run_once(evt):
        # Block on the shutdown event so the driver task doesn't busy-loop.
        await evt.wait()

    driver.run_once = _run_once
    return driver, server, redis_manager, metrics


@pytest.mark.asyncio
async def test_main_loop_shutdown_drains_and_closes(mocker):
    '''main_loop sets stop_event on SIGTERM and drains server + closes redis in finally.'''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    health_server = health_server_mock(mocker)
    captured = capture_signals(mocker)

    await asyncio.gather(
        search_cli.main_loop(driver, server, health_server, redis_manager, metrics),
        fire_sigterm(captured),
    )

    assert_pod_served(redis_manager, server, health_server, metrics)
    server.drain_and_stop.assert_awaited_once()
    redis_manager.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_registers_the_search_loop_health(mocker):
    '''
    The POD-side driver owns the search LoopHealth, and the metrics poller has its own.

    The bot-side status poller deliberately registers none (a search-pod outage
    must not restart the bot pod); this loop is the one that genuinely wedges, so
    a stalled one has to fail this pod's own probe. The poller is a worker too: a
    stalled one leaves the queue gauges frozen.
    '''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    captured = capture_signals(mocker)

    await asyncio.gather(
        search_cli.main_loop(driver, server, None, redis_manager, metrics),
        fire_sigterm(captured),
    )

    assert list(LOOP_HEALTH.snapshot()) == [search_cli.LOOP_SEARCH_WORKER, search_cli.LOOP_SEARCH_METRICS]


@pytest.mark.asyncio
async def test_main_loop_publishes_the_loop_heartbeat_gauge(mocker):
    '''
    The pod publishes its consumer loop's heartbeat, under the loop's own name.

    Without this the only heartbeat series the pod emitted was the HTTP server's
    (`youtube_music_search_server`), which reports is_serving — the TCP site is up,
    not that the loop is turning — so a wedged loop read green in Mimir until the
    liveness probe restarted the pod. It also means the cog's
    `youtube_music_search` series MOVES job labels at the MR 6 cutover instead of
    disappearing, which is the whole reason the pod reuses the cog's loop name.
    '''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    gauge = mocker.patch.object(pod_runner, 'publish_worker_health')
    captured = capture_signals(mocker)

    await asyncio.gather(
        search_cli.main_loop(driver, server, None, redis_manager, metrics),
        fire_sigterm(captured),
    )

    # Not asserting the arguments, which the core owns. Once per watched worker: the driver and the poller.
    assert gauge.call_count == 2


@pytest.mark.asyncio
async def test_pod_loop_heartbeat_reports_the_registered_loop(mocker):
    '''
    The published gauge reads the pod's real LoopHealth, so it reports 1 while the
    loop is completing iterations and 0 once it has gone stale — the same bit the
    /health probe reads, rather than a second, independent notion of liveness.
    '''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    observations = {}
    mocker.patch.object(
        otel, 'create_observable_gauge',
        new=lambda _meter, name, callback, _desc: observations.setdefault(name, callback))
    captured = capture_signals(mocker)

    def _read_gauge():
        # Read the gauge while the loop is still registered and healthy.
        observations['healthy'] = observations['worker_healthy']()

    await asyncio.gather(
        search_cli.main_loop(driver, server, None, redis_manager, metrics),
        fire_sigterm(captured, before=_read_gauge),
    )

    healthy = {observation.attributes['worker']: observation.value for observation in observations['healthy']}
    assert healthy == {search_cli.LOOP_SEARCH_WORKER: 1, search_cli.LOOP_SEARCH_METRICS: 1}


@pytest.mark.asyncio
async def test_main_loop_closes_the_broker_session_on_drain(mocker):
    '''
    The pod's outbound broker session is closed on the way out.

    Without this aiohttp logs `Unclosed client session` at ERROR on every pod
    roll — observed in prod on the search-cutover rollout. The process is exiting
    so nothing leaks for long, but it is recurring ERROR noise in exactly the
    window an operator reads logs during a deploy.
    '''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    broker_client = mocker.Mock()
    broker_client.close = mocker.AsyncMock()
    captured = capture_signals(mocker)

    await asyncio.gather(
        search_cli.main_loop(driver, server, None, redis_manager, metrics,
                             broker_client=broker_client),
        fire_sigterm(captured),
    )

    broker_client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_drains_without_a_broker_client(mocker):
    '''
    The broker client is optional, so a pod built without one still drains
    cleanly rather than tripping over None in the shutdown path.
    '''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    captured = capture_signals(mocker)

    await asyncio.gather(
        search_cli.main_loop(driver, server, None, redis_manager, metrics),
        fire_sigterm(captured),
    )

    server.drain_and_stop.assert_awaited_once()
    redis_manager.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_drains_through_the_pod_lifecycle(mocker):
    '''
    A deliberate drain takes the pod through DRAINING, which is what stops the health server counting its loop
    as stalled, so a draining pod doesn't fail its own liveness probe on the way out.
    '''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    captured = capture_signals(mocker)
    phase_while_draining = []
    server.drain_and_stop.side_effect = lambda: phase_while_draining.append(POD_LIFECYCLE.phase)

    await asyncio.gather(
        search_cli.main_loop(driver, server, None, redis_manager, metrics),
        fire_sigterm(captured, signum=signal.SIGINT),
    )

    assert phase_while_draining == [Phase.DRAINING]
    assert POD_LIFECYCLE.phase == Phase.STOPPED
    assert [observation.attributes['pod'] for observation in POD_LIFECYCLE.observations()] == ['search']


@pytest.mark.asyncio
async def test_main_loop_sweeps_stale_blocks_when_given_a_worker(mocker):
    '''
    The search pod sweeps its own legacy blocks on start.

    Covered on both pods because they thread the worker through separately —
    cli/_lib/worker_pod is shared, but the wiring that reaches it is not, and a
    default that silently stays None is exactly how this arrives dead in prod.
    '''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    worker = mocker.Mock()
    worker.clear_stale_guild_blocks = mocker.AsyncMock(return_value=1)
    captured = capture_signals(mocker)

    await asyncio.gather(
        search_cli.main_loop(driver, server, None, redis_manager, metrics, worker=worker),
        fire_sigterm(captured),
    )

    worker.clear_stale_guild_blocks.assert_awaited_once()


def test_run_search_delegates_to_run_loop(mocker):
    '''run_search hands the main_loop coroutine to run_loop.'''
    run_loop = mocker.patch.object(search_cli, 'run_loop')
    sentinel = object()
    main_loop = mocker.Mock(return_value=sentinel)
    mocker.patch.object(search_cli, 'main_loop', new=main_loop)
    driver, server, health, redis_manager, metrics = (
        object(), object(), object(), object(), object())
    search_cli.run_search(driver, server, health, redis_manager, metrics)
    main_loop.assert_called_once_with(driver, server, health, redis_manager, metrics,
                                      broker_client=None, worker=None, expansion=None,
                                      expansion_metrics=None)
    run_loop.assert_called_once_with(sentinel)


def test_main_parses_config_and_runs(mocker):
    '''main() parses the config file then calls run().'''
    parse = mocker.patch.object(search_cli, 'parse_and_validate_config',
                                return_value=({'k': 'v'}, 'general'))
    run = mocker.patch.object(search_cli, 'run')
    search_cli.main.callback('cfg.yml')
    parse.assert_called_once_with('cfg.yml')
    run.assert_called_once_with({'k': 'v'}, 'general')


def _expansion_settings(url='http://downloader:8083', queue_max_size=None):
    settings = _settings()
    if url:
        settings['music']['download_client'] = {'url': url}
    if queue_max_size:
        settings['music']['player'] = {'queue_max_size': queue_max_size}
    return settings


def _build_driver(mocker, settings):
    mocks = _patch_collaborators(mocker)
    download_cls = mocker.patch.object(search_cli, 'HttpDownloadClient')
    driver = search_cli.build_expansion_driver(
        settings, mocks['HttpBrokerClient'].return_value,
        mocks['RedisYoutubeMusicSearchWorker'].return_value, mocker.Mock(), mocker.Mock(), mocker.Mock(), {1: 5})
    return driver, download_cls


def test_no_download_client_url_means_no_expansion_driver(mocker):
    '''A pod rolled before the downloader url is configured keeps serving and leaves inputs waiting.'''
    driver, _ = _build_driver(mocker, _expansion_settings(url=None))
    assert driver is None


def test_the_expansion_driver_is_built_over_the_downloader_and_the_play_queue_size(mocker):
    driver, download_cls = _build_driver(mocker, _expansion_settings(queue_max_size=50))
    input_worker, track_worker, download_client = driver.input_worker, driver.track_worker, driver.download_client
    assert isinstance(input_worker, SearchInputWorker) and isinstance(track_worker, SearchTrackWorker)
    assert input_worker.queue_max_size == 50
    assert track_worker.queue_priority == {1: 5}
    download_cls.assert_called_once_with('http://downloader:8083')
    assert download_client is download_cls.return_value
    assert track_worker.queuer.span_prefix == 'search'


@pytest.mark.asyncio
async def test_the_pods_queuer_queues_a_track_inside_a_search_span(mocker, fake_context):  # pylint: disable=redefined-outer-name
    '''The pod's own queuer (the prefix it was built with) is what names `search.add_source_to_player`, so this
    runs it and the manifest records the span the pod emits.'''
    driver, _ = _build_driver(mocker, _expansion_settings())
    queuer = driver.track_worker.queuer
    queuer.broker_client = enqueue_broker_mock()
    queuer.broker_client.update_request_status = AsyncMock()
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as download:
            assert await queuer.enqueue_download(download, AsyncMock()) is True


@pytest.mark.asyncio
async def test_the_input_and_track_workers_are_each_watched_under_their_own_name(mocker):
    '''Two different jobs, so two health entries: the pod must not read healthy while one of them is dead.'''
    stop_event = asyncio.Event()
    calls = []

    async def run_input(_evt):
        calls.append('input')
        stop_after_both()
        await asyncio.sleep(0)

    async def run_track(_evt):
        calls.append('track')
        stop_after_both()
        await asyncio.sleep(0)

    def stop_after_both():
        if {'input', 'track'} <= set(calls):
            stop_event.set()

    expansion = search_cli.Expansion(mocker.Mock(run_once=run_input), mocker.Mock(run_once=run_track),
                                     mocker.Mock(close=mocker.AsyncMock()))
    workers = expansion.workers()
    assert [worker.name for worker in workers] == [search_cli.LOOP_SEARCH_INPUT_WORKER,
                                                   search_cli.LOOP_SEARCH_TRACK_WORKER]
    assert all(worker.watched for worker in workers)
    health = [mocker.Mock(), mocker.Mock()]
    await asyncio.gather(*(coro for worker, entry in zip(workers, health) for coro in worker.start(stop_event, entry)))
    assert set(calls) == {'input', 'track'}
    assert all(entry.record_success.called for entry in health)


@pytest.mark.asyncio
async def test_main_loop_runs_the_expansion_workers_beside_the_search_loop_and_closes_the_downloader_client(mocker):
    '''Both `!play` jobs are registered and driven for the life of the pod; their client closes ahead of the broker's.'''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    captured = capture_signals(mocker)
    seen = {}

    async def wait_for_stop(stop_event):
        await stop_event.wait()

    def read_registry():
        seen['registered'] = list(LOOP_HEALTH.snapshot())

    download_client = mocker.Mock(close=mocker.AsyncMock())
    expansion = search_cli.Expansion(mocker.Mock(run_once=wait_for_stop), mocker.Mock(run_once=wait_for_stop),
                                     download_client)
    broker_client = mocker.Mock(close=mocker.AsyncMock())

    await asyncio.gather(
        search_cli.main_loop(driver, server, None, redis_manager, metrics, broker_client=broker_client,
                             expansion=expansion),
        fire_sigterm(captured, before=read_registry),
    )
    assert seen['registered'] == [search_cli.LOOP_SEARCH_WORKER, search_cli.LOOP_SEARCH_METRICS,
                                  search_cli.LOOP_SEARCH_INPUT_WORKER, search_cli.LOOP_SEARCH_TRACK_WORKER]
    download_client.close.assert_awaited_once()
    broker_client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_polls_the_expansion_queues_even_with_no_workers(mocker):
    '''Inputs piling up behind a pod that is not consuming is the case the gauges are for.'''
    driver, server, redis_manager, metrics = _shutdown_collaborators(mocker)
    captured = capture_signals(mocker)
    polled = []

    async def run(stop_event, health=None):
        polled.append(health)
        await stop_event.wait()

    await asyncio.gather(
        search_cli.main_loop(driver, server, None, redis_manager, metrics,
                             expansion_metrics=mocker.Mock(run=run)),
        fire_sigterm(captured),
    )
    assert polled == [LOOP_HEALTH.get(search_cli.LOOP_EXPANSION_METRICS)]


def test_search_entrypoint_runs_its_loop_beside_the_lag_monitor():
    '''The search pod's own run_loop exports event_loop_lag_seconds, so its manifest documents it.'''
    assert runs_beside_the_loop_lag_monitor(search_cli.run_loop)
