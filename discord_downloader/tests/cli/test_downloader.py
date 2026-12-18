'''Tests for the standalone downloader CLI entrypoint.'''
import asyncio
import signal
from types import SimpleNamespace

import click
import pytest

# RedisManager + the health server are constructed by the shared worker-pod
# scaffolding now (cli/_lib/worker_pod.py), so that is where they are patched.
from discord_core.cli._lib import worker_pod
from discord_core.cli._lib import common as cli_common
from discord_core.exceptions import DiscordBotException, ExitEarlyException
from discord_core.utils.loop_health import LOOP_HEALTH, LoopHealth, LoopStatus
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase

from discord_downloader.cli import downloader as downloader_cli

from testing.worker_pod_cli_support import (
    GeneralConfig, WorkerPodCliSuite, assert_pod_served, health_server_mock, shutdown_mocks,
)
from testing.signal_support import capture_signals, fire_sigterm


def _pod_worker(mocker):
    '''
    Worker mock for the pod loops.

    ``worker_pod_main_loop`` awaits the stale-block sweep before it starts
    serving, so a bare Mock (whose attributes are not awaitable) fails there
    rather than in the code under test.
    '''
    worker = mocker.Mock()
    worker.clear_stale_guild_blocks = mocker.AsyncMock(return_value=0)
    # Fixed-proxy default: no per-exit IP probe to schedule.  The pool case is
    # covered by test_main_loop_runs_the_pool_exit_ip_probe.
    worker.pool_exit_ip_probe = None
    return worker


def _settings(*, broker_url='http://broker:8081',
              bucket='media-bucket', extra_download=None, extra_general=None):
    '''Build a minimal raw settings dict for run().'''
    download = {'storage': {'bucket_name': bucket}}
    if extra_download:
        download.update(extra_download)
    general = {}
    if extra_general:
        general.update(extra_general)
    settings = {
        'general': general,
        'music': {
            'broker_client': {'url': broker_url},
            'download': download,
        },
    }
    return settings


def _patch_collaborators(mocker):
    '''Patch every constructor/helper run() touches; return the mocks.'''
    return {
        'setup_observability': mocker.patch.object(downloader_cli, 'setup_observability'),
        'RedisManager': mocker.patch.object(worker_pod, 'RedisManager'),
        'HttpBrokerClient': mocker.patch.object(downloader_cli, 'HttpBrokerClient'),
        'RedisDownloadWorker': mocker.patch.object(downloader_cli, 'RedisDownloadWorker'),
        'DownloadHttpServer': mocker.patch.object(downloader_cli, 'DownloadHttpServer'),
        'RedisPingHealthServer': mocker.patch.object(worker_pod, 'RedisPingHealthServer'),
        'DownloadMetrics': mocker.patch.object(downloader_cli, 'DownloadMetrics'),
        'build_exit_probe': mocker.patch.object(downloader_cli, 'build_exit_probe'),
        'run_downloader': mocker.patch.object(downloader_cli, 'run_downloader'),
    }


class TestDownloaderCli(WorkerPodCliSuite):
    '''The shared worker-pod CLI cases, against the download pod.'''
    cli = downloader_cli
    run_loop_mock = 'run_downloader'

    def patch_collaborators(self, mocker):
        return _patch_collaborators(mocker)

    def settings(self):
        return _settings()

    def make_runner(self, mocker, run):
        worker = _pod_worker(mocker)
        worker.run = run
        return worker

    async def drive(self, runner, stop_event, log, health):
        await downloader_cli._drive_worker(runner, stop_event, log, health)  # pylint: disable=protected-access

    def runner_run(self, runner):
        return runner.run


def test_run_wires_collaborators(mocker):
    '''run() builds RedisManager/HttpBrokerClient/worker/server and calls run_downloader.'''
    mocks = _patch_collaborators(mocker)
    redis_manager = mocks['RedisManager'].from_general_config.return_value
    broker_client = mocks['HttpBrokerClient'].return_value
    worker = mocks['RedisDownloadWorker'].return_value
    server = mocks['DownloadHttpServer'].return_value

    settings = _settings()
    general = GeneralConfig()
    downloader_cli.run(settings, general)

    mocks['setup_observability'].assert_called_once_with(general)
    mocks['RedisManager'].from_general_config.assert_called_once_with(general)
    mocks['HttpBrokerClient'].assert_called_once_with(
        'http://broker:8081', bucket_name='media-bucket',
        seam_contract=general.seam_contract)

    # Worker wiring: broker client + redis manager + bucket forwarded.
    _, worker_kwargs = mocks['RedisDownloadWorker'].call_args
    assert worker_kwargs['redis_manager'] is redis_manager
    assert worker_kwargs['broker'] is broker_client
    assert worker_kwargs['bucket_name'] == 'media-bucket'

    # Server wiring: worker + default port 8083 + default host.
    server_args, server_kwargs = mocks['DownloadHttpServer'].call_args
    assert server_args[0] is worker
    assert server_kwargs['port'] == 8083
    assert server_kwargs['host'] == '0.0.0.0'

    # Metrics collector built from the worker and forwarded.
    mocks['DownloadMetrics'].assert_called_once_with(worker)
    download_metrics = mocks['DownloadMetrics'].return_value

    # Egress exit probe built (default: unconfigured -> no type, no proxy) and wired.
    mocks['build_exit_probe'].assert_called_once_with(None, None)
    exit_probe = mocks['build_exit_probe'].return_value
    worker.set_exit_probe.assert_called_once_with(exit_probe)

    # No monitoring -> no health server.
    mocks['RedisPingHealthServer'].assert_not_called()
    # broker_client is forwarded so the drain path can close its session.
    mocks['run_downloader'].assert_called_once_with(
        worker, server, None, redis_manager, download_metrics, exit_probe, driver_count=1,
        broker_client=broker_client, egress_stats=None,
        shutdown_drain_seconds=downloader_cli.DEFAULT_SHUTDOWN_DRAIN_SECONDS,
        pause=None, paused_drivers=0)


def test_run_wires_egress_stats_when_a_bucket_is_configured(mocker):
    '''storage.egress_stats_bucket_name builds a tracker, attaches it to the worker, and forwards it.'''
    mocks = _patch_collaborators(mocker)
    tracker_cls = mocker.patch.object(downloader_cli, 'EgressStatsTracker')
    recent_cls = mocker.patch.object(downloader_cli, 'RecentOutcomes')
    settings = _settings()
    settings['music']['download']['storage']['egress_stats_bucket_name'] = 'stats-bucket'

    general_config = GeneralConfig()
    downloader_cli.run(settings, general_config)

    recent_cls.assert_called_once_with(mocks['RedisManager'].from_general_config.return_value,
                                       logging_config=general_config.logging)
    tracker_cls.assert_called_once_with('stats-bucket', logging_config=general_config.logging,
                                        recent=recent_cls.return_value)
    mocks['RedisDownloadWorker'].return_value.set_egress_stats.assert_called_once_with(
        tracker_cls.return_value)
    assert mocks['run_downloader'].call_args.kwargs['egress_stats'] is tracker_cls.return_value


def test_run_builds_exit_probe_from_config(mocker):
    '''The egress probe is built from music.download.egress_probe + the yt-dlp proxy.'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_download={
        'egress_probe': 'mullvad',
        'extra_ytdlp_options': {'proxy': 'http://discord-vpn:8888'}})
    downloader_cli.run(settings, GeneralConfig())
    mocks['build_exit_probe'].assert_called_once_with('mullvad', 'http://discord-vpn:8888')
    worker = mocks['RedisDownloadWorker'].return_value
    worker.set_exit_probe.assert_called_once_with(mocks['build_exit_probe'].return_value)


def test_run_skips_probe_in_pool_mode(mocker):
    '''In pool mode each download leases + names its own exit, so no am.i.mullvad
    probe is built or wired and run_downloader receives exit_probe=None.'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_download={
        'egress_mode': 'mullvad-socks5', 'egress_exits': ['us-lax-wg-001']})
    downloader_cli.run(settings, GeneralConfig())
    mocks['build_exit_probe'].assert_not_called()
    mocks['RedisDownloadWorker'].return_value.set_exit_probe.assert_not_called()
    mocks['RedisDownloadWorker'].return_value.set_egress_stats.assert_not_called()
    assert mocks['run_downloader'].call_args[0][5] is None  # exit_probe positional


def test_run_builds_probe_in_fixed_http_proxy_mode(mocker):
    '''Fixed http-proxy mode still probes the shared exit and wires it to the worker.'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_download={
        'egress_mode': 'http-proxy',
        'egress_probe': 'mullvad',
        'extra_ytdlp_options': {'proxy': 'http://discord-vpn:8888'}})
    downloader_cli.run(settings, GeneralConfig())
    mocks['build_exit_probe'].assert_called_once_with('mullvad', 'http://discord-vpn:8888')
    exit_probe = mocks['build_exit_probe'].return_value
    mocks['RedisDownloadWorker'].return_value.set_exit_probe.assert_called_once_with(exit_probe)
    assert mocks['run_downloader'].call_args[0][5] is exit_probe


def test_run_pool_mode_fans_out_to_worker_count(mocker):
    '''Pool mode drives worker_count concurrent loops (each leases a distinct exit).'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_download={
        'egress_mode': 'mullvad-socks5', 'egress_exits': ['a', 'b', 'c'], 'worker_count': 2})
    downloader_cli.run(settings, GeneralConfig())
    assert mocks['run_downloader'].call_args.kwargs['driver_count'] == 2


def test_run_pool_driver_count_capped_at_exit_count(mocker):
    '''More workers than exits is capped so no driver is permanently starved.'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_download={
        'egress_mode': 'mullvad-socks5', 'egress_exits': ['a', 'b'], 'worker_count': 5})
    downloader_cli.run(settings, GeneralConfig())
    assert mocks['run_downloader'].call_args.kwargs['driver_count'] == 2


def test_run_reads_the_shutdown_drain_budget_from_config(mocker):
    '''music.download.shutdown_drain_seconds sets how long in-flight downloads get at SIGTERM.'''
    mocks = _patch_collaborators(mocker)
    downloader_cli.run(_settings(extra_download={'shutdown_drain_seconds': 90}), GeneralConfig())
    assert mocks['run_downloader'].call_args.kwargs['shutdown_drain_seconds'] == 90.0


@pytest.mark.asyncio
async def test_main_loop_hands_the_drain_budget_to_the_pod_loop(mocker):
    '''The budget reaches worker_pod_main_loop, which waits on the drivers for that long.'''
    pod_loop = mocker.patch.object(downloader_cli, 'worker_pod_main_loop', mocker.AsyncMock())
    await downloader_cli.main_loop(_pod_worker(mocker), mocker.Mock(), None, mocker.Mock(),
                                   mocker.Mock(), None, shutdown_drain_seconds=123)
    assert pod_loop.await_args.kwargs['task_drain_seconds'] == 123


def test_run_http_proxy_mode_is_single_driver(mocker):
    '''Fixed-proxy mode stays single-driver — one egress IP is one rate-limit bucket.'''
    mocks = _patch_collaborators(mocker)
    downloader_cli.run(_settings(), GeneralConfig())
    assert mocks['run_downloader'].call_args.kwargs['driver_count'] == 1


def test_run_defaults_egress_mode_to_http_proxy(mocker):
    '''With no egress config, the worker is built in http-proxy mode with no exits.'''
    mocks = _patch_collaborators(mocker)
    downloader_cli.run(_settings(), GeneralConfig())
    _, kwargs = mocks['RedisDownloadWorker'].call_args
    assert kwargs['egress_mode'] == 'http-proxy'
    assert kwargs['egress_exits'] is None


def test_run_forwards_pool_egress_config(mocker):
    '''music.download.egress_mode/egress_exits reach the worker verbatim.'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_download={
        'egress_mode': 'mullvad-socks5', 'egress_exits': ['us-lax-wg-001', 'us-nyc-wg-301']})
    downloader_cli.run(settings, GeneralConfig())
    _, kwargs = mocks['RedisDownloadWorker'].call_args
    assert kwargs['egress_mode'] == 'mullvad-socks5'
    assert kwargs['egress_exits'] == ['us-lax-wg-001', 'us-nyc-wg-301']


def test_run_respects_configured_server_host_and_port(mocker):
    '''general.downloader_server overrides host/port.'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(extra_general={'downloader_server': {'host': '127.0.0.1', 'port': 9099}})
    downloader_cli.run(settings, GeneralConfig())
    _, server_kwargs = mocks['DownloadHttpServer'].call_args
    assert server_kwargs['host'] == '127.0.0.1'
    assert server_kwargs['port'] == 9099


def test_run_uses_configured_download_dir(mocker, tmp_path):
    '''download_dir_path is used (and created) instead of a temp dir.'''
    mocks = _patch_collaborators(mocker)
    target = tmp_path / 'downloads' / 'nested'
    settings = _settings(extra_download={'download_dir_path': str(target)})
    downloader_cli.run(settings, GeneralConfig())
    assert target.is_dir()
    worker_args, _ = mocks['RedisDownloadWorker'].call_args
    assert str(worker_args[1]) == str(target)


@pytest.mark.asyncio
async def test_drive_worker_leaves_pool_health_running_for_siblings(mocker):
    '''
    One driver returning must NOT mark the shared pool health stopped.

    The drivers share a single LoopHealth; if each marked it stopped on exit, the
    first driver to finish would report the whole pool stopped while its siblings
    were still downloading, and a wedged pool would then be excluded from the
    health calculation instead of failing the probe.
    '''
    stop_event = asyncio.Event()

    async def _run(_evt):
        raise ExitEarlyException('shutdown')

    worker = _pod_worker(mocker)
    worker.run = _run
    health = LoopHealth('test_pool')

    await downloader_cli._drive_worker(worker, stop_event, mocker.Mock(), health)  # pylint: disable=protected-access

    assert health.status != LoopStatus.STOPPED


@pytest.mark.asyncio
async def test_main_loop_shutdown_drains_and_closes(mocker):
    '''main_loop sets stop_event on SIGTERM and drains server + closes redis in finally.'''
    redis_manager, server, metrics = shutdown_mocks(mocker)
    health_server = health_server_mock(mocker)

    worker = _pod_worker(mocker)

    async def _run(evt):
        # Block on the shutdown event so the driver task doesn't busy-loop and
        # cleanly exits its while-guard once shutdown is requested.
        await evt.wait()

    worker.run = _run

    exit_probe = mocker.Mock()
    exit_probe.run = mocker.AsyncMock()

    captured = capture_signals(mocker)

    await asyncio.gather(
        downloader_cli.main_loop(worker, server, health_server, redis_manager, metrics,
                                 exit_probe),
        fire_sigterm(captured),
    )

    assert_pod_served(redis_manager, server, health_server, metrics)
    exit_probe.run.assert_awaited_once()
    server.drain_and_stop.assert_awaited_once()
    redis_manager.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_closes_the_broker_session_on_drain(mocker):
    '''
    The downloader closes its outbound broker session on the way out too.

    Same gap as the search pod (both share cli/_lib/worker_pod): the session was
    never closed, so aiohttp logged `Unclosed client session` at ERROR on every
    roll. Covered here as well because the two pods drift apart exactly where
    only one of them is tested.
    '''
    redis_manager, server, metrics = shutdown_mocks(mocker)
    worker = _pod_worker(mocker)

    async def _run(evt):
        await evt.wait()

    worker.run = _run
    broker_client = mocker.Mock()
    broker_client.close = mocker.AsyncMock()

    captured = capture_signals(mocker)

    await asyncio.gather(
        downloader_cli.main_loop(worker, server, None, redis_manager, metrics, None,
                                 broker_client=broker_client),
        fire_sigterm(captured),
    )

    broker_client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_registers_one_shared_health_for_the_driver_pool(mocker):
    '''
    driver_count drivers share ONE LoopHealth entry, registered by main_loop.

    Per-driver entries would make the registry's all()-of-loops health test fail
    this pod's liveness probe whenever a single driver sat in a slow download —
    routine in pool mode, where a driver can block on a flagged exit.
    '''
    redis_manager, server, metrics = shutdown_mocks(mocker)

    worker = _pod_worker(mocker)

    async def _run(evt):
        await evt.wait()

    worker.run = _run

    handles = []
    real_drive = downloader_cli._drive_worker  # pylint: disable=protected-access

    async def _spy_drive(drv_worker, evt, log, health, **kwargs):
        handles.append(health)
        await real_drive(drv_worker, evt, log, health, **kwargs)

    mocker.patch.object(downloader_cli, '_drive_worker', new=_spy_drive)

    captured = {}
    mocker.patch.object(cli_common.signal, 'signal', new=captured.__setitem__)

    await asyncio.gather(
        downloader_cli.main_loop(worker, server, None, redis_manager, metrics, None,
                                 driver_count=3),
        fire_sigterm(captured),
    )

    # Three drivers, one shared handle, one registry entry.
    assert len(handles) == 3
    assert all(h is handles[0] for h in handles)
    assert list(LOOP_HEALTH.snapshot()) == [downloader_cli.LOOP_DOWNLOADER_WORKER]


@pytest.mark.asyncio
async def test_main_loop_drains_through_the_pod_lifecycle_and_no_driver_marks_the_pool_stopped(mocker):
    '''
    A deliberate drain is the pod lifecycle's to declare, not the drivers': main_loop takes the pod through
    DRAINING (which is what stops the health server counting the pool as stalled), and neither of the two
    drivers marks their shared loop-health entry stopped on its way out.
    '''
    redis_manager, server, metrics = shutdown_mocks(mocker)

    worker = _pod_worker(mocker)
    phase_while_draining = []
    server.drain_and_stop.side_effect = lambda: phase_while_draining.append(POD_LIFECYCLE.phase)

    async def _run(evt):
        await evt.wait()

    worker.run = _run

    captured = {}
    mocker.patch.object(cli_common.signal, 'signal', new=captured.__setitem__)

    # Spy on the per-loop call so we can prove no driver makes it.
    per_loop_stop = mocker.patch.object(LoopHealth, 'mark_stopped')

    await asyncio.gather(
        downloader_cli.main_loop(worker, server, None, redis_manager, metrics, None,
                                 driver_count=2),
        fire_sigterm(captured),
    )

    assert phase_while_draining == [Phase.DRAINING]
    assert POD_LIFECYCLE.phase == Phase.STOPPED
    assert [observation.attributes['pod'] for observation in POD_LIFECYCLE.observations()] == ['downloader']
    # Two drivers exited; neither marked the shared entry stopped.
    per_loop_stop.assert_not_called()


@pytest.mark.asyncio
async def test_main_loop_without_health_server(mocker):
    '''main_loop tolerates a None health_server and a None exit_probe (still drains).'''
    redis_manager, server, metrics = shutdown_mocks(mocker)
    worker = _pod_worker(mocker)

    async def _run(evt):
        await evt.wait()

    worker.run = _run


    captured = capture_signals(mocker)

    # exit_probe=None (attribution disabled) -> the guard skips scheduling it.
    await asyncio.gather(
        downloader_cli.main_loop(worker, server, None, redis_manager, metrics, None),
        fire_sigterm(captured, signum=signal.SIGINT),
    )
    server.drain_and_stop.assert_awaited_once()
    redis_manager.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_sweeps_stale_blocks_before_serving(mocker):
    '''
    The stale-block sweep runs, and runs before the HTTP server accepts submits.

    Ordering is the point, not just the call: sweeping after serve() leaves a
    window where the pod rejects work for the very guilds it is about to unblock.
    '''
    redis_manager, server, metrics = shutdown_mocks(mocker)
    worker = _pod_worker(mocker)

    order = []
    worker.clear_stale_guild_blocks = mocker.AsyncMock(
        side_effect=lambda: order.append('sweep') or 2)
    server.serve = mocker.AsyncMock(side_effect=lambda: order.append('serve'))

    async def _run(evt):
        await evt.wait()

    worker.run = _run

    captured = capture_signals(mocker)

    await asyncio.gather(
        downloader_cli.main_loop(worker, server, None, redis_manager, metrics, None),
        fire_sigterm(captured),
    )

    worker.clear_stale_guild_blocks.assert_awaited_once()
    assert order == ['sweep', 'serve']


@pytest.mark.asyncio
async def test_main_loop_runs_the_pool_exit_ip_probe(mocker):
    '''
    Pool mode schedules the per-exit IP probe alongside the drivers.

    Without this the pool path has no IP attribution at all: the fixed-proxy
    ExitProbe is never built for a pool mode, so egress.ip stayed 'unknown' on
    every span and there was nothing to compare the leased exit against.
    '''
    redis_manager, server, metrics = shutdown_mocks(mocker)
    worker = _pod_worker(mocker)

    probe_ran = asyncio.Event()

    async def _probe_run(evt):
        probe_ran.set()
        await evt.wait()

    worker.pool_exit_ip_probe = mocker.Mock()
    worker.pool_exit_ip_probe.run = _probe_run

    async def _run(evt):
        await evt.wait()

    worker.run = _run

    captured = capture_signals(mocker)

    await asyncio.gather(
        downloader_cli.main_loop(worker, server, None, redis_manager, metrics, None),
        fire_sigterm(captured),
    )

    assert probe_ran.is_set()


def test_run_downloader_delegates_to_run_loop(mocker):
    '''run_downloader hands the main_loop coroutine to run_loop.'''
    run_loop = mocker.patch.object(downloader_cli, 'run_loop')
    sentinel = object()
    main_loop = mocker.Mock(return_value=sentinel)
    mocker.patch.object(downloader_cli, 'main_loop', new=main_loop)
    worker, server, health, redis_manager, metrics, exit_probe = (
        object(), object(), object(), object(), object(), object())
    downloader_cli.run_downloader(worker, server, health, redis_manager, metrics, exit_probe)
    main_loop.assert_called_once_with(worker, server, health, redis_manager, metrics,
                                      exit_probe, driver_count=1, broker_client=None,
                                      egress_stats=None,
                                      shutdown_drain_seconds=downloader_cli.DEFAULT_SHUTDOWN_DRAIN_SECONDS,
                                      pause=None, paused_drivers=0)
    run_loop.assert_called_once_with(sentinel)


def test_main_parses_config_and_runs(mocker):
    '''main() parses the config file then calls run().'''
    parse = mocker.patch.object(downloader_cli, 'parse_and_validate_config',
                                return_value=({'k': 'v'}, 'general'))
    run = mocker.patch.object(downloader_cli, 'run')
    downloader_cli.main.callback('cfg.yml', False, False)
    parse.assert_called_once_with('cfg.yml')
    run.assert_called_once_with({'k': 'v'}, 'general')


def test_main_egress_report_runs_the_report_instead(mocker):
    '''--egress-report runs the report job and never starts the downloader.'''
    mocker.patch.object(downloader_cli, 'parse_and_validate_config', return_value=({'k': 'v'}, 'general'))
    run = mocker.patch.object(downloader_cli, 'run')
    report = mocker.patch.object(downloader_cli, 'run_egress_report', mocker.MagicMock())
    asyncio_run = mocker.patch.object(downloader_cli.asyncio, 'run')
    downloader_cli.main.callback('cfg.yml', True, False)
    report.assert_called_once_with({'k': 'v'})
    asyncio_run.assert_called_once_with(report.return_value)
    run.assert_not_called()


def test_main_egress_sweep_runs_the_sweep_instead(mocker):
    '''--egress-sweep runs the dry-run sweep and never starts the downloader.'''
    mocker.patch.object(downloader_cli, 'parse_and_validate_config', return_value=({'k': 'v'}, 'general'))
    run = mocker.patch.object(downloader_cli, 'run')
    sweep = mocker.patch.object(downloader_cli, 'run_egress_sweep', mocker.MagicMock())
    asyncio_run = mocker.patch.object(downloader_cli.asyncio, 'run')
    downloader_cli.main.callback('cfg.yml', False, True)
    sweep.assert_called_once_with({'k': 'v'}, 'general')
    asyncio_run.assert_called_once_with(sweep.return_value)
    run.assert_not_called()


def test_main_rejects_report_and_sweep_together():
    '''The two jobs are separate CronJobs; asking for both is a mistake.'''
    with pytest.raises(click.UsageError, match='pass one'):
        downloader_cli.main.callback('cfg.yml', True, True)


@pytest.mark.asyncio
async def test_run_egress_sweep_passes_config(mocker):
    '''The bucket, thresholds and pool come from config; the sweep gets the started Redis client.'''
    sweep = mocker.patch.object(downloader_cli, 'run_sweep', mocker.AsyncMock())
    manager = _StartedOnlyManager()
    mocker.patch.object(downloader_cli, 'require_redis_manager', return_value=manager)
    settings = {'music': {'download': {'storage': {'egress_stats_bucket_name': 'stats'},
                                       'egress_exits': ['a', 'b', 'c'],
                                       'egress_ejection': {'exit_attempts': 7}}}}
    await downloader_cli.run_egress_sweep(settings, 'general')
    (bucket, config, client), kwargs = sweep.await_args.args, sweep.await_args.kwargs
    assert bucket == 'stats' and config.exit_attempts == 7 and client is manager.client
    assert kwargs == {'pool_exits': ['a', 'b', 'c']}
    assert manager.started and manager.closed


@pytest.mark.asyncio
async def test_run_egress_sweep_needs_redis_even_as_a_dry_run():
    '''The sweep reads the recent outcomes from Redis, so a dry run needs it too.'''
    settings = {'music': {'download': {'storage': {'egress_stats_bucket_name': 'stats'}}}}
    with pytest.raises(DiscordBotException, match='Redis required'):
        await downloader_cli.run_egress_sweep(settings, SimpleNamespace(redis_url=None, redis_sentinel=None))


class _StartedOnlyManager:
    '''Like RedisManager: ``client`` raises until ``start()`` has run (a MagicMock would not).'''
    def __init__(self):
        self.started = False
        self.closed = False
        self._client = object()

    @property
    def client(self):
        if not self.started:
            raise RuntimeError('RedisManager has not been started')
        return self._client

    async def start(self):
        self.started = True

    async def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_run_egress_sweep_closes_redis_when_the_sweep_fails(mocker):
    '''A failing sweep still closes the connection and fails the job.'''
    mocker.patch.object(downloader_cli, 'run_sweep', mocker.AsyncMock(side_effect=DiscordBotException('boom')))
    manager = _StartedOnlyManager()
    mocker.patch.object(downloader_cli, 'require_redis_manager', return_value=manager)
    settings = {'music': {'download': {'storage': {'egress_stats_bucket_name': 'stats'},
                                       'egress_ejection': {'enforce': ['dead']}}}}
    with pytest.raises(DiscordBotException, match='boom'):
        await downloader_cli.run_egress_sweep(settings, 'general')
    assert manager.closed


@pytest.mark.asyncio
async def test_run_egress_sweep_requires_bucket():
    '''Missing config fails the job rather than quietly doing nothing.'''
    with pytest.raises(DiscordBotException, match='egress_stats_bucket_name'):
        await downloader_cli.run_egress_sweep({})


@pytest.mark.asyncio
async def test_run_egress_report_passes_config(mocker, monkeypatch):
    '''The bucket and thresholds come from config, the webhook URL from the environment.'''
    report = mocker.patch.object(downloader_cli, 'run_report', mocker.AsyncMock())
    monkeypatch.setenv('EGRESS_REPORT_WEBHOOK_URL', 'https://hook')
    settings = {'music': {'download': {'storage': {'egress_stats_bucket_name': 'stats'},
                                       'egress_report': {'failure_threshold': 0.3, 'min_attempts': 10}}}}
    await downloader_cli.run_egress_report(settings)
    report.assert_awaited_once_with('stats', 'https://hook', threshold=0.3, min_attempts=10)


@pytest.mark.asyncio
async def test_run_egress_report_defaults(mocker, monkeypatch):
    '''Without an egress_report block the defaults apply.'''
    report = mocker.patch.object(downloader_cli, 'run_report', mocker.AsyncMock())
    monkeypatch.setenv('EGRESS_REPORT_WEBHOOK_URL', 'https://hook')
    await downloader_cli.run_egress_report(
        {'music': {'download': {'storage': {'egress_stats_bucket_name': 'stats'}}}})
    report.assert_awaited_once_with('stats', 'https://hook', threshold=0.2, min_attempts=50)


@pytest.mark.asyncio
async def test_run_egress_report_requires_bucket_and_webhook(monkeypatch):
    '''Missing config fails the job rather than quietly doing nothing.'''
    monkeypatch.delenv('EGRESS_REPORT_WEBHOOK_URL', raising=False)
    with pytest.raises(DiscordBotException, match='egress_stats_bucket_name'):
        await downloader_cli.run_egress_report({})
    with pytest.raises(DiscordBotException, match='EGRESS_REPORT_WEBHOOK_URL'):
        await downloader_cli.run_egress_report(
            {'music': {'download': {'storage': {'egress_stats_bucket_name': 'stats'}}}})


@pytest.mark.asyncio
async def test_main_loop_runs_the_egress_stats_tracker(mocker):
    '''A configured tracker is scheduled alongside the drivers and given the stop event.'''
    redis_manager, server, metrics = shutdown_mocks(mocker)
    worker = _pod_worker(mocker)
    seen = []

    async def _run(evt):
        await evt.wait()
    worker.run = _run

    async def _tracker_run(evt):
        seen.append(evt)
        await evt.wait()
    tracker = mocker.Mock(recent=None)
    tracker.run = _tracker_run

    captured = capture_signals(mocker)
    await asyncio.gather(
        downloader_cli.main_loop(worker, server, None, redis_manager, metrics, None,
                                 egress_stats=tracker),
        fire_sigterm(captured),
    )

    assert len(seen) == 1
    assert seen[0].is_set()


@pytest.mark.asyncio
async def test_main_loop_runs_the_recent_outcomes_flusher(mocker):
    '''The tracker's RecentOutcomes is scheduled too, so it flushes on the stop event.'''
    redis_manager, server, metrics = shutdown_mocks(mocker)
    worker = _pod_worker(mocker)
    seen = []

    async def _run(evt):
        await evt.wait()
    worker.run = _run

    async def _stats_run(evt):
        await evt.wait()

    async def _recent_run(evt):
        seen.append(evt)
        await evt.wait()
    tracker = mocker.Mock()
    tracker.run = _stats_run
    tracker.recent.run = _recent_run

    captured = capture_signals(mocker)
    await asyncio.gather(
        downloader_cli.main_loop(worker, server, None, redis_manager, metrics, None,
                                 egress_stats=tracker),
        fire_sigterm(captured),
    )

    assert len(seen) == 1 and seen[0].is_set()


def test_parse_download_pause():
    """Absent or all-zero means no pause; a bad shape or order fails at startup."""
    assert downloader_cli.parse_download_pause(None) is None
    assert downloader_cli.parse_download_pause([0, 0]) is None
    assert downloader_cli.parse_download_pause([5, 15]) == (5.0, 15.0)
    for bad in ('5', [5], [5, 1, 2], [-1, 3], [10, 5]):
        with pytest.raises(DiscordBotException):
            downloader_cli.parse_download_pause(bad)


@pytest.mark.asyncio
async def test_main_loop_pauses_only_the_first_paused_drivers(mocker):
    """paused_drivers=1 of 3 gives driver 0 the pause and the others none, each with its own number."""
    redis_manager, server, metrics = shutdown_mocks(mocker)
    worker = _pod_worker(mocker)

    async def _run(evt):
        await evt.wait()

    worker.run = _run
    seen = {}
    real_drive = downloader_cli._drive_worker  # pylint: disable=protected-access

    async def _spy_drive(drv_worker, evt, log, health, **kwargs):
        seen[kwargs['driver']] = kwargs['pause']
        await real_drive(drv_worker, evt, log, health, **kwargs)

    mocker.patch.object(downloader_cli, '_drive_worker', new=_spy_drive)
    captured = {}
    mocker.patch.object(cli_common.signal, 'signal', new=captured.__setitem__)
    await asyncio.gather(
        downloader_cli.main_loop(worker, server, None, redis_manager, metrics, None,
                                 driver_count=3, pause=(5.0, 15.0), paused_drivers=1),
        fire_sigterm(captured),
    )
    assert seen == {0: (5.0, 15.0), 1: None, 2: None}


def test_run_pause_defaults_to_none(mocker):
    """No download_pause_seconds: nobody pauses."""
    mocks = _patch_collaborators(mocker)
    downloader_cli.run(_settings(), GeneralConfig())
    kwargs = mocks['run_downloader'].call_args.kwargs
    assert kwargs['pause'] is None


def test_run_pause_applies_to_every_driver_unless_limited(mocker):
    """download_pause_seconds alone paces all drivers; download_pause_drivers limits it to the first N."""
    mocks = _patch_collaborators(mocker)
    base = {'egress_mode': 'mullvad-socks5', 'egress_exits': ['a', 'b', 'c'], 'worker_count': 2,
            'download_pause_seconds': [5, 15]}
    downloader_cli.run(_settings(extra_download=base), GeneralConfig())
    kwargs = mocks['run_downloader'].call_args.kwargs
    assert (kwargs['pause'], kwargs['paused_drivers']) == ((5.0, 15.0), 2)
    downloader_cli.run(_settings(extra_download={**base, 'download_pause_drivers': 1}), GeneralConfig())
    assert mocks['run_downloader'].call_args.kwargs['paused_drivers'] == 1
    downloader_cli.run(_settings(extra_download={**base, 'download_pause_drivers': 9}), GeneralConfig())
    assert mocks['run_downloader'].call_args.kwargs['paused_drivers'] == 2


def test_run_forwards_the_failure_park_floor(mocker):
    """music.download.youtube_failure_park_seconds reaches the worker; unset means 0 (no floor)."""
    mocks = _patch_collaborators(mocker)
    downloader_cli.run(_settings(), GeneralConfig())
    assert mocks['RedisDownloadWorker'].call_args.kwargs['failure_park_seconds'] == 0
    downloader_cli.run(_settings(extra_download={'youtube_failure_park_seconds': 1200}), GeneralConfig())
    assert mocks['RedisDownloadWorker'].call_args.kwargs['failure_park_seconds'] == 1200


def test_run_forwards_the_retry_cadence(mocker):
    """music.download.retry_cadence reaches the worker; unset means the default (30, 60)."""
    mocks = _patch_collaborators(mocker)
    downloader_cli.run(_settings(), GeneralConfig())
    assert mocks['RedisDownloadWorker'].call_args.kwargs['retry_cadence'] == downloader_cli.DEFAULT_RETRY_CADENCE
    downloader_cli.run(_settings(extra_download={'retry_cadence': [0, 0, 2, 4]}), GeneralConfig())
    assert mocks['RedisDownloadWorker'].call_args.kwargs['retry_cadence'] == [0, 0, 2, 4]


def test_run_warns_about_the_retry_keys_retry_cadence_replaced(mocker, caplog):
    """A config still carrying max_download_retries / retry_backoff_seconds_minimum is told so."""
    _patch_collaborators(mocker)
    with caplog.at_level('WARNING'):
        downloader_cli.run(_settings(extra_download={'max_download_retries': 7,
                                                     'retry_backoff_seconds_minimum': 5}), GeneralConfig())
    assert 'max_download_retries, retry_backoff_seconds_minimum no longer applies' in caplog.text
    caplog.clear()
    with caplog.at_level('WARNING'):
        downloader_cli.run(_settings(), GeneralConfig())
    assert 'no longer applies' not in caplog.text
