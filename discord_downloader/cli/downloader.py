'''
Standalone downloader process — yt-dlp + ffmpeg + S3 upload, Redis-backed queue.

Pulls MediaRequests off a redis queue (per-guild ZSETs with round-robin
fairness), runs yt-dlp/ffmpeg/S3, and posts results back to the broker pod via
HttpBrokerClient.  Multiple downloader pods can run concurrently — they share the
redis queue, the YouTube wait stamp, and the failure ZSET — but each pod drives a
SINGLE consumer loop: most deployments tunnel through one egress IP, so parallel
yt-dlp calls just race each other into the same rate-limit bucket.  Scale out with
more pods (distinct egress), not more loops per pod.

The pod also runs a DownloadHttpServer so bot pods (via HttpDownloadClient) can
submit / clear / block downloads and poll queue/backoff status over HTTP.

Configure with:
    general.redis_url / general.redis_sentinel — Redis connection (required)
    general.monitoring                 — optional OTLP / health-server config
    music.broker_client.url            — Broker pod URL (required; downloader posts
                                         IN_PROGRESS / RETRY / register_download_result)
    music.download.storage.bucket_name — S3 bucket (required for cache-mode checkout); the queue bucket when
                                    cache_bucket_name is set
    music.download.storage.cache_bucket_name — optional; set when the queue and cache buckets are split
                                    (discord-bot#1188). Only selects the queue/ key prefix: this pod never
                                    reads or writes that bucket.
    music.download.storage.egress_stats_bucket_name — optional; bucket for per-exit outcome counts
                                    (discord-bot#1327). Unset: nothing is tracked.
    music.download.egress_report       — optional; thresholds for `--egress-report` (failure_threshold
                                    default 0.2, min_attempts default 50). The webhook URL is read
                                    from EGRESS_REPORT_WEBHOOK_URL.
    music.download.egress_ejection     — optional; thresholds for `--egress-sweep`
                                    (exit_attempts, pool_attempts, dead_min_signals, flagged_min_attempts,
                                    flagged_min_rate, flagged_margin, pool_failing_rate,
                                    max_ejected_fraction)
                                    and `enforce`, a list of what to really eject: any of
                                    dead, flagged. Empty (the default) is a dry run;
                                    enforcing needs general.redis_url. See
                                    discord_downloader/utils/egress_ejection.py.
    music.download.download_dir_path   — scratch dir (default: a TemporaryDirectory)
    music.download.*                   — yt-dlp + backoff config (extra_ytdlp_options,
                                         max_video_length, banned_videos_list,
                                         youtube_wait_period_minimum, etc.)
    music.download.retry_cadence       — seconds a failed YouTube download is held off
                                         before each retry, as a list: [0, 0, 0, 2, 4, 8]
                                         is three instant retries, then 2 s, 4 s, 8 s,
                                         and 7 attempts in all (default [30, 60]; 0
                                         requeues at once; [] means no retries)
    music.download.shutdown_drain_seconds
                                       — how long a download in flight at SIGTERM gets to
                                         finish (default 240). One still running after
                                         that is cancelled and put back on the queue for
                                         the next pod. Keep the preStop sleep plus this
                                         under the pod's terminationGracePeriodSeconds
    general.downloader_server          — {host, port} for the HTTP server
                                         (default 0.0.0.0:8083)
'''
import asyncio
import logging
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import click

from discord_core.cli._lib.common import parse_and_validate_config, run_loop, setup_observability
from discord_core.cli._lib.worker_pod import (
    build_redis_health_server, drive_loop, require_broker_url, require_redis_manager,
    worker_pod_main_loop,
)
from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig, resolve_tracing_config
from discord_core.utils.loop_health import LoopHealth

from discord_core.clients.http_broker_client import HttpBrokerClient

from discord_downloader.interfaces.download_protocols import DEFAULT_RETRY_CADENCE, DRIVER_PACING
from discord_downloader.servers.download_server import DownloadHttpServer
from discord_downloader.utils.egress_report import (
    DEFAULT_FAILURE_THRESHOLD, DEFAULT_MIN_ATTEMPTS, WEBHOOK_ENV, run_report,
)
from discord_downloader.utils.egress_recent import RecentOutcomes
from discord_downloader.utils.egress_stats import EgressStatsTracker
from discord_downloader.utils.egress_sweep import SweepConfig, run_sweep
from discord_downloader.utils.integrations.egress_pool import EGRESS_MODE_HTTP_PROXY
from discord_downloader.utils.integrations.egress_probe import build_exit_probe, ExitProbe
from discord_downloader.workers.download_metrics import DownloadMetrics
from discord_downloader.workers.redis_download_worker import RedisDownloadWorker

logger = logging.getLogger(__name__)

# LoopHealth registry key for the pod's download consumer driver pool.  One key
# for the whole pool, not one per driver: the drivers are interchangeable
# consumers of the same Redis queue, so "any driver making progress" is the
# health bit that matters (same rationale as the message dispatcher's worker
# pool).  Per-driver keys would fail this pod's liveness probe whenever a single
# driver sat in a slow download — and in pool mode a driver blocked on a flagged
# exit is routine, so that would turn ordinary exit flakiness into a restart loop.
LOOP_DOWNLOADER_WORKER = 'downloader_worker'

# Keys that retry_cadence replaced. Ignored, so a config that still has them is warned
# about at startup rather than silently getting the default cadence.
REPLACED_RETRY_KEYS = ('max_download_retries', 'retry_backoff_seconds_minimum')

# How long the drivers get after SIGTERM to finish the download each holds
# (music.download.shutdown_drain_seconds). Long enough for a typical download, and
# it has to fit, with the preStop sleep, inside the pod's
# terminationGracePeriodSeconds: Kubernetes SIGKILLs at that point regardless.
DEFAULT_SHUTDOWN_DRAIN_SECONDS = 240.0


@click.command()
@click.argument('config_file', type=click.Path(dir_okay=False))
@click.option('--egress-report', is_flag=True,
              help='Instead of downloading, roll up the per-exit stats bucket, write the report '
                   'and post it to the egress-report webhook, then exit. Run daily as a CronJob.')
@click.option('--egress-sweep', is_flag=True,
              help='Instead of downloading, run one sweep: decide which exits to eject from the recent '
                   'stats and record the verdict in the stats bucket. A dry run unless '
                   'music.download.egress_ejection.enforce is set. Run every few minutes as a CronJob.')
def main(config_file, egress_report, egress_sweep):
    '''Run the standalone downloader process (Redis download worker + HTTP server).'''
    if egress_report and egress_sweep:
        raise click.UsageError('--egress-report and --egress-sweep are separate jobs; pass one')
    settings, general_config = parse_and_validate_config(config_file)
    if egress_report or egress_sweep:
        logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
        asyncio.run(run_egress_report(settings) if egress_report else run_egress_sweep(settings, general_config))
        return
    run(settings, general_config)


async def run_egress_report(settings: dict) -> None:
    '''
    `discord-downloader CONFIG --egress-report`: the daily per-exit report (discord-bot#1327).

    Needs ``music.download.storage.egress_stats_bucket_name`` and the webhook URL in the
    EGRESS_REPORT_WEBHOOK_URL environment variable; thresholds come from
    ``music.download.egress_report`` (``failure_threshold``, ``min_attempts``).  Any error
    propagates so the CronJob fails.
    '''
    download_cfg = settings.get('music', {}).get('download', {})
    bucket = (download_cfg.get('storage') or {}).get('egress_stats_bucket_name')
    if not bucket:
        raise DiscordBotException('music.download.storage.egress_stats_bucket_name is required')
    webhook_url = os.environ.get(WEBHOOK_ENV)
    if not webhook_url:
        raise DiscordBotException(f'{WEBHOOK_ENV} is required')
    report_cfg = download_cfg.get('egress_report') or {}
    await run_report(
        bucket, webhook_url,
        threshold=float(report_cfg.get('failure_threshold', DEFAULT_FAILURE_THRESHOLD)),
        min_attempts=int(report_cfg.get('min_attempts', DEFAULT_MIN_ATTEMPTS)))


async def run_egress_sweep(settings: dict, general_config: GeneralConfig | None = None) -> None:
    '''
    `discord-downloader CONFIG --egress-sweep`: one ejection sweep (discord-bot#1038): reads the
    recent outcomes the downloaders keep in Redis, so it always needs ``general.redis_url``; a dry run
    (read-only) unless ``egress_ejection.enforce`` lists what to eject.

    Needs ``music.download.storage.egress_stats_bucket_name`` (the verdict is written there); thresholds come from
    ``music.download.egress_ejection`` and the pool from ``music.download.egress_exits``.
    Any error propagates so the CronJob fails.
    '''
    download_cfg = settings.get('music', {}).get('download', {})
    bucket = (download_cfg.get('storage') or {}).get('egress_stats_bucket_name')
    if not bucket:
        raise DiscordBotException('music.download.storage.egress_stats_bucket_name is required')
    config = SweepConfig.from_dict(download_cfg.get('egress_ejection') or {})
    pool_exits = list(download_cfg.get('egress_exits') or [])
    redis_manager = require_redis_manager(general_config, 'egress sweep')
    try:
        # RedisManager.client raises until start(); the pod's main loop starts it, so
        # this one-shot path has to as well.
        await redis_manager.start()
        await run_sweep(bucket, config, redis_manager.client, pool_exits=pool_exits)
    finally:
        await redis_manager.close()


def parse_download_pause(raw) -> tuple | None:
    '''``music.download.download_pause_seconds``: ``[min, max]`` seconds, or absent for no pause.'''
    if raw is None:
        return None
    if not isinstance(raw, (list, tuple)) or len(raw) != 2:
        raise DiscordBotException('music.download.download_pause_seconds must be [min, max]')
    low, high = float(raw[0]), float(raw[1])
    if low < 0 or high < low:
        raise DiscordBotException('music.download.download_pause_seconds needs 0 <= min <= max')
    return (low, high) if high > 0 else None


async def _drive_worker(worker: RedisDownloadWorker, stop_event: asyncio.Event,
                        driver_logger: logging.Logger, health: LoopHealth,
                        driver: int = 0, pause: tuple | None = None) -> None:
    '''
    Drive the worker's consumer loop until shutdown.

    ``worker.run(stop_event)`` consumes at most one queued item per call and
    returns; the shared loop in cli/_lib/worker_pod.drive_loop re-drives it.  In
    fixed-proxy mode one driver runs, because one egress IP means concurrent
    yt-dlp calls just collide in the same rate-limit bucket; pool (socks5) mode
    runs several, each on a distinct exit (see module docstring).

    ``driver`` numbers this driver in the logs and ``pause`` is the ``(min, max)`` seconds it sits out
    after each download (None: no pause); both ride a context variable, so each driver task has its own.

    ``health`` is the pool's shared LoopHealth, registered once by the caller and
    passed in — every driver reports into it, so the pod probes healthy while any
    driver is still making progress.  Marking it stopped is the caller's job too:
    a driver returning is not the pool shutting down when its siblings are still
    running.
    '''
    DRIVER_PACING.set((driver, pause))
    await drive_loop(worker.run, stop_event, driver_logger, health,
                     'Downloader :: worker loop error, backing off')


async def main_loop(worker: RedisDownloadWorker, download_http_server: DownloadHttpServer,
                    health_server, redis_manager: RedisManager,
                    download_metrics: DownloadMetrics, exit_probe: ExitProbe | None,
                    driver_count: int = 1, broker_client=None,
                    egress_stats: EgressStatsTracker | None = None,
                    shutdown_drain_seconds: float = DEFAULT_SHUTDOWN_DRAIN_SECONDS,
                    pause: tuple | None = None, paused_drivers: int = 0):
    '''
    Run the downloader until SIGTERM/SIGINT, then drain the HTTP server and Redis.

    ``shutdown_drain_seconds`` is how long the drivers get after SIGTERM to finish
    the download each holds (music.download.shutdown_drain_seconds). The shared
    pod loop's default suits the search pod's quick items, not a download, which
    can run for minutes. A download still running after it is cancelled and put
    back on the queue for the next pod, so it is not lost, only started again.

    The drivers share ONE LoopHealth entry, registered by the shared pod loop
    rather than per driver: the drivers are interchangeable consumers of the same
    Redis queue, so "any driver making progress" is the health bit that matters,
    and per-driver entries would fail the probe whenever a single driver sat in a
    slow download (routine in pool mode, where a driver can block on a flagged
    exit).
    '''
    def _tasks(stop_event, worker_health):
        # In-pod consumer loops draining the shared Redis queue.  Pool (socks5)
        # mode fans out across driver_count concurrent drivers, each popping and
        # reserving a distinct exit so downloads run in parallel; fixed-proxy
        # mode runs a single driver.
        tasks = [_drive_worker(worker, stop_event, logger, worker_health, driver=driver,
                               pause=pause if driver < paused_drivers else None)
                 for driver in range(driver_count)]
        # Metrics poller exits on its own when stop_event is set.
        tasks.append(download_metrics.run(stop_event))
        # Egress exit probe (optional): refreshes the cached exit through the
        # proxy; failures never propagate into the download path.
        if exit_probe is not None:
            tasks.append(exit_probe.run(stop_event))
        # Pool modes get the per-exit variant instead — one cached IP per leased
        # exit, resolved through that exit's own client. Built by the worker (it
        # owns the egress strategy), scheduled here like any other poller.
        if worker.pool_exit_ip_probe is not None:
            tasks.append(worker.pool_exit_ip_probe.run(stop_event))
        if egress_stats is not None:
            tasks.append(egress_stats.run(stop_event))
            if egress_stats.recent is not None:
                tasks.append(egress_stats.recent.run(stop_event))
        return tasks

    await worker_pod_main_loop(download_http_server, health_server, redis_manager,
                               LOOP_DOWNLOADER_WORKER, 'Downloader', _tasks,
                               broker_client=broker_client, worker=worker,
                               task_drain_seconds=shutdown_drain_seconds)


def run_downloader(worker: RedisDownloadWorker, download_http_server: DownloadHttpServer,
                   health_server, redis_manager: RedisManager,
                   download_metrics: DownloadMetrics, exit_probe: ExitProbe | None,
                   driver_count: int = 1, broker_client=None,
                   egress_stats: EgressStatsTracker | None = None,
                   shutdown_drain_seconds: float = DEFAULT_SHUTDOWN_DRAIN_SECONDS,
                   pause: tuple | None = None, paused_drivers: int = 0):
    '''Schedule main_loop on an event loop.'''
    run_loop(main_loop(worker, download_http_server, health_server, redis_manager,
                       download_metrics, exit_probe, driver_count=driver_count,
                       broker_client=broker_client, egress_stats=egress_stats,
                       shutdown_drain_seconds=shutdown_drain_seconds,
                       pause=pause, paused_drivers=paused_drivers))


def run(settings: dict, general_config: GeneralConfig):
    '''Entry point for the standalone downloader process.'''
    setup_observability(general_config)

    redis_manager = require_redis_manager(general_config, 'downloader')
    broker_url = require_broker_url(settings, 'downloader')

    music_settings = settings.get('music', {})
    download_cfg = music_settings.get('download', {})
    stale_retry_keys = [key for key in REPLACED_RETRY_KEYS if key in download_cfg]
    if stale_retry_keys:
        logger.warning('music.download.%s no longer applies: the retries and their waits are now '
                       'music.download.retry_cadence (default %s)',
                       ', '.join(stale_retry_keys), list(DEFAULT_RETRY_CADENCE))
    storage_cfg = download_cfg.get('storage') or {}
    bucket_name = storage_cfg.get('bucket_name')
    broker_client = HttpBrokerClient(broker_url, bucket_name=bucket_name,
                                     seam_contract=general_config.seam_contract)

    download_dir_path = download_cfg.get('download_dir_path')
    if download_dir_path:
        download_dir = Path(download_dir_path)
    else:
        download_dir = Path(TemporaryDirectory().name)  # pylint:disable=consider-using-with
    download_dir.mkdir(exist_ok=True, parents=True)

    egress_mode = download_cfg.get('egress_mode', EGRESS_MODE_HTTP_PROXY)

    # Span-suppression toggles. Resolved here rather than inside the worker so the
    # cli stays the one place config becomes wiring, and so the omission that would
    # make them inert -- a base-class default quietly winning over a configured
    # value -- is visible in one diff instead of spread across the worker hierarchy.
    tracing_config = resolve_tracing_config(general_config)

    # Reuse the already-validated LoggingConfig off general_config — the same
    # object the cog passes as self.logging_config; get_logger tolerates None.
    worker = RedisDownloadWorker(
        general_config.logging,
        download_dir,
        redis_manager=redis_manager,
        youtube_egress_key=download_cfg.get('youtube_egress_key', 'default'),
        extra_ytdlp_options=download_cfg.get('extra_ytdlp_options'),
        max_video_length=download_cfg.get('max_video_length'),
        banned_video_list=download_cfg.get('banned_videos_list'),
        wait_period_minimum=int(download_cfg.get('youtube_wait_period_minimum', 30)),
        wait_period_max_variance=int(download_cfg.get('youtube_wait_period_max_variance', 10)),
        failure_park_seconds=int(download_cfg.get('youtube_failure_park_seconds', 0)),
        bucket_name=bucket_name,
        cache_bucket_name=storage_cfg.get('cache_bucket_name'),
        normalize_audio=bool(download_cfg.get('normalize_audio', False)),
        broker=broker_client,
        retry_cadence=download_cfg.get('retry_cadence', DEFAULT_RETRY_CADENCE),
        egress_mode=egress_mode,
        egress_exits=download_cfg.get('egress_exits'),
        egress_proxy=download_cfg.get('egress_proxy'),
        suppress_egress_probe_auto_instrumentation=(
            tracing_config.suppress_egress_probe_auto_instrumentation),
        suppress_download_readiness_auto_instrumentation=(
            tracing_config.suppress_download_readiness_auto_instrumentation),
    )

    server_cfg = settings.get('general', {}).get('downloader_server', {})
    # bandit B104: '0.0.0.0' default is intentional — bot pods reach the downloader across the docker/k8s network; override via general.downloader_server.host
    download_http_server = DownloadHttpServer(
        worker,
        host=server_cfg.get('host', '0.0.0.0'),  # nosec B104
        port=int(server_cfg.get('port', 8083)),
    )

    health_server = build_redis_health_server(general_config, redis_manager, 'downloader')

    download_metrics = DownloadMetrics(worker)

    # Exit attribution:
    #  * pool mode (mullvad-socks5, ...): each download leases a distinct exit, so
    #    the lease names the exit directly — a single-exit probe would be wrong.
    #    No probe is wired; the worker reads the leased exit_name.
    #  * fixed http-proxy mode: every download shares one exit, so probe it through
    #    the SAME proxy yt-dlp uses and cache the hostname for spans + failure logs.
    #    Selected by music.download.egress_probe (e.g. 'mullvad'); absent -> no probe
    #    and attribution reads 'unknown'. Proxy may be absent too, in which case the
    #    probe queries the exit directly.
    exit_probe = None
    if egress_mode == EGRESS_MODE_HTTP_PROXY:
        extra_ytdlp_options = download_cfg.get('extra_ytdlp_options') or {}
        exit_probe = build_exit_probe(download_cfg.get('egress_probe'),
                                      extra_ytdlp_options.get('proxy'))
        worker.set_exit_probe(exit_probe)

    # Long-term per-exit outcome counts, written to their own bucket. Off unless
    # music.download.storage.egress_stats_bucket_name is set.
    egress_stats = None
    egress_stats_bucket = storage_cfg.get('egress_stats_bucket_name')
    if egress_stats_bucket:
        egress_stats = EgressStatsTracker(
            egress_stats_bucket, logging_config=general_config.logging,
            recent=RecentOutcomes(redis_manager, logging_config=general_config.logging))
        worker.set_egress_stats(egress_stats)

    # Concurrency: pool mode fans out to worker_count drivers (each leases a distinct
    # exit), capped at the number of exits so no driver is permanently starved. The
    # fixed http-proxy mode stays single-driver — one egress IP shares one rate limit.
    driver_count = 1
    if egress_mode != EGRESS_MODE_HTTP_PROXY:
        worker_count = max(1, int(download_cfg.get('worker_count', 1)))
        driver_count = min(worker_count, len(download_cfg.get('egress_exits') or [worker_count]))

    pause = parse_download_pause(download_cfg.get('download_pause_seconds'))
    paused_drivers = 0
    if pause is not None:
        limit = download_cfg.get('download_pause_drivers')
        paused_drivers = driver_count if limit is None else max(0, min(driver_count, int(limit)))

    run_downloader(worker, download_http_server, health_server, redis_manager,
                   download_metrics, exit_probe, driver_count=driver_count,
                   broker_client=broker_client, egress_stats=egress_stats,
                   shutdown_drain_seconds=float(download_cfg.get(
                       'shutdown_drain_seconds', DEFAULT_SHUTDOWN_DRAIN_SECONDS)),
                   pause=pause, paused_drivers=paused_drivers)


if __name__ == '__main__':  # pragma: no cover
    main()  # pylint: disable=no-value-for-parameter
