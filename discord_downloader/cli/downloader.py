'''
Standalone downloader process — yt-dlp + ffmpeg + S3 upload, Redis-backed queue.

Pulls MediaRequests off a redis queue (per-guild ZSETs with round-robin
fairness), runs yt-dlp/ffmpeg/S3, and posts results back to the broker pod via
HttpBrokerClient.  Multiple downloader pods can run concurrently — they share the
redis queue, the YouTube wait stamp, and the failure ZSET.  Parallelism is bounded
by egress, not by the code: YouTube's rate limit is per source IP, so parallel
yt-dlp calls from one IP just race each other into the same bucket.  With a fixed
http proxy the pod drives a SINGLE consumer loop.  In a pool mode it drives
``music.download.worker_count`` loops (capped at the number of ``egress_exits``),
each leasing a distinct exit.  More pods help only when they leave from different
IPs; the deployment raises ``worker_count`` first.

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
    music.download.probe_failure_limit — optional; consecutive failed exit probes after which an
                                    exit is held out of rotation until its probes pass again
                                    (default 3; 0 never holds one out). Needs general.redis_url.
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
from pathlib import Path
from tempfile import TemporaryDirectory

import click

from discord_core.clients.http_client_base import enable_request_spans
from discord_core.cli._lib.common import parse_and_validate_config, run_loop, setup_observability
from discord_core.cli._lib.pod_runner import PodSpec, Worker, run_pod
from discord_core.cli._lib.worker_pod import (
    build_redis_health_server, drive_loop, require_broker_url, require_redis_manager, stale_block_sweep,
)
from discord_core.clients.redis_client import RedisManager
from discord_core.utils.common import GeneralConfig, resolve_tracing_config
from discord_core.utils.loop_health import LoopHealth
from discord_core.utils.pod_lifecycle import PodName
from discord_core.workers.queue_metrics import DEFAULT_POLL_INTERVAL_SECONDS

from discord_core.clients.http_broker_client import HttpBrokerClient

from discord_downloader.interfaces.download_protocols import DEFAULT_RETRY_CADENCE
from discord_downloader.servers.download_server import DownloadHttpServer
from discord_downloader.utils.integrations.egress_pool import EGRESS_MODE_HTTP_PROXY
from discord_downloader.utils.integrations.egress_probe import build_exit_probe, ExitProbe
from discord_downloader.workers.download_metrics import DownloadMetrics
from discord_downloader.workers.redis_download_worker import DEFAULT_PROBE_FAILURE_LIMIT, RedisDownloadWorker

logger = logging.getLogger(__name__)

# LoopHealth registry key for the pod's download consumer driver pool.  One key
# for the whole pool, not one per driver: the drivers are interchangeable
# consumers of the same Redis queue, so "any driver making progress" is the
# health bit that matters (same rationale as the message dispatcher's worker
# pool).  Per-driver keys would fail this pod's liveness probe whenever a single
# driver sat in a slow download — and in pool mode a driver blocked on a flagged
# exit is routine, so that would turn ordinary exit flakiness into a restart loop.
LOOP_DOWNLOADER_WORKER = 'downloader_worker'
# The pod's other jobs, by the name ``worker_healthy`` reports them under.
LOOP_DOWNLOAD_METRICS = 'download_metrics'
LOOP_EXIT_PROBE = 'egress_exit_probe'
LOOP_POOL_EXIT_IP_PROBE = 'pool_exit_ip_probe'

# Keys that retry_cadence replaced. Ignored, so a config that still has them is warned
# about at startup rather than silently getting the default cadence.
REPLACED_RETRY_KEYS = ('max_download_retries', 'retry_backoff_seconds_minimum')
# Removed with automatic exit ejection (the sweep job): ignored, and warned about the same way.
REMOVED_EJECTION_KEYS = ('egress_ejection',)
# Removed with the daily egress report: the per-exit outcome counts it read are no longer written.
REMOVED_EGRESS_REPORT_KEYS = ('egress_report',)
REMOVED_EGRESS_STATS_STORAGE_KEYS = ('egress_stats_bucket_name',)

# How long the drivers get after SIGTERM to finish the download each holds
# (music.download.shutdown_drain_seconds). Long enough for a typical download, and
# it has to fit, with the preStop sleep, inside the pod's
# terminationGracePeriodSeconds: Kubernetes SIGKILLs at that point regardless.
DEFAULT_SHUTDOWN_DRAIN_SECONDS = 240.0


@click.command()
@click.argument('config_file', type=click.Path(dir_okay=False))
def main(config_file):
    '''Run the standalone downloader process (Redis download worker + HTTP server).'''
    enable_request_spans()
    settings, general_config = parse_and_validate_config(config_file)
    run(settings, general_config)


async def _drive_worker(worker: RedisDownloadWorker, stop_event: asyncio.Event,
                        driver_logger: logging.Logger, health: LoopHealth) -> None:
    '''
    Drive the worker's consumer loop until shutdown.

    ``worker.run(stop_event)`` consumes at most one queued item per call and
    returns; the shared loop in cli/_lib/worker_pod.drive_loop re-drives it.  In
    fixed-proxy mode one driver runs, because one egress IP means concurrent
    yt-dlp calls just collide in the same rate-limit bucket; pool (socks5) mode
    runs several, each on a distinct exit (see module docstring).

    ``health`` is the pool's shared LoopHealth, registered once by the caller and
    passed in — every driver reports into it, so the pod probes healthy while any
    driver is still making progress.  Marking it stopped is the caller's job too:
    a driver returning is not the pool shutting down when its siblings are still
    running.
    '''
    await drive_loop(worker.run, stop_event, driver_logger, health,
                     'Downloader :: worker loop error, backing off')


async def main_loop(worker: RedisDownloadWorker, download_http_server: DownloadHttpServer,
                    health_server, redis_manager: RedisManager,
                    download_metrics: DownloadMetrics, exit_probe: ExitProbe | None,
                    driver_count: int = 1, broker_client=None,
                    shutdown_drain_seconds: float = DEFAULT_SHUTDOWN_DRAIN_SECONDS):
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
    def drive(stop_event, worker_health):
        # In-pod consumer loops draining the shared Redis queue.  Pool (socks5)
        # mode fans out across driver_count concurrent drivers, each popping and
        # reserving a distinct exit so downloads run in parallel; fixed-proxy
        # mode runs a single driver.
        return [_drive_worker(worker, stop_event, logger, worker_health) for _ in range(driver_count)]

    def poll_metrics(stop_event, metrics_health):
        return [download_metrics.run(stop_event, health=metrics_health)]

    workers = [
        # The drivers' own budget: a download still running after it is cancelled and put back on the queue.
        Worker(LOOP_DOWNLOADER_WORKER, drive, drain_seconds=shutdown_drain_seconds),
        # Watched: a poller that stops refreshing leaves queue_depth frozen at its last value.
        Worker(LOOP_DOWNLOAD_METRICS, poll_metrics, interval_seconds=DEFAULT_POLL_INTERVAL_SECONDS),
    ]
    # The egress probes are best-effort: a proxy that is away is expected, and is reported through the egress
    # metrics. They are not watched, because a stalled probe must not restart a pod that is downloading fine.
    # Supervision still sees one that dies outright.
    if exit_probe is not None:
        # Refreshes the cached exit through the proxy; failures never propagate into the download path.
        workers.append(Worker(LOOP_EXIT_PROBE, lambda stop_event, _health: [exit_probe.run(stop_event)],
                              watched=False))
    if worker.pool_exit_ip_probe is not None:
        # Pool modes get the per-exit variant instead: one cached IP per leased exit, resolved through that
        # exit's own client. Built by the worker (it owns the egress strategy), scheduled here like any other.
        workers.append(Worker(LOOP_POOL_EXIT_IP_PROBE,
                              lambda stop_event, _health: [worker.pool_exit_ip_probe.run(stop_event)],
                              watched=False))

    await run_pod(PodSpec(
        PodName.DOWNLOADER.value,
        redis_manager=redis_manager,
        health_server=health_server,
        servers=[download_http_server],
        workers=workers,
        on_start=[stale_block_sweep(worker, 'Downloader')] if worker is not None else [],
        # The drivers have stopped, so the broker session has no in-flight work; it closes before Redis.
        closers=[broker_client.close] if broker_client is not None else [],
    ))


def run_downloader(worker: RedisDownloadWorker, download_http_server: DownloadHttpServer,
                   health_server, redis_manager: RedisManager,
                   download_metrics: DownloadMetrics, exit_probe: ExitProbe | None,
                   driver_count: int = 1, broker_client=None,
                   shutdown_drain_seconds: float = DEFAULT_SHUTDOWN_DRAIN_SECONDS):
    '''Schedule main_loop on an event loop.'''
    run_loop(main_loop(worker, download_http_server, health_server, redis_manager,
                       download_metrics, exit_probe, driver_count=driver_count,
                       broker_client=broker_client,
                       shutdown_drain_seconds=shutdown_drain_seconds))


def run(settings: dict, general_config: GeneralConfig):
    '''Entry point for the standalone downloader process.'''
    setup_observability(general_config, PodName.DOWNLOADER)

    redis_manager = require_redis_manager(general_config, 'downloader')
    broker_url = require_broker_url(settings, 'downloader')

    music_settings = settings.get('music', {})
    download_cfg = music_settings.get('download', {})
    stale_retry_keys = [key for key in REPLACED_RETRY_KEYS if key in download_cfg]
    if stale_retry_keys:
        logger.warning('music.download.%s no longer applies: the retries and their waits are now '
                       'music.download.retry_cadence (default %s)',
                       ', '.join(stale_retry_keys), list(DEFAULT_RETRY_CADENCE))
    if any(key in download_cfg for key in REMOVED_EJECTION_KEYS):
        logger.warning('music.download.egress_ejection no longer applies: exits are no longer ejected by a '
                       'sweep. A failing exit is parked per exit, and one whose probes keep failing is held '
                       'out (music.download.probe_failure_limit)')
    storage_cfg = download_cfg.get('storage') or {}
    stale_report_keys = ([f'music.download.{key}' for key in REMOVED_EGRESS_REPORT_KEYS if key in download_cfg]
                         + [f'music.download.storage.{key}' for key in REMOVED_EGRESS_STATS_STORAGE_KEYS
                            if key in storage_cfg])
    if stale_report_keys:
        logger.warning('%s no longer applies: the daily egress report and the per-exit outcome counts '
                       'behind it were removed, so nothing is written to that bucket any more',
                       ', '.join(stale_report_keys))
    bucket_name = storage_cfg.get('bucket_name')
    broker_client = HttpBrokerClient(broker_url, bucket_name=bucket_name)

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
        probe_failure_limit=int(download_cfg.get('probe_failure_limit', DEFAULT_PROBE_FAILURE_LIMIT)),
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

    health_server = build_redis_health_server(general_config, redis_manager, PodName.DOWNLOADER.value)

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

    # Concurrency: pool mode fans out to worker_count drivers (each leases a distinct
    # exit), capped at the number of exits so no driver is permanently starved. The
    # fixed http-proxy mode stays single-driver — one egress IP shares one rate limit.
    driver_count = 1
    if egress_mode != EGRESS_MODE_HTTP_PROXY:
        worker_count = max(1, int(download_cfg.get('worker_count', 1)))
        driver_count = min(worker_count, len(download_cfg.get('egress_exits') or [worker_count]))

    run_downloader(worker, download_http_server, health_server, redis_manager,
                   download_metrics, exit_probe, driver_count=driver_count,
                   broker_client=broker_client,
                   shutdown_drain_seconds=float(download_cfg.get(
                       'shutdown_drain_seconds', DEFAULT_SHUTDOWN_DRAIN_SECONDS)))


if __name__ == '__main__':  # pragma: no cover
    main()  # pylint: disable=no-value-for-parameter
