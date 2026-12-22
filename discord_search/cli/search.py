'''
Standalone search process — the shared search pod.

Pulls MediaRequests off the Redis search queue (per-guild ZSETs with round-robin
fairness), resolves each to a YouTube videoId through ytmusicapi, and puts the
resolved track back on the Redis track queue, where the track worker sends it to the
cache or the downloader.  The pod also runs a YoutubeMusicSearchHttpServer so bot pods
(via HttpYoutubeMusicSearchClient) can submit / clear / block searches and poll
queue+backoff status over HTTP.

**This is the search TIER's entrypoint, not a ytmusic-only one.**  The
media_search providers (Spotify + the YouTube Data API expansion) are thin HTTP
clients of the same shape, so they land in this image and this pod rather than
one Deployment, image pin, OCIR repo and netpol tier each — every extra pod is
another pin a revert-then-auto-bump can strand out of step with the bot, which is
what broke this seam twice.  Which is why the routes are already namespaced per
provider (/search/ytmusic, MR 4) and why this module is `search`, not
`youtube_music_search`: when the next provider lands it adds its own worker, its
own consumer loop and its own LoopHealth here, and the composite app that fronts
several route prefixes replaces the single server built below.

Like the downloader, the pod drives a SINGLE consumer loop: ytmusicapi's 429
window is per source IP and shared through Redis anyway, so parallel resolves in
one pod would just race each other into the same bucket.

Configure with:
    general.redis_url / general.redis_sentinel — Redis connection (required)
    general.monitoring                 — optional OTLP / health-server config
    general.search_server              — {host, port} for the HTTP server
                                         (default 0.0.0.0:8084)
    music.broker_client.url            — Broker pod URL (required; the pod pushes
                                         RETRY_SEARCH / FAILED lifecycle updates
                                         and registers search results)
    music.download.spotify_credentials — {client_id, client_secret} for
                                         /search/spotify (optional; absent means
                                         that route answers MISSING_CREDENTIALS)
    music.download.youtube_api_key     — YouTube Data API key for /search/youtube
                                         (optional, same rule)
    music.download.youtube_wait_period_minimum / _max_variance — 429 backoff shape
    music.download.max_youtube_music_search_retries — per-request retry budget
    music.download.failure_tracking_max_size / _max_age_seconds — failure queue
    music.download.server_queue_priority — [{server_id, priority}] used when a
                                         retried request is re-enqueued
    music.download_client.url          — Downloader pod URL; the `!play` input and track
                                         workers route tracks to it. Absent means the pod
                                         runs NO workers and leaves inputs waiting
    music.player.queue_max_size        — longest play queue, enforced here for `!play`
                                         (default 128; keep equal to the commands pod's)
'''
import asyncio
import logging
import click

from discord_core.clients.http_client_base import enable_request_spans
from discord_core.cli._lib.common import parse_and_validate_config, run_loop, setup_observability
from discord_core.cli._lib.pod_runner import PodSpec, Worker, run_pod
from discord_core.cli._lib.worker_pod import (
    build_redis_health_server, drive_loop, require_broker_url, require_redis_manager, stale_block_sweep,
)
from discord_core.clients.redis_client import RedisManager
from discord_core.servers.base import AiohttpServerBase
from discord_core.utils.common import GeneralConfig
from discord_core.utils.loop_health import LoopHealth
from discord_core.utils.pod_lifecycle import PodName
from discord_core.workers.queue_metrics import DEFAULT_POLL_INTERVAL_SECONDS

from discord_core.clients.http_broker_client import HttpBrokerClient
from discord_core.clients.http_download_client import HttpDownloadClient
from discord_core.utils.failure_queue import FailureQueue
from discord_core.utils.player_queue import PlayerQueue
from discord_core.utils.track_queuer import TrackQueuer

from discord_search.clients.media_search_client import build_media_search_client
from discord_search.servers.composite_server import CompositeHttpServer
from discord_search.servers.media_search_server import MediaSearchHttpServer
from discord_search.servers.youtube_music_search_server import YoutubeMusicSearchHttpServer
from discord_search.utils.integrations.youtube_music import YoutubeMusicClient
from discord_search.workers.redis_youtube_music_search_worker import RedisYoutubeMusicSearchWorker
from discord_search.utils.search_client import SearchClient
from discord_search.workers.search_input_queue import SearchInputQueue
from discord_search.workers.search_input_worker import SearchInputWorker
from discord_search.workers.expansion_metrics import ExpansionMetrics
from discord_search.workers.search_metrics import SearchMetrics
from discord_search.workers.search_track_queue import SearchTrackQueue
from discord_search.workers.search_track_worker import SearchTrackWorker
from discord_search.workers.youtube_music_search_driver import YoutubeMusicSearchDriver

logger = logging.getLogger(__name__)

# LoopHealth registry key for the pod's search consumer loop.
#
# Deliberately the same name the cog's search loop uses
# (cogs/music.py LOOP_YOUTUBE_MUSIC_SEARCH): it is the same logical loop, moved
# to another process at the MR 6 cutover, and the series are already separated by
# the pod's own service/job labels.  Renaming it would make the heartbeat look
# like it vanished exactly when the cutover happens.
#
# It is NOT the server's heartbeat name — QueueWorkerHttpServer publishes
# `youtube_music_search_server` for its listener, so the pod's two liveness
# signals (the consumer loop and the HTTP listener) stay distinct series.
LOOP_SEARCH_WORKER = 'youtube_music_search'
# The `!play` workers are different jobs, not a pool of one: each is its own entry, so the pod does not read
# healthy while one of them is dead and another is working.
LOOP_SEARCH_INPUT_WORKER = 'search_input_worker'
LOOP_SEARCH_TRACK_WORKER = 'search_track_worker'
# The two pollers, by the name ``worker_healthy`` reports them under.
LOOP_SEARCH_METRICS = 'search_metrics'
LOOP_EXPANSION_METRICS = 'expansion_metrics'

DEFAULT_SEARCH_SERVER_PORT = 8084


@click.command()
@click.argument('config_file', type=click.Path(dir_okay=False))
def main(config_file):
    '''Run the standalone search process (Redis search worker + HTTP server).'''
    enable_request_spans()
    settings, general_config = parse_and_validate_config(config_file)
    run(settings, general_config)


async def _drive_search(driver: YoutubeMusicSearchDriver, stop_event: asyncio.Event,
                        driver_logger: logging.Logger, health: LoopHealth) -> None:
    '''
    Drive the search loop until shutdown.

    ``driver.run_once()`` resolves at most one queued search per call and
    returns — including on the idle and backoff-slice paths, which is what keeps
    a long 429 window from reading as a wedge (!192).  The guarded while loop and
    the health reporting come from cli/_lib/worker_pod.drive_loop, shared with the
    downloader pod.
    '''
    await drive_loop(driver.run_once, stop_event, driver_logger, health,
                     'Search :: worker loop error, backing off')


class Expansion:
    '''
    The `!play` input worker and the track worker (#1356).

    Two jobs, not one, so a long expansion never holds up routing tracks that are already stored, and each is
    watched under its own name. The downloader client is closed once both have stopped, ahead of the broker
    client.
    '''

    def __init__(self, input_worker: SearchInputWorker, track_worker: SearchTrackWorker,
                 download_client: HttpDownloadClient):
        self.input_worker = input_worker
        self.track_worker = track_worker
        self.download_client = download_client

    def workers(self) -> list[Worker]:
        '''The two jobs, for the pod runner to start, watch and drain.'''
        def drive_input(stop_event, health):
            return [drive_loop(self.input_worker.run_once, stop_event, logger, health,
                               'Search :: input worker loop error, backing off')]

        def drive_track(stop_event, health):
            return [drive_loop(self.track_worker.run_once, stop_event, logger, health,
                               'Search :: track worker loop error, backing off')]

        return [Worker(LOOP_SEARCH_INPUT_WORKER, drive_input), Worker(LOOP_SEARCH_TRACK_WORKER, drive_track)]


async def main_loop(driver: YoutubeMusicSearchDriver,
                    search_http_server: AiohttpServerBase,
                    health_server, redis_manager: RedisManager,
                    search_metrics: SearchMetrics, broker_client=None,
                    worker: RedisYoutubeMusicSearchWorker | None = None,
                    expansion: Expansion | None = None,
                    expansion_metrics: ExpansionMetrics | None = None):
    '''
    Run the search pod until SIGTERM/SIGINT, then drain the HTTP server and Redis.

    ONE consumer loop for ytmusic per pod: the 429 window is shared through Redis and keyed to
    the egress IP, so a second loop here would only race the first into the same
    rate limit.  Scale with pods if that ever changes — which is also where the
    next provider's loop will slot in, as another entry in ``workers`` with
    its own LoopHealth.
    '''
    def drive_search(stop_event, search_health):
        return [_drive_search(driver, stop_event, logger, search_health)]

    def poll_search(stop_event, metrics_health):
        return [search_metrics.run(stop_event, health=metrics_health)]

    workers = [
        Worker(LOOP_SEARCH_WORKER, drive_search),
        Worker(LOOP_SEARCH_METRICS, poll_search, interval_seconds=DEFAULT_POLL_INTERVAL_SECONDS),
    ]
    if expansion is not None:
        workers += expansion.workers()
    if expansion_metrics is not None:
        # Polled even with no workers, which is when inputs piling up matters most.
        workers.append(Worker(LOOP_EXPANSION_METRICS,
                              lambda stop_event, metrics_health: [expansion_metrics.run(stop_event,
                                                                                         health=metrics_health)],
                              interval_seconds=DEFAULT_POLL_INTERVAL_SECONDS))

    # Outbound first, then redis (run_pod closes it last): the workers have stopped, so these sessions have no
    # in-flight work.
    closers = []
    if expansion is not None:
        closers.append(expansion.download_client.close)
    if broker_client is not None:
        closers.append(broker_client.close)
    await run_pod(PodSpec(
        PodName.SEARCH.value,
        redis_manager=redis_manager,
        health_server=health_server,
        servers=[search_http_server],
        workers=workers,
        on_start=[stale_block_sweep(worker, 'Search')] if worker is not None else [],
        closers=closers,
    ))


def run_search(driver: YoutubeMusicSearchDriver,
               search_http_server: AiohttpServerBase,
               health_server, redis_manager: RedisManager, search_metrics: SearchMetrics,
               broker_client=None, worker: RedisYoutubeMusicSearchWorker | None = None,
               expansion: Expansion | None = None,
               expansion_metrics: ExpansionMetrics | None = None):
    '''Schedule main_loop on an event loop.'''
    run_loop(main_loop(driver, search_http_server, health_server, redis_manager,
                       search_metrics, broker_client=broker_client, worker=worker,
                       expansion=expansion, expansion_metrics=expansion_metrics))


def build_expansion_driver(settings: dict, general_config: GeneralConfig, broker_client: HttpBrokerClient,
                           worker: RedisYoutubeMusicSearchWorker,
                           media_search_client, input_queue: SearchInputQueue, track_queue: SearchTrackQueue,
                           queue_priority: dict[int, int]) -> Expansion | None:
    '''
    Build the `!play` input worker and track worker (#1356).

    They need the downloader, so music.download_client.url gates them: a pod rolled before that is configured
    keeps serving everything else and leaves stored inputs waiting, rather than failing to start.
    Returns None when the url is absent.
    '''
    music = settings.get('music', {})
    download_url = (music.get('download_client') or {}).get('url')
    if not download_url:
        logger.warning('Search :: music.download_client.url not set, not consuming !play inputs')
        return None
    queue_max_size = music.get('player', {}).get('queue_max_size', 128)
    download_client = HttpDownloadClient(download_url, seam_contract=general_config.seam_contract)
    queuer = TrackQueuer(broker_client, logger, queue_max_size, span_prefix='search')
    input_worker = SearchInputWorker(input_queue, track_queue, broker_client, SearchClient(media_search_client),
                                     logger, queue_max_size)
    track_worker = SearchTrackWorker(track_queue, broker_client, download_client, worker,
                                     PlayerQueue(broker_client, queuer), queuer, logger,
                                     queue_priority=queue_priority)
    return Expansion(input_worker, track_worker, download_client)


def run(settings: dict, general_config: GeneralConfig):
    '''Entry point for the standalone search process.'''
    setup_observability(general_config, PodName.SEARCH)

    redis_manager = require_redis_manager(general_config, 'search')
    # No bucket_name: the search pod never checks out media, it only pushes
    # lifecycle updates and resolutions.
    broker_client = HttpBrokerClient(require_broker_url(settings, 'search'),
                                     seam_contract=general_config.seam_contract)

    download_cfg = settings.get('music', {}).get('download', {})
    # Reuse the already-validated LoggingConfig off general_config — the same
    # object the cog passes as self.logging_config; get_logger tolerates None.
    worker = RedisYoutubeMusicSearchWorker(
        general_config.logging,
        YoutubeMusicClient(),
        FailureQueue(
            max_size=int(download_cfg.get('failure_tracking_max_size', 100)),
            max_age_seconds=int(download_cfg.get('failure_tracking_max_age_seconds', 600)),
        ),
        int(download_cfg.get('youtube_wait_period_minimum', 30)),
        int(download_cfg.get('youtube_wait_period_max_variance', 10)),
        redis_manager=redis_manager,
    )

    # Guild priorities are the same config the cog reads, so a request re-enqueued
    # by a retry here keeps the priority it was submitted with instead of dropping
    # to the default bucket.
    queue_priority = {}
    for item in download_cfg.get('server_queue_priority') or []:
        queue_priority[int(item['server_id'])] = item['priority']

    # The driver pops and resolves straight off the worker: the pod IS the loop's
    # home under HA, so there is no client indirection here (and
    # HttpYoutubeMusicSearchClient deliberately has no pop/resolve surface).
    track_queue = SearchTrackQueue(redis_manager)
    driver = YoutubeMusicSearchDriver(
        worker,
        broker_client,
        track_queue,
        logger,
        max_retries=int(download_cfg.get('max_youtube_music_search_retries', 3)),
        queue_priority=queue_priority,
        idle_wait=worker.wait_for_work,
    )

    server_cfg = settings.get('general', {}).get('search_server', {})
    # bandit B104: '0.0.0.0' default is intentional — bot pods reach the search pod across the docker/k8s network; override via general.search_server.host
    host = server_cfg.get('host', '0.0.0.0')  # nosec B104
    port = int(server_cfg.get('port', DEFAULT_SEARCH_SERVER_PORT))

    # The 2nd provider family: source expansion for Spotify and YouTube-playlist
    # URLs. Credentials are optional here on purpose — an absent one yields a None
    # provider client, whose route then answers MISSING_CREDENTIALS, which the cog
    # renders into the same message a bot without credentials shows today. The pod
    # serving the route either way is what keeps "are credentials configured" a
    # question the pod answers rather than one the bot has to guess about.
    spotify_cfg = download_cfg.get('spotify_credentials') or {}
    media_search_client = build_media_search_client(
        spotify_client_id=spotify_cfg.get('client_id'),
        spotify_client_secret=spotify_cfg.get('client_secret'),
        youtube_api_key=download_cfg.get('youtube_api_key'),
    )

    # `!play` inputs POSTed to /search/input are stored in Redis under their request_id and claimed by
    # lease, so an input survives the pod that accepted it (#1356).
    input_queue = SearchInputQueue(redis_manager)
    # One bind, two route families. See servers/composite_server.py for why the
    # children's serving state has to be driven from here.
    search_http_server = CompositeHttpServer(
        [
            YoutubeMusicSearchHttpServer(worker, host=host, port=port),
            MediaSearchHttpServer(media_search_client, host=host, port=port,
                                  input_sink=input_queue),
        ],
        host=host,
        port=port,
    )

    health_server = build_redis_health_server(general_config, redis_manager, PodName.SEARCH.value)

    search_metrics = SearchMetrics(worker)

    expansion = build_expansion_driver(settings, general_config, broker_client, worker,
                                       media_search_client, input_queue, track_queue, queue_priority)

    run_search(driver, search_http_server, health_server, redis_manager, search_metrics,
               broker_client=broker_client, worker=worker, expansion=expansion,
               expansion_metrics=ExpansionMetrics(input_queue, track_queue))


if __name__ == '__main__':  # pragma: no cover
    main()  # pylint: disable=no-value-for-parameter
