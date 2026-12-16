'''
Standalone media broker process — HTTP front-end, Redis state, remote DB.

Serves the full BrokerHttpServer surface to bot pods and download workers and
keeps all broker registry/bundle state in Redis so multiple instances can run
simultaneously.

This process holds **no database engine**. The video-cache catalog it reads and
writes lives on the discord-db pod and is reached over HTTP, which is why
[database] left the broker extra: SQLAlchemy, asyncpg and alembic are no longer
installed here and no import may reach for them. What did NOT move is the object
side -- MediaBroker still checks media out of S3 -- so this pod keeps [storage].

Configure with:
    general.redis_url             — Redis connection URL (required)
    general.database_http_url     — discord-db pod URL, e.g. http://discord-db:8085.
                                    Required when music.download.cache is enabled;
                                    without it the catalog is unreachable and the
                                    cache is disabled with a warning. Also where the
                                    history worker records plays; without it no play is
                                    counted or added to a guild's history, with a warning.
    general.broker_server         — {host, port} for the HTTP server (default 0.0.0.0:8081)
    general.dispatch_http_url     — Dispatcher URL; the broker pushes bundle-UI
                                    edits / failure summaries through it.  Without
                                    it the broker tracks bundle state but cannot
                                    update Discord messages.
    general.monitoring            — optional OTLP / health-server config
    music.storage.bucket_name     — S3 bucket (required for HA checkout); the queue bucket when
                                    cache_bucket_name is set
    music.storage.cache_bucket_name — optional S3 bucket for songs that have played. Set, the queue and
                                    cache are split (discord-bot#1188): a song is cached only after it
                                    has played. Unset, one bucket holds both, as before.
    music.download.cache          — optional video-cache config. Only
                                    enable_cache_files is read here; the eviction
                                    policy belongs to the db pod that owns the rows.
    music.general.message_delete_after — seconds before Discord auto-expires the
                                    bundle summary / failure summary messages this
                                    process sends (default 300)
    music.playlist.server_playlist_max_size — ceiling on a guild's history playlist and on a
                                    playlist a download is added to (default 64, same as the
                                    gateway's setting)
    music.player.queue_max_size   — longest play queue a finished download is added to (default 128)

Finished downloads are handed on by DownloadResultWorker (#1396). Without a db pod the worker
still queues tracks, but a playlist-add download fails with a message to the user.
'''
import asyncio
import logging
import os
import signal
from uuid import uuid4

import click

from discord_core.cli._lib.common import parse_and_validate_config, run_loop, setup_observability
from discord_core.clients.http_client_base import start_seam_checks
from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig
from discord_core.clients.http_dispatch_client import HttpDispatchClient
from discord_core.workers.redis_queues import RedisDownloadResultQueue

from discord_core.types.video_cache import MusicCacheConfig

from discord_broker.clients.http_history_stores import HttpHistoryPlaylistStore, HttpPlayAnalyticsStore
from discord_broker.clients.http_result_playlist_store import HttpResultPlaylistStore
from discord_broker.clients.http_video_cache_store import HttpVideoCacheStore
from discord_broker.servers.broker_health_server import BrokerHealthServer
from discord_broker.servers.broker_server import BrokerHttpServer
from discord_broker.workers.broker_metrics import BrokerMetrics
from discord_broker.workers.broker_wake import BrokerWake
from discord_broker.workers.broker_registry import RedisBrokerRegistry
from discord_broker.workers.download_result_claims import RESULT_WAKE_KEY, DownloadResultClaims
from discord_broker.workers.download_result_worker import DownloadResultWorker
from discord_broker.workers.gateway_intents import GatewayIntentRegistry
from discord_broker.workers.guild_queue import GuildQueueBroker
from discord_broker.workers.guild_queue_registry import GuildQueueRegistry
from discord_broker.workers.history_worker import HistoryWorker
from discord_broker.workers.redis_broker import RedisBroker
from discord_broker.workers.waking_result_queue import WakingResultQueue

logger = logging.getLogger(__name__)

# How long shutdown waits for queue-bucket clean-ups still running, inside the pod's grace period.
RETIRE_DRAIN_SECONDS = 20
# How long the background jobs (the history worker, the metrics poller) get to finish the item they
# hold once the shutdown event is set. Waited on side by side with the clean-ups above.
TASK_DRAIN_SECONDS = 20

# Mirror of MusicGeneralConfig.message_delete_after (discord_bot/cogs/music.py).
# Duplicated rather than imported: cogs.music drags the whole cog import chain
# (discord.py, spotipy, yt-dlp) into this slim process.
DEFAULT_MESSAGE_DELETE_AFTER = 300


@click.command()
@click.argument('config_file', type=click.Path(dir_okay=False))
@click.option('--flush-cache', is_flag=True,
              help='Instead of serving, delete every cached download that no queue or player '
                   'holds, then exit. Run it inside the running broker pod.')
@click.option('--yes', is_flag=True, help='With --flush-cache, do not ask for confirmation.')
def main(config_file, flush_cache, yes):
    '''Run the standalone media broker process (HTTP, Redis state, remote DB).'''
    settings, general_config = parse_and_validate_config(config_file)
    if flush_cache:
        logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
        asyncio.run(flush_cache_entries(settings, general_config, assume_yes=yes))
        return
    run(settings, general_config)


def _build_video_cache(cache_cfg: dict, database_http_url: str | None,
                       bucket_name: str | None, seam_contract=None):
    '''Construct an HttpVideoCacheStore if caching is enabled and a db pod + bucket exist.

    **max_cache_files, max_cache_size_mb and storage_type are deliberately not
    passed.** They describe the catalog, and the catalog now belongs to the db
    pod, which reads them from its own config (cli/database.build_video_cache_store).
    Sending them per request would let two callers disagree about one catalog's
    eviction policy. Only enable_cache_files is read here, because that decides
    whether THIS pod uses the catalog at all -- a local question, not a policy one.
    '''
    # Still validated through the shared model rather than read raw: it is the one
    # place enable_cache_files gets a defined default, and a typo'd key silently
    # reading as False is exactly the "looks configured, does nothing" failure the
    # warning below exists to catch.
    cache = MusicCacheConfig(**cache_cfg)
    if not cache.enable_cache_files:
        return None
    if not (database_http_url and bucket_name):
        # Loud, because the config asked for a cache and will not get one. Under
        # the in-process client a missing engine failed the same way and just as
        # quietly; with the catalog behind a URL there is one more way to
        # fat-finger it, so the silence is no longer affordable.
        logger.warning(
            'music.download.cache is enabled but %s is missing — video cache disabled.',
            'general.database_http_url' if not database_http_url else 'music.storage.bucket_name',
        )
        return None
    return HttpVideoCacheStore(database_http_url, seam_contract=seam_contract)


async def flush_cache_entries(settings: dict, general_config: GeneralConfig,
                              assume_yes: bool = False) -> int:
    '''
    Delete every cached download that nothing holds, and return how many were removed.

    This is `discord-broker CONFIG --flush-cache`, run inside the broker pod so it has
    the config, Redis, the db pod URL and the S3 gateway sidecar this needs:

        kubectl exec -it -n discord deploy/discord-broker -- \\
            discord-broker /opt/discord/cnf/discord.cnf --flush-cache

    Every catalog row is flagged on the db pod, then the broker's normal eviction runs:
    the S3 object and the row go for each entry no queue, bundle or player holds.
    Entries still in use are kept and stay flagged, so the regular cache cleanup removes
    them once they are free. Nothing playing or queued loses its file.

    It is a command rather than an HTTP route on purpose: the routes are defined in
    discord_core, which the pods pin by release tag, and a flush reachable by any pod in
    the cluster is more than this needs. kubectl access to the pod is the permission check.

    Raises DiscordBotException if the video cache is not enabled on this pod.
    '''
    general_settings = settings.get('general', {})
    music_settings = settings.get('music', {})
    storage_settings = music_settings.get('storage', {})
    bucket_name = storage_settings.get('bucket_name')
    cache_bucket_name = storage_settings.get('cache_bucket_name')
    video_cache = _build_video_cache(music_settings.get('download', {}).get('cache', {}),
                                     general_settings.get('database_http_url'),
                                     cache_bucket_name or bucket_name,
                                     seam_contract=general_config.seam_contract)
    if video_cache is None:
        raise DiscordBotException('Video cache is not enabled on this pod, nothing to flush')

    redis_manager = RedisManager.from_general_config(general_config)
    await redis_manager.start()
    try:
        broker = RedisBroker(RedisBrokerRegistry(redis_manager), video_cache=video_cache,
                             bucket_name=bucket_name, cache_bucket_name=cache_bucket_name)
        click.echo(f'{await broker.get_cache_count()} cached entries in bucket {cache_bucket_name or bucket_name}')
        if not assume_yes:
            click.confirm('Delete every entry that is not queued or playing?', abort=True)
        removed = await broker.evict_cache(evict_all=True)
        click.echo(f'Removed {removed}, kept {await broker.get_cache_count()} still in use '
                   '(flagged, so the regular cleanup removes them once they are free)')
        return removed
    finally:
        await video_cache.close()
        await redis_manager.close()


async def _drain_tasks(tasks: list[asyncio.Task], timeout: float) -> None:
    '''Give the background jobs ``timeout`` seconds to finish what they hold, then cancel them.'''
    pending = [task for task in tasks if not task.done()]
    if not pending:
        return
    _, unfinished = await asyncio.wait(pending, timeout=timeout)
    if not unfinished:
        return
    logger.warning('Main :: Broker drain budget of %ss spent, cancelling %d task(s) mid-work',
                   timeout, len(unfinished))
    for task in unfinished:
        task.cancel()
    await asyncio.gather(*unfinished, return_exceptions=True)


async def main_loop(broker_server: BrokerHttpServer, health_server, redis_manager: RedisManager,
                    broker_metrics: BrokerMetrics, video_cache=None, history_worker=None,
                    guild_queue: GuildQueueBroker | None = None,
                    result_worker: DownloadResultWorker | None = None):
    '''Run the broker until SIGTERM/SIGINT, then drain the HTTP server, Redis and the db client.

    The route checks for this pod's outbound clients -- its dispatch client and
    its video-cache store -- start here rather than at construction because
    run() is synchronous, so there is no loop yet when they are built. They are
    not named: each enrolled itself when it was given a seam contract config.
    '''
    await redis_manager.start()
    start_seam_checks()
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _handle_signal(signum, _frame):
        logger.info('Main :: Received %s, triggering graceful shutdown...', signal.Signals(signum).name)
        loop.call_soon_threadsafe(stop_event.set)

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    # Kept, not fire-and-forget: the history worker pops a play record from Redis before writing
    # it, so one killed mid-write by the process exiting is a record lost.
    tasks: list[asyncio.Task] = []
    try:
        if health_server:
            asyncio.create_task(health_server.serve())
        asyncio.create_task(broker_server.serve())
        # Both background jobs stop taking work once stop_event is set.
        tasks.append(asyncio.create_task(broker_metrics.run(stop_event)))
        if history_worker is not None:
            tasks.append(asyncio.create_task(history_worker.run(stop_event)))
        if result_worker is not None:
            tasks.append(asyncio.create_task(result_worker.run(stop_event)))
        logger.info('Main :: Broker running')
        await stop_event.wait()
    finally:
        logger.info('Main :: Draining broker server...')
        await asyncio.gather(broker_server.drain_and_stop(), _drain_tasks(tasks, TASK_DRAIN_SECONDS))
        # Queue-bucket clean-ups (a played song's copy into the cache) outlive the request that
        # started them. The server is drained, so none can start now, and they need Redis and the
        # catalog client below. Bounded, because the pod's termination grace period is: what is
        # left is removed by the queue bucket's expiry.
        if guild_queue is not None:
            try:
                await asyncio.wait_for(guild_queue.wait_for_retired(), RETIRE_DRAIN_SECONDS)
            except asyncio.TimeoutError:
                logger.warning('Main :: Queue-bucket clean-ups still running after %ss, leaving them', RETIRE_DRAIN_SECONDS)
        await redis_manager.close()
        # The catalog is an HTTP client now, so it owns an aiohttp session that
        # aiohttp complains about ("Unclosed client session") if the process exits
        # holding it. Ordered after drain_and_stop because an in-flight request may
        # still be reading the cache. Guarded on the attribute rather than on None:
        # tests pass a stub, and a stub without close() should not take the
        # shutdown path down with it.
        if video_cache is not None and hasattr(video_cache, 'close'):
            await video_cache.close()
        if history_worker is not None:
            await history_worker.close()
        if result_worker is not None:
            await result_worker.close()
        logger.info('Main :: Shutdown complete')


def run_broker(broker_server: BrokerHttpServer, health_server, redis_manager: RedisManager,
               broker_metrics: BrokerMetrics, video_cache=None, history_worker=None,
               guild_queue: GuildQueueBroker | None = None,
               result_worker: DownloadResultWorker | None = None):
    '''Schedule main_loop on an event loop.'''
    run_loop(main_loop(broker_server, health_server, redis_manager, broker_metrics,
                       video_cache=video_cache, history_worker=history_worker,
                       guild_queue=guild_queue, result_worker=result_worker))


def run(settings: dict, general_config: GeneralConfig):
    '''Entry point for the standalone broker process.'''
    setup_observability(general_config)
    redis_manager = RedisManager.from_general_config(general_config)
    registry = RedisBrokerRegistry(redis_manager)

    general_settings = settings.get('general', {})
    music_settings = settings.get('music', {})
    bucket_name = music_settings.get('storage', {}).get('bucket_name')
    cache_bucket_name = music_settings.get('storage', {}).get('cache_bucket_name')
    download_cfg = music_settings.get('download', {})
    music_general_cfg = music_settings.get('general', {})

    database_http_url = general_settings.get('database_http_url')
    video_cache = _build_video_cache(download_cfg.get('cache', {}), database_http_url,
                                     cache_bucket_name or bucket_name,
                                     seam_contract=general_config.seam_contract)

    dispatch_http_url = general_settings.get('dispatch_http_url')
    if dispatch_http_url:
        dispatcher = HttpDispatchClient(dispatch_http_url,
                                        seam_contract=general_config.seam_contract)
    else:
        # No dispatcher wired: the broker still tracks bundle state but every
        # request_bundle render / failure summary is silently dropped, so the
        # user sees no "queued / downloading / ready" messages. That failure is
        # invisible without this warning (a mis-keyed general.dispatch_http_url
        # lands here just like an intentional omission).
        logger.warning(
            'No general.dispatch_http_url configured — broker will track bundle '
            'state but cannot push any bundle UI / failure messages to Discord.'
        )
        dispatcher = None

    broker = RedisBroker(
        registry,
        video_cache=video_cache,
        bucket_name=bucket_name,
        cache_bucket_name=cache_bucket_name,
        dispatcher=dispatcher,
        # Without this the base class keeps message_delete_after=None, and every
        # message this process sends outlives the session: the "Error Details for
        # Failed Downloads" summary goes out through send_message with no
        # delete_after (nothing tracks it afterwards, so it is unreachable and
        # sits in the channel forever), and the finished "Completed N/N" bundle
        # summary neither expires nor gets dropped from the dispatcher's store.
        # The in-process path (cogs/music.py) has always passed this; the
        # standalone broker never did, so the fix that added it was a no-op in HA.
        message_delete_after=int(
            music_general_cfg.get('message_delete_after', DEFAULT_MESSAGE_DELETE_AFTER)
        ),
    )

    # The per-guild player queue, and the play-order message it keeps up to date through the same
    # dispatcher the bundle UI uses (None without one: the queue still works, silently).
    guild_queues = GuildQueueRegistry(redis_manager)

    # Plays are recorded (counted, added to the guild's history playlist) by a worker that drains
    # what `finish` queues. It needs the db pod; without one, nothing would drain the records, so
    # none are queued.
    history_worker = None
    if database_http_url:
        history_worker = HistoryWorker(
            guild_queues,
            HttpHistoryPlaylistStore(database_http_url, seam_contract=general_config.seam_contract),
            HttpPlayAnalyticsStore(database_http_url, seam_contract=general_config.seam_contract),
            max_size=int(music_settings.get('playlist', {}).get('server_playlist_max_size', 64)),
        )
    else:
        logger.warning(
            'No general.database_http_url configured — the broker cannot record plays, so no '
            'track will be counted or added to a guild history.'
        )
    guild_queue = GuildQueueBroker(
        broker, guild_queues, dispatcher, record_plays=history_worker is not None,
        ensure_history_playlist=history_worker.ensure_history_playlist if history_worker else None,
        # A played song moves from the queue bucket into the cache only when the buckets are split.
        retire_download=broker.retire_download if cache_bucket_name else None)

    # A Redis-backed result list so multiple broker pods share it and a pod restart doesn't lose
    # in-flight DownloadResults.
    result_queue = WakingResultQueue(RedisDownloadResultQueue(redis_manager),
                                     BrokerWake(redis_manager, RESULT_WAKE_KEY))
    broker_metrics = BrokerMetrics(result_queue, registry)

    gateway_intents = GatewayIntentRegistry(redis_manager)
    # Finished downloads are handed on from here, not from the commands pod (#1396). The worker id names
    # this process's processing list; another pod puts the list back if this one dies.
    result_worker = DownloadResultWorker(
        DownloadResultClaims(redis_manager, f'{os.environ.get("HOSTNAME", "broker")}-{uuid4().hex[:8]}'),
        broker, guild_queue, gateway_intents,
        HttpResultPlaylistStore(database_http_url, seam_contract=general_config.seam_contract)
        if database_http_url else None,
        queue_max_size=int(music_settings.get('player', {}).get('queue_max_size', 128)),
        server_playlist_max_size=int(music_settings.get('playlist', {}).get('server_playlist_max_size', 64)))

    broker_cfg = general_settings.get('broker_server', {})
    broker_server = BrokerHttpServer(
        broker,
        host=broker_cfg.get('host', '0.0.0.0'),  # nosec B104
        port=int(broker_cfg.get('port', 8081)),
        result_queue=result_queue,
        guild_queue=guild_queue,
        gateway_intents=gateway_intents,
    )

    health_server = None
    if (general_config.monitoring and general_config.monitoring.health_server
            and general_config.monitoring.health_server.enabled):
        health_server = BrokerHealthServer(
            redis_manager,
            port=general_config.monitoring.health_server.port,
            bind_address=general_config.monitoring.health_server.bind_address,
        )

    run_broker(broker_server, health_server, redis_manager, broker_metrics,
               video_cache=video_cache, history_worker=history_worker, guild_queue=guild_queue,
               result_worker=result_worker)
