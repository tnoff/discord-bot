'''
Commands process: HTTP-only, runs the logic behind the gateway's commands (#1030).
No gateway connection and no Discord token; it replies through the dispatcher pod.

Configure with:
    general.dispatch_http_url — Dispatcher pod URL; every reply goes through it (required —
                                raises DiscordBotException if missing)
    general.database_http_url — discord-db pod URL; the markov and playlist commands read and write
                                through it (required — raises DiscordBotException if missing)
    markov.server_reject_list — optional guild ids markov refuses to run for (the history loop runs in the db pod, #1358)
    role.*                    — per-guild role rules for the role commands, see docs/role.md (optional)
    music.playlist.server_playlist_max_size — most items a playlist holds (default 64; merge and save honour it)
    music.general.message_delete_after — seconds before music and playlist replies are removed (default 300)
    music.broker_client.url — broker pod URL: the play queue and history, gateway intents (required)
    music.download_client.url — downloader pod URL (required)
    music.youtube_music_search_client.url — search pod URL, for the search queue (required)
    music.media_search_client.url — search pod URL, where `!play` inputs are posted (required)
    music.player.queue_max_size — longest play queue (default 128)
    general.commands_server   — {host, port} for the HTTP server (default 0.0.0.0:8086)
    general.redis_url / general.redis_sentinel — Redis connection: accepted commands wait there until run (required)
    general.monitoring        — optional OTLP / health-server config
'''
from uuid import uuid4
from typing import Awaitable, Callable

import click

from discord_core.clients.http_client_base import enable_request_spans
from discord_core.cli._lib.common import parse_and_validate_config, run_loop, setup_observability
from discord_core.cli._lib.pod_runner import PodSpec, Worker, run_pod
from discord_core.cli._lib.worker_pod import require_redis_manager
from discord_core.clients.redis_client import RedisManager
from discord_core.clients.http_broker_client import HttpBrokerClient
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig
from discord_core.utils.pod_lifecycle import PodName
from discord_core.utils.player_queue import PlayerQueue
from discord_core.utils.track_queuer import TrackQueuer
from discord_core.clients.http_download_client import HttpDownloadClient

from discord_commands.clients.http_guild_analytics_store import HttpGuildAnalyticsStore
from discord_commands.clients.http_guild_roles_client import HttpGuildRolesClient
from discord_commands.clients.http_markov_store import HttpMarkovStore
from discord_commands.clients.http_media_search_client import HttpMediaSearchClient
from discord_commands.clients.http_playlist_store import HttpPlaylistStore
from discord_commands.clients.http_youtube_music_search_client import HttpYoutubeMusicSearchClient
from discord_commands.command_logic.broker_player_gateway import BrokerPlayerGateway
from discord_commands.command_logic.music import MusicCommands
from discord_commands.command_logic.playlist import PlaylistCommands
from discord_commands.command_logic.reply import dispatcher_reply
from discord_commands.command_logic.role import RoleCommands
from discord_commands.handlers import build_handlers
from discord_commands.servers.commands_health_server import CommandsHealthServer
from discord_commands.servers.commands_server import CommandsHttpServer
from discord_commands.types.role_config import RoleConfig
from discord_commands.utils.media_enqueuer import MediaEnqueuer
from discord_commands.workers.command_claims import CommandClaims
from discord_commands.workers.command_executor import CommandExecutor
from discord_commands.workers.command_metrics import CommandMetrics
from discord_commands.workers.guild_teardown import GuildTeardown


# The executor's heartbeat gauge and loop-health entry: its maintenance task, which finds guilds with commands and no
# worker and keeps the lease that stops another pod reaping this one's commands.
LOOP_COMMAND_EXECUTOR = 'command_executor'
# How much longer than a worker's own budget the pod waits for its ``stop``, so the worker's own cancel-and-log
# runs first and the pod's bound is only the last resort.
STOP_MARGIN_SECONDS = 5.0


@click.command()
@click.argument('config_file', type=click.Path(dir_okay=False))
def main(config_file):
    '''Run the commands process.'''
    enable_request_spans()
    settings, general_config = parse_and_validate_config(config_file)
    run(settings, general_config)


async def main_loop(http_server: CommandsHttpServer, executor: CommandExecutor, teardown: GuildTeardown,
                    redis_manager: RedisManager, metrics: CommandMetrics, health_server=None,
                    dispatcher: HttpGuildRolesClient | None = None,
                    closers: list[Callable[[], Awaitable]] | None = None):
    '''
    Serve until SIGTERM/SIGINT, then drain the HTTP server, stop the executor and close the clients.

    metrics : polls the queue depth into its gauges until shutdown.
    redis_manager : started before anything is served, and closed by ``run_pod`` after ``closers`` and the
        dispatcher, once the executor and teardown have stopped.
    teardown : stopped with the HTTP server, which refuses new requests in the same step, so no teardown is
        accepted after it stops.
    closers : each client's close (or stop), awaited in order after the executor and the dispatcher.

    On SIGTERM the HTTP server refuses requests and the executor stops claiming commands in one step. The
    executor then finishes the command each guild is on, within its drain budget, and what is still queued
    stays on its list for the next pod. Redis and the clients stay open until then: a command still running
    needs the dispatcher to reply.
    '''
    def watch_executor(_stop_event, health):
        executor.watch(health)

    async def stop_executor():
        await executor.close()

    workers = [
        Worker(LOOP_COMMAND_EXECUTOR, watch_executor, stop=stop_executor,
               # The executor's own budget governs: its close() cancels what outlives it and logs it.
               drain_seconds=executor.drain_seconds + STOP_MARGIN_SECONDS),
        Worker('guild_teardown', lambda _stop, _health: None, watched=False, stop=teardown.close,
               drain_seconds=teardown.grace + STOP_MARGIN_SECONDS),
        Worker('command_metrics', lambda stop, _health: [metrics.run(stop)], watched=False),
    ]
    # Redis first (run_pod): what a previous pod left on the lists is picked up before this one serves.
    await run_pod(PodSpec(
        PodName.COMMANDS.value,
        redis_manager=redis_manager,
        health_server=health_server,
        servers=[http_server],
        workers=workers,
        on_start=[executor.start, teardown.start],
        closers=([dispatcher.close] if dispatcher else []) + list(closers or []),
    ))


def _music_url(music: dict, client: str) -> str:
    '''The url of one of the music pod's peers, which the music commands cannot run without.'''
    url = music.get(client, {}).get('url')
    if not url:
        raise DiscordBotException(f'music.{client}.url required for the commands pod')
    return url


def run(settings: dict, general_config: GeneralConfig):
    '''Entry point for the commands process.'''
    logger = setup_observability(general_config)

    dispatch_http_url = settings.get('general', {}).get('dispatch_http_url')
    if not dispatch_http_url:
        raise DiscordBotException('dispatch_http_url required for the commands pod')
    dispatcher = HttpGuildRolesClient(dispatch_http_url, seam_contract=general_config.seam_contract)
    database_http_url = settings.get('general', {}).get('database_http_url')
    if not database_http_url:
        raise DiscordBotException('database_http_url required for the commands pod')
    markov_store = HttpMarkovStore(database_http_url, seam_contract=general_config.seam_contract)
    playlist_store = HttpPlaylistStore(database_http_url, seam_contract=general_config.seam_contract)
    analytics_store = HttpGuildAnalyticsStore(database_http_url, seam_contract=general_config.seam_contract)
    markov_reject_list = settings.get('markov', {}).get('server_reject_list', [])
    music = settings.get('music', {})
    reply = dispatcher_reply(dispatcher)

    broker_client = HttpBrokerClient(_music_url(music, 'broker_client'), seam_contract=general_config.seam_contract)
    download_client = HttpDownloadClient(
        _music_url(music, 'download_client'), seam_contract=general_config.seam_contract)
    youtube_music_search_client = HttpYoutubeMusicSearchClient(
        _music_url(music, 'youtube_music_search_client'), seam_contract=general_config.seam_contract)
    media_search_client = HttpMediaSearchClient(
        _music_url(music, 'media_search_client'), seam_contract=general_config.seam_contract)

    message_delete_after = music.get('general', {}).get('message_delete_after', 300)
    server_playlist_max_size = music.get('playlist', {}).get('server_playlist_max_size', 64)
    queue_max_size = music.get('player', {}).get('queue_max_size', 128)

    player_gateway = BrokerPlayerGateway(
        broker_client, PlayerQueue(broker_client, TrackQueuer(broker_client, logger, queue_max_size)))
    enqueuer = MediaEnqueuer(
        broker_client, media_search_client, dispatcher, logger, queue_max_size, message_delete_after)
    playlist = PlaylistCommands(reply, logger, playlist_store, message_delete_after, server_playlist_max_size,
                                broker_client, player_gateway, enqueuer)
    music_commands = MusicCommands(reply, broker_client, analytics_store, player_gateway, logger,
                                   message_delete_after, enqueuer, playlist)
    role_commands = RoleCommands(reply, dispatcher, RoleConfig.model_validate(settings.get('role', {})).model_dump())
    # The shared 'main' logger, the one that ships to Loki: the executor's own default logger does not, and
    # its warnings about a command cut off at shutdown are the ones worth seeing.
    redis_manager = require_redis_manager(general_config, 'the commands pod')
    claims = CommandClaims(redis_manager, uuid4().hex)
    metrics = CommandMetrics(claims)

    async def notify(envelope, message: str) -> None:
        await reply(envelope.guild_id, envelope.channel_id, message, delete_after=message_delete_after)

    executor = CommandExecutor(build_handlers(reply, logger, markov_store, markov_reject_list,
                                              playlist, music_commands, role_commands), claims, notify, logger=logger)
    teardown = GuildTeardown(download_client, youtube_music_search_client, broker_client, enqueuer, claims, logger)
    cfg = settings.get('general', {}).get('commands_server', {})
    # bandit B104: '0.0.0.0' default is intentional — the gateway reaches this pod across the docker/k8s network; override via commands_server.host config
    http_server = CommandsHttpServer(
        executor, teardown,
        host=cfg.get('host', '0.0.0.0'),  # nosec B104
        port=int(cfg.get('port', 8086)),
    )

    health_server = None
    if general_config.monitoring and general_config.monitoring.health_server \
            and general_config.monitoring.health_server.enabled:
        health_server = CommandsHealthServer(
            port=general_config.monitoring.health_server.port,
            bind_address=general_config.monitoring.health_server.bind_address,
        )

    closers = [markov_store.close, playlist_store.close, analytics_store.close, broker_client.close,
               download_client.close, youtube_music_search_client.close, media_search_client.close]
    run_loop(main_loop(http_server, executor, teardown, redis_manager, metrics, health_server=health_server,
                       dispatcher=dispatcher, closers=closers))


if __name__ == '__main__':  # pragma: no cover
    main()  # pylint: disable=no-value-for-parameter
