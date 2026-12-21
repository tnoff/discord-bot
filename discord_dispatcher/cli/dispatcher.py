'''
Dispatcher process — HTTP-only, Redis-backed work queue, MessageDispatcher worker only.
No SQLAlchemy, no gateway connection.

Configure with:
    general.discord_token                      — Discord bot token (required for outbound REST
                                                 auth; see require_discord_token)
    general.redis_url / general.redis_sentinel — Redis connection (required — raises
                                                 DiscordBotException if neither is set)
    general.dispatch_shard_id                  — this process's shard index (default 0)
    general.dispatch_process_id                — this process's worker id for the sharded work
                                                 queue (default: a random uuid4)
    general.dispatch_server                    — {host, port} for the HTTP server
                                                 (default 0.0.0.0:8082)
    general.monitoring                         — optional OTLP / health-server config
    delete_messages.*                          — discord_channels and loop_sleep_interval; the
                                                 section's presence turns the loop on
                                                 (see docs/delete_messages.md)
'''
import asyncio
import logging
import uuid

import click
from discord.ext.commands import Bot

from discord_core.clients.http_client_base import enable_request_spans
from discord_core.cli._lib.common import (
    run_loop,
    setup_observability, parse_and_validate_config, require_discord_token,
)
from discord_core.cli._lib.gateway import bot_lifecycle, build_bot
from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase, PodName

from discord_core.workers.redis_queues import RedisBundleStore, RedisWorkQueue

from discord_dispatcher.workers.delete_messages import DeleteMessagesConfig, RedisScanLock
from discord_dispatcher.workers.delete_schedule import RedisDeleteSchedule
from discord_dispatcher.servers.dispatch_health_server import DispatchHealthServer
from discord_dispatcher.servers.dispatch_server import DispatchHttpServer
from discord_dispatcher.workers.message_dispatcher import MessageDispatcher


@click.command()
@click.argument('config_file', type=click.Path(dir_okay=False))
def main(config_file):
    '''Run the dispatcher process (HTTP-only, no gateway connection).'''
    enable_request_spans()
    settings, general_config = parse_and_validate_config(config_file)
    run(settings, general_config)


async def main_loop(bot: Bot, token: str, redis_manager: RedisManager, dispatcher: MessageDispatcher,
                    health_server=None, dispatch_http_server=None):
    '''Main loop for the dispatcher process.'''
    logger = logging.getLogger('main')
    await redis_manager.start()
    await dispatcher.start()

    async def _on_shutdown():
        # DRAINING: the server refuses new requests and the workers dequeue no more, both before anything waits.
        # Neither waits on the other; the order of what follows is the part that matters.
        if dispatch_http_server:
            dispatch_http_server.start_draining()
        dispatcher.start_draining()
        # Drain the HTTP server FIRST so no dispatch POST is accepted after the
        # work queue's Redis handle closes under it. Without this the server kept
        # listening on 8082 through dispatcher.stop() and redis_manager.close(),
        # and a request landing in that window got a 202 for work that was never
        # queued — send_message() fires its enqueue into a detached task, so the
        # failure never reached the caller. Mirrors cli/broker.py and
        # cli/downloader.py, which both drain before closing Redis.
        if dispatch_http_server:
            logger.info('Main :: Draining dispatch server...')
            await dispatch_http_server.drain_and_stop()
        await dispatcher.stop()
        # Everything that used Redis has stopped; only its client is left to close.
        POD_LIFECYCLE.advance(Phase.CLOSING)
        await redis_manager.close()

    async with bot_lifecycle(bot, [], health_server=health_server, on_shutdown=_on_shutdown, pod=PodName.DISPATCHER.value):
        if dispatch_http_server:
            asyncio.create_task(dispatch_http_server.serve())
        logger.info('Main :: Starting dispatcher for HA mode')
        await bot.login(token)
        # No gateway connection here, so there is no on_ready: logged in, with the HTTP server and the
        # dispatcher up, is as ready as this pod gets.
        POD_LIFECYCLE.advance(Phase.RUNNING)
        while not bot.is_closed():
            await asyncio.sleep(1)


def run_bot(general_config: GeneralConfig, bot: Bot, redis_manager: RedisManager,
            dispatcher: MessageDispatcher, health_server=None, dispatch_http_server=None):
    '''Schedule main_loop on an existing event loop or start a new one.'''
    run_loop(main_loop(bot, require_discord_token(general_config), redis_manager, dispatcher,
                       health_server=health_server,
                       dispatch_http_server=dispatch_http_server))


def run(settings: dict, general_config: GeneralConfig):
    '''Entry point for the dispatcher process.'''
    setup_observability(general_config)

    if not (general_config.redis_url or general_config.redis_sentinel):
        raise DiscordBotException('Redis required for dispatcher HA mode')

    redis_manager = RedisManager.from_general_config(general_config)

    bundle_store = RedisBundleStore(redis_manager)
    shard_id = int(settings.get('general', {}).get('dispatch_shard_id', 0))
    process_id = settings.get('general', {}).get('dispatch_process_id') or str(uuid.uuid4())
    work_queue = RedisWorkQueue(redis_manager, shard_id, process_id)

    bot = build_bot(general_config)
    delete_schedule = RedisDeleteSchedule(redis_manager)
    delete_messages = None
    if settings.get('delete_messages') is not None:
        delete_messages = DeleteMessagesConfig.model_validate(settings['delete_messages'])
    dispatcher = MessageDispatcher(bot, settings, bundle_store=bundle_store, work_queue=work_queue,
                                   delete_schedule=delete_schedule, delete_messages=delete_messages,
                                   delete_messages_lock=RedisScanLock(redis_manager))

    cfg = settings.get('general', {}).get('dispatch_server', {})
    # bandit B104: '0.0.0.0' default is intentional — bot pods reach the dispatcher across the docker/k8s network; override via dispatch_server.host config
    dispatch_http_server = DispatchHttpServer(
        dispatcher, work_queue,
        host=cfg.get('host', '0.0.0.0'),  # nosec B104
        port=int(cfg.get('port', 8082)),
    )

    health_server = None
    if general_config.monitoring and general_config.monitoring.health_server \
            and general_config.monitoring.health_server.enabled:
        health_server = DispatchHealthServer(
            redis_manager,
            port=general_config.monitoring.health_server.port,
            bind_address=general_config.monitoring.health_server.bind_address,
        )

    run_bot(general_config, bot, redis_manager, dispatcher,
            health_server=health_server, dispatch_http_server=dispatch_http_server)


if __name__ == '__main__':  # pragma: no cover
    main()  # pylint: disable=no-value-for-parameter
