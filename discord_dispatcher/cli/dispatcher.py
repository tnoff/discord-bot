'''
Dispatcher process — HTTP-only, Redis-backed work queue, MessageDispatcher worker only.
No SQLAlchemy, no gateway connection.

Configure with:
    general.discord_token                      — Discord bot token (required for outbound REST
                                                 auth; see require_discord_token)
    general.redis_url / general.redis_sentinel — Redis connection (required — raises
                                                 DiscordBotException if neither is set)
    general.dispatch_shard_id                  — the shard this pod serves (default 0)
    general.dispatch_shard_count               — how many shards the dispatcher is split into (default 1);
                                                 every pod puts an item on its guild's shard, and serves only
                                                 its own
    general.dispatch_process_id                — this process's worker id for the sharded work
                                                 queue (default: a random uuid4)
    general.dispatch_server                    — {host, port} for the HTTP server
                                                 (default 0.0.0.0:8082)
    general.monitoring                         — optional OTLP / health-server config
    delete_messages.*                          — discord_channels and loop_sleep_interval; the
                                                 section's presence turns the loop on
                                                 (see docs/cogs/delete_messages.md)
'''
import asyncio
import uuid

import click
from discord.ext.commands import Bot

from discord_core.clients.http_client_base import enable_request_spans
from discord_core.cli._lib.common import (
    run_loop,
    setup_observability, parse_and_validate_config, require_discord_token,
)
from discord_core.cli._lib.gateway import build_bot
from discord_core.cli._lib.pod_runner import PodSpec, Worker, run_pod
from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig
from discord_core.utils.pod_lifecycle import PodName

from discord_core.workers.redis_queues import RedisBundleStore, RedisWorkQueue

from discord_dispatcher.workers.delete_messages import DeleteMessagesConfig, RedisScanLock
from discord_dispatcher.workers.delete_schedule import RedisDeleteSchedule
from discord_dispatcher.workers.dispatch_metrics import (DEFAULT_POLL_INTERVAL_SECONDS, DispatchMetrics,
                                                          LOOP_DISPATCH_METRICS)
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
                    health_server=None, dispatch_http_server=None, metrics: DispatchMetrics | None = None):
    '''Run the dispatcher until SIGTERM/SIGINT, then drain it and close it.

    No gateway connection, so no ``on_ready``: logged in, with the HTTP server and the workers up, is as ready as
    this pod gets, and ``run_pod`` moves it to RUNNING then.

    The workers are the dispatcher's own tasks, so they are not a ``Worker``: one task waits for the stop event and
    tells the dispatcher to take no more, and ``dispatcher.stop`` runs once the server has drained. That order is
    the point. A request accepted by the server is a 202 for work that ``send_message`` fires into a detached task,
    so ``stop`` has to flush those after the last request has landed and before Redis closes. The bot stays logged
    in through the drain, because the item a worker finishes sends through it.
    '''
    async def login():
        await bot.login(token)

    def stop_taking_work(stop: asyncio.Event, _health):
        async def when_draining():
            await stop.wait()
            dispatcher.start_draining()
        return [when_draining()]

    await run_pod(PodSpec(
        PodName.DISPATCHER.value,
        redis_manager=redis_manager,
        health_server=health_server,
        servers=[dispatch_http_server] if dispatch_http_server else [],
        workers=[Worker('message_dispatcher', stop_taking_work, watched=False)] + ([
            Worker(LOOP_DISPATCH_METRICS, lambda stop, health: [metrics.run(stop, health=health)],
                   interval_seconds=DEFAULT_POLL_INTERVAL_SECONDS)] if metrics else []),
        contexts=[bot],
        on_start=[login, dispatcher.start],
        after_drain=[dispatcher.stop],
    ))


def run_bot(general_config: GeneralConfig, bot: Bot, redis_manager: RedisManager,
            dispatcher: MessageDispatcher, health_server=None, dispatch_http_server=None,
            metrics: DispatchMetrics | None = None):
    '''Schedule main_loop on an existing event loop or start a new one.'''
    run_loop(main_loop(bot, require_discord_token(general_config), redis_manager, dispatcher,
                       health_server=health_server,
                       dispatch_http_server=dispatch_http_server, metrics=metrics))


def run(settings: dict, general_config: GeneralConfig):
    '''Entry point for the dispatcher process.'''
    setup_observability(general_config, PodName.DISPATCHER)

    if not (general_config.redis_url or general_config.redis_sentinel):
        raise DiscordBotException('Redis required for dispatcher HA mode')

    redis_manager = RedisManager.from_general_config(general_config)

    bundle_store = RedisBundleStore(redis_manager)
    process_id = settings.get('general', {}).get('dispatch_process_id') or str(uuid.uuid4())
    work_queue = RedisWorkQueue(redis_manager, general_config.dispatch_shard_id, process_id,
                                shard_count=general_config.dispatch_shard_count)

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
            health_server=health_server, dispatch_http_server=dispatch_http_server,
            metrics=DispatchMetrics(work_queue, delete_schedule))


if __name__ == '__main__':  # pragma: no cover
    main()  # pylint: disable=no-value-for-parameter
