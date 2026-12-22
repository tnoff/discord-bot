'''
The bot process — gateway connection, all cogs, remote persistence.

The only bot entrypoint: a separate discord-dispatcher worker handles message
queuing, so dispatch_http_url is required and cogs route via HttpDispatchClient.
Registered as discord-gateway.  The single-process entrypoint that ran the gateway,
the cogs and the dispatcher in one process was retired, and the transitional
discord-bot-min alias was dropped once the deployed manifests stopped naming it
— see projects/discord-bot-ha-only in the docs repo.

Configure with:
    general.discord_token     — Discord bot token (required; see
                                require_discord_token)
    general.dispatch_http_url — Dispatcher pod URL; cogs route all outbound
                                messages through it (required — raises
                                DiscordBotException if missing)
    general.commands_http_url — Commands pod URL; the command stubs forward to it (required —
                                raises DiscordBotException if missing)
    general.include           — which optional cogs to load (markov, urban, music, role;
                                default and message_dispatcher default on) — see IncludeConfig.
                                delete_messages has no cog here: the dispatcher runs it
    general.intents           — extra discord.py Intents to enable beyond
                                Intents.default()
    general.rejectlist_guilds — guild IDs the bot leaves on sight (on_ready)
    general.monitoring        — optional OTLP / health-server config
    music.*                   — Music cog, see docs/music.md
    markov.*                  — Markov cog (read by the commands pod), see docs/markov.md
    role.*                    — RoleAssignment cog (read by the commands pod), see docs/role.md
    urban.*                   — UrbanDictionary cog, see docs/urban.md
    delete_messages.*         — read by the dispatcher pod, see docs/delete_messages.md
'''
import asyncio
import logging
import signal

import click
from discord.ext.commands import Bot

from discord_core.clients.http_client_base import enable_request_spans
from discord_core.cli._lib.common import (
    run_loop, setup_observability,
    parse_and_validate_config, require_discord_token,
)
from discord_core.cli._lib.gateway import build_bot, register_on_ready, unload_cogs
from discord_core.cli._lib.pod_runner import PodSpec, Worker, run_pod
from discord_core.clients.http_client_base import start_seam_checks
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase, PodName

from discord_core.clients.http_dispatch_client import HttpDispatchClient

from discord_gateway.cli._lib.cog_registry import POSSIBLE_COGS, load_cogs
from discord_gateway.cli.health import setup_health_server
from discord_gateway.cogs.error import CommandErrorHandler
from discord_gateway.utils.dave_compat import apply as apply_dave_compat


# The name the health server files pod_ready_check under, so pod_lifecycle_phase joins it. Not 'gateway'.
POD_NAME = PodName.GATEWAY.value


@click.command()
@click.argument('config_file', type=click.Path(dir_okay=False))
def main(config_file):
    '''Run the Discord bot process (gateway, all cogs; dispatch goes to the dispatcher pod).'''
    enable_request_spans()
    settings, general_config = parse_and_validate_config(config_file)
    run(settings, general_config)


# What unloading the cogs gets, once the loops have drained, before the bot is closed regardless. Inside the pod's
# 75s termination grace period, which also covers the 15s the kubelet waits before the signal.
UNLOAD_SECONDS = 45.0

# How often the connection worker looks at the bot, to report it healthy while it is ready.
CONNECTION_CHECK_SECONDS = 5.0


# The clients a cog builds for itself: the commands pod's, and the music cog's broker. Each owns an HTTP session.
COG_CLIENT_ATTRIBUTES = ('commands_client', 'broker_client')


def cog_client_closers(cog_list: list) -> list:
    '''The ``close`` of every outbound client the cogs built, for the pod to close after the cogs unload.

    A cog's players are cleaned up through these clients during unload, so they cannot close in it; the pod's
    closers run after. Without them each cog's session was left for the garbage collector, which warned about it
    at exit and, under test, in whichever test happened to be running when it collected.
    '''
    closers = []
    for cog in cog_list:
        for attribute in COG_CLIENT_ATTRIBUTES:
            close = getattr(getattr(cog, attribute, None), 'close', None)
            if close is not None:
                closers.append(close)
    return closers


async def main_loop(bot: Bot, cog_list: list, token: str, health_server=None, closers=None):
    '''Run the gateway until SIGTERM/SIGINT or until the bot's connection ends, then unload it and close it.

    The pod is not ready until the bot is: ``register_lifecycle_ready`` moves it to RUNNING on ``on_ready``, so the
    runner is told not to.

    The jobs are the cogs' loops (``pod_workers``) and the connection. DRAINING stops the loops first, each
    finishing the run it is on, with the connection still up: an intent being carried out joins a voice channel
    through it. Only then, in ``after_drain``, are the cogs unloaded (players cleaned up, directories removed) and
    the bot closed, which is also what ends ``bot.start``. ``closers`` are the pod's outbound clients, closed after.
    '''
    logger = logging.getLogger('main')
    connection: list[asyncio.Task] = []

    def start_bot(stop: asyncio.Event, health):
        async def connect():
            logger.info('Main :: Starting bot in HA mode')
            task = asyncio.create_task(bot.start(token))
            connection.append(task)
            stopped = asyncio.create_task(stop.wait())
            # The connection is watched like any worker: it is healthy while the bot is connected and ready, and
            # a reconnect that drags on goes stale instead of reading as healthy.
            while not (task.done() or stopped.done()):
                if bot.is_ready():
                    health.record_success()
                await asyncio.wait({task, stopped}, timeout=CONNECTION_CHECK_SECONDS,
                                   return_when=asyncio.FIRST_COMPLETED)
            stopped.cancel()
            if not task.done():
                # Asked to stop: the connection stays up, running, until the drain has unloaded the cogs and
                # ``close_bot`` closes it.
                return
            # The connection is gone for a reason other than being asked to close. Raising ends the pod, which
            # run_pod drains and then re-raises, so the process exits non-zero.
            if task.cancelled():
                raise DiscordBotException('The Discord connection was cancelled')
            if task.exception() is not None:
                raise task.exception()
            raise DiscordBotException('The Discord connection ended without being asked to')
        return [connect()]

    async def close_bot():
        try:
            await asyncio.wait_for(unload_cogs(cog_list), UNLOAD_SECONDS)
        except asyncio.TimeoutError:
            logger.warning('Main :: Cogs still unloading after %.0fs, closing the bot anyway', UNLOAD_SECONDS)
        if not bot.is_closed():
            await bot.close()
        # Closing is what ends bot.start; wait for it so the connection is not left to be cancelled at exit.
        await asyncio.gather(*connection, return_exceptions=True)

    async def add_cogs():
        for cog in cog_list:
            await bot.add_cog(cog)

    cog_workers = [worker for cog in cog_list if hasattr(cog, 'pod_workers') for worker in cog.pod_workers()]
    await run_pod(PodSpec(
        POD_NAME,
        health_server=health_server,
        workers=cog_workers + [Worker('bot', start_bot)],
        contexts=[bot],
        on_start=[add_cogs],
        after_drain=[close_bot],
        closers=list(closers or []),
        advance_running=False,
    ))


def run_bot(general_config: GeneralConfig, bot: Bot, cog_list: list, health_server=None, closers=None):
    '''Schedule main_loop on an existing event loop or start a new one.'''
    run_loop(main_loop(bot, cog_list, require_discord_token(general_config), health_server=health_server,
                       closers=closers))


def register_seam_checks(bot: Bot) -> None:
    """Start each client's peer route check once the gateway is up.

    Registered with ``add_listener`` rather than ``@bot.event``: the decorator
    REPLACES the handler bound to an event name, so a second ``on_ready``
    decorated anywhere would silently unregister ``register_on_ready``'s
    guild-rejectlist pass. Listeners are additive; the decorator is not.

    ``on_ready`` rather than a one-shot task because it is the first async point
    this process reaches, and the clients are built in a synchronous ``run()``.
    A gateway reconnect re-fires it, which is harmless: ``SeamContractCheck.start``
    is a no-op while its task is still live.

    **Lives here rather than in cli/_lib/common.py, and that is load-bearing.**
    common.py is imported by all six images; importing the seam-check machinery
    there pulled ``clients/http_client_base`` into the dispatcher image, which
    serves its seam and calls none — measured as +2 modules by
    tests/cli/image-closure.json. This function is bot-only, so it belongs in the
    bot-only module. See http-seam-contract.md, acceptance criterion one.

    Takes no client list. Every client that was given a seam contract config
    enrolled itself when it was built, so this covers the ones this process owns
    directly (its dispatch client) AND anything a cog built
    in ``cog_load``, which runs first. The music cog also calls
    ``start_seam_checks`` itself; both calls are no-ops for a check already
    running, and between them nothing built in either place can be missed.
    """
    async def _on_ready_seam_checks():
        start_seam_checks()
    bot.add_listener(_on_ready_seam_checks, 'on_ready')


def register_lifecycle_ready(bot: Bot) -> None:
    """Move the pod to RUNNING once the gateway is connected and ready.

    This is what lets ``/ready`` go green: the kubelet's readiness probe for this pod is HTTP ``/ready``,
    which is false until RUNNING. A listener rather than ``@bot.event`` for the same reason as
    ``register_seam_checks``: the decorator would replace ``register_on_ready``'s handler.

    Guarded on STARTING because ``on_ready`` fires again on every gateway reconnect, and advancing to
    RUNNING from DRAINING would raise (and must not flip a draining pod back to ready).
    """
    async def _on_ready_lifecycle():
        if POD_LIFECYCLE.phase == Phase.STARTING:
            POD_LIFECYCLE.advance(Phase.RUNNING)
    bot.add_listener(_on_ready_lifecycle, 'on_ready')


def run(settings: dict, general_config: GeneralConfig):
    '''Entry point for the bot process.'''
    logger = setup_observability(general_config, PodName.GATEWAY)

    general_settings = settings.get('general', {})
    dispatch_http_url = general_settings.get('dispatch_http_url')
    if not dispatch_http_url:
        raise DiscordBotException('dispatch_http_url required for HA bot mode')
    # Required, not optional: a stub with no commands pod to forward to would answer every
    # command with "unavailable", which is a bot that came up fine and does nothing.
    if not general_settings.get('commands_http_url'):
        raise DiscordBotException('commands_http_url required for HA bot mode')

    http_dispatcher = HttpDispatchClient(dispatch_http_url,
                                         seam_contract=general_config.seam_contract)
    apply_dave_compat()
    bot = build_bot(general_config)
    cog_list = [CommandErrorHandler(bot, settings, http_dispatcher)]
    cog_list += load_cogs(bot, POSSIBLE_COGS, settings, http_dispatcher)

    register_on_ready(bot, general_config, logger)
    # No client list: the dispatch client and the music cog's
    # four all enrolled themselves at construction. See SeamClientRegistry.
    register_seam_checks(bot)
    register_lifecycle_ready(bot)
    run_bot(general_config, bot, cog_list,
            health_server=setup_health_server(bot, general_config),
            closers=[http_dispatcher.close, *cog_client_closers(cog_list)])


if __name__ == '__main__':  # pragma: no cover
    main()  # pylint: disable=no-value-for-parameter
