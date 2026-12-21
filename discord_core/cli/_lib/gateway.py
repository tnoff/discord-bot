'''
Bot construction — the one entrypoint helper that needs discord.py at runtime.

Everything that touches a ``Bot`` lives here, so cli/_lib/common.py (imported by
every entrypoint) never has to name discord.py: ``build_bot`` calls
``Intents.default()``, ``when_mentioned_or`` and the ``Bot`` constructor, and the
helpers below take the Bot it builds. Starting, draining and closing it is the pod runner's job
(``cli/_lib/pod_runner.py``): a Bot is one of its ``contexts``.

Only cli.bot and cli.dispatcher build a Bot, and both ship discord.py anyway:
the gateway connects, and the dispatcher sends and edits real messages.
'''
import logging

from discord import Intents
from discord.ext.commands import Bot, when_mentioned_or

from discord_core.utils.common import GeneralConfig


def build_bot(general_config: GeneralConfig) -> Bot:
    '''Construct and return the Bot instance.'''
    logger = logging.getLogger('main')
    logger.debug('Main :: Generating Intents')
    intents = Intents.default()
    for intent in list(general_config.intents):
        logger.debug(f'Main :: Adding extra intents: {intent}')
        setattr(intents, intent, True)

    return Bot(
        command_prefix=when_mentioned_or('!'),
        description='Discord bot',
        intents=intents,
    )


async def unload_cogs(cog_list: list) -> None:
    '''Call cog_unload() on every cog that exposes it, logging any errors.'''
    logger = logging.getLogger('main')
    for cog in cog_list:
        if hasattr(cog, 'cog_unload'):
            try:
                logger.debug(f'Main :: Calling cog_unload on {cog.__class__.__name__}')
                await cog.cog_unload()
            except Exception as e:
                logger.exception(f'Main :: Error during cog_unload for {cog.__class__.__name__}: {str(e)}')


def register_on_ready(bot: Bot, general_config: GeneralConfig, logger) -> None:
    '''Register an on_ready event that logs guild membership and enforces the rejectlist.'''
    rejectlist_guilds = list(general_config.rejectlist_guilds)
    logger.info(f'Main :: Gathered guild reject list {rejectlist_guilds}')

    @bot.event
    async def on_ready():
        logger.info(f'Main :: Starting bot, logged in as {bot.user} (ID: {bot.user.id})')
        guilds = [guild async for guild in bot.fetch_guilds(limit=150)]
        for guild in guilds:
            if guild.id in rejectlist_guilds:
                logger.info(f'Main :: Bot currently in guild {guild.id} thats within reject list, leaving server')
                await guild.leave()
                continue
            logger.info(f'Main :: Bot associated with guild {guild.id} with name "{guild.name}"')
