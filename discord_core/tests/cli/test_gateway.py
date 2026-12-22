from unittest.mock import AsyncMock, MagicMock

import pytest
from discord.ext.commands import Bot

from discord_core.cli._lib import gateway
from discord_core.utils.common import GeneralConfig


def _cog(unload=None):
    '''A cog stand-in whose cog_unload is the given coroutine function (or absent).'''
    cog = MagicMock(spec=['cog_unload'] if unload else [])
    if unload:
        cog.cog_unload = unload
    return cog


def test_build_bot_enables_extra_intents():
    '''Configured intent names are switched on over the default set.'''
    bot = gateway.build_bot(GeneralConfig(intents=['members', 'message_content']))
    assert isinstance(bot, Bot)
    assert bot.intents.members is True
    assert bot.intents.message_content is True
    assert bot.description == 'Discord bot'


def test_build_bot_defaults_leave_privileged_intents_off():
    '''With no extra intents, privileged ones stay at their defaults.'''
    bot = gateway.build_bot(GeneralConfig())
    assert bot.intents.members is False
    assert bot.intents.message_content is False


@pytest.mark.asyncio
async def test_unload_cogs_continues_past_failures():
    '''Every cog with cog_unload is called; one raising does not stop the rest.'''
    calls = []

    async def good():
        calls.append('good')

    async def bad():
        calls.append('bad')
        raise RuntimeError('boom')

    await gateway.unload_cogs([_cog(bad), _cog(), _cog(good)])
    assert calls == ['bad', 'good']


@pytest.mark.asyncio
async def test_register_on_ready_leaves_rejectlisted_guilds():
    '''on_ready leaves guilds on the rejectlist and keeps the others.'''
    bot = MagicMock()
    bot.user.id = 1
    bad, good = MagicMock(id=10), MagicMock(id=20)
    bad.leave = AsyncMock()
    good.leave = AsyncMock()

    async def fetch_guilds(limit):
        assert limit == 150
        for guild in (bad, good):
            yield guild

    bot.fetch_guilds = fetch_guilds
    captured = {}
    bot.event = lambda func: captured.setdefault('on_ready', func)
    gateway.register_on_ready(bot, GeneralConfig(rejectlist_guilds=[10]), MagicMock())
    await captured['on_ready']()
    bad.leave.assert_awaited_once()
    good.leave.assert_not_awaited()
