'''
Bot-side MarkovStore that forwards to the db pod.

The mirror of servers/database_server.py's markov routes, and the second HTTP
implementation of a persistence Protocol. Satisfies the same
interfaces.database_protocols.MarkovStore that MarkovClient does, so the Markov
cog -- which annotates against the Protocol -- selects one or the other with a
constructor change and nothing else.

**Lives in the commands pod, the only one that builds it (#1030): the markov commands run there.**

**Its own module, not beside MarkovClient**, for the reason the video-cache and
media-search splits already established: the in-process client imports SQLAlchemy
models at module scope, so co-locating them would pull SQLAlchemy into whichever
process imported this one.

'''
import logging
from typing import List

from discord_core.utils.discord_context import DiscordContextNaming

from discord_core.clients.http_store_base import HttpStoreBase
from discord_core.routes import database as database_routes
from discord_core.types.database_requests import (
    GenerateWordsRequest, GuildChannelRequest, GuildRequest)
from discord_core.types.markov import MarkovChannelEntry

logger = logging.getLogger(__name__)


class HttpMarkovStore(HttpStoreBase):
    '''Forwards the markov store's five served calls to a remote db pod.

    The loop's four (list_channels, reset_channel, save_messages, prune_relations_before) are not here: the
    loop runs in the db pod against its local client (#1358), and database API v2 does not serve them.'''

    SPAN_PREFIX = 'markov_store'
    GROUP = database_routes.MARKOV

    async def _channel_call(self, route: str, guild_id: int, channel_id: int):
        '''
        Run one of the routes keyed by (guild, channel).

        route : Route name under the markov prefix
        guild_id : Discord guild id
        channel_id : Discord channel id
        '''
        async with self._span(route, {DiscordContextNaming.GUILD.value: guild_id,
                              DiscordContextNaming.CHANNEL.value: channel_id}):
            return await self._call(
                route, GuildChannelRequest(guild_id=guild_id, channel_id=channel_id).model_dump(mode='json'))

    async def list_guild_channel_ids(self, guild_id: int) -> List[int]:
        '''
        Return the channel ids tracked for one guild.

        guild_id : Discord guild id
        '''
        async with self._span('list_guild_channel_ids', {DiscordContextNaming.GUILD.value: guild_id}):
            return await self._call('list_guild_channel_ids', GuildRequest(guild_id=guild_id).model_dump(mode='json'))

    async def get_channel(self, guild_id: int, channel_id: int) -> MarkovChannelEntry | None:
        '''
        Return one tracked channel, or None when it is not tracked.

        guild_id : Discord guild id
        channel_id : Discord channel id
        '''
        result = await self._channel_call('get_channel', guild_id, channel_id)
        return self._validate(MarkovChannelEntry, result) if result else None

    async def add_channel(self, guild_id: int, channel_id: int) -> MarkovChannelEntry:
        '''
        Start tracking a channel and return its row.

        guild_id : Discord guild id
        channel_id : Discord channel id
        '''
        result = await self._channel_call('add_channel', guild_id, channel_id)
        return self._validate(MarkovChannelEntry, result)

    async def remove_channel(self, guild_id: int, channel_id: int) -> bool:
        '''
        Stop tracking a channel. False when it was not tracked.

        guild_id : Discord guild id
        channel_id : Discord channel id
        '''
        return await self._channel_call('remove_channel', guild_id, channel_id)

    async def generate_words(self, guild_id: int, count: int,
                             first_word: str | None = None) -> List[str]:
        '''
        Walk the chain and return up to `count` words.

        guild_id : Discord guild id
        count : How many words to walk
        first_word : Seed word, or None to start anywhere
        '''
        async with self._span('generate_words', {DiscordContextNaming.GUILD.value: guild_id}):
            return await self._call('generate_words', GenerateWordsRequest(
                guild_id=guild_id, count=count, first_word=first_word).model_dump(mode='json'))
