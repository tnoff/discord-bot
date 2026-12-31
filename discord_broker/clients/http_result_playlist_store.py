'''
The db-pod playlist calls the download-result worker makes, as an HTTP store client.

A finished playlist-add download ends as an item in the guild's playlist, so the broker that now
hands results on (#1396) needs the same four calls the commands pod used for it. Narrower than the
commands pod's client for the reason `http_history_stores` is: the broker takes only what it uses.

Nothing here retries; the result worker owns that, because it is the one that knows a result must be
kept and tried again.
'''
from typing import List

from discord_core.clients.http_store_base import HttpStoreBase
from discord_core.routes import database as database_routes
from discord_core.types.database_requests import (
    AddItemsRequest, DeleteItemRequest, GuildRequest, PlaylistRequest)
from discord_core.types.playlist import PlaylistEntry, PlaylistItemAddOutcome, PlaylistItemWrite
from discord_core.utils.discord_context import DiscordContextNaming


class HttpResultPlaylistStore(HttpStoreBase):
    '''The playlist group's calls for adding a downloaded video to a playlist.'''

    SPAN_PREFIX = 'playlist_store'
    GROUP = database_routes.PLAYLIST

    async def list_playlists(self, guild_id: int) -> List[PlaylistEntry]:
        '''
        A guild's non-history playlists, newest first. Position in the list is the public index users type.

        guild_id : Discord guild id
        '''
        async with self._span('list_playlists', {DiscordContextNaming.GUILD.value: guild_id}):
            result = await self._call('list_playlists', GuildRequest(guild_id=guild_id).model_dump(mode='json'))
        return [self._validate(PlaylistEntry, entry) for entry in result]

    async def get_playlist(self, playlist_id: int, guild_id: int | None = None) -> PlaylistEntry | None:
        '''
        One playlist by row id, or None.

        playlist_id : Playlist row id
        guild_id : The guild the playlist belongs to, or None
        '''
        async with self._span('get_playlist', {'playlist.id': playlist_id}):
            result = await self._call('get_playlist', PlaylistRequest(
                playlist_id=playlist_id, guild_id=guild_id).model_dump(mode='json'))
        return self._validate(PlaylistEntry, result) if result else None

    async def add_items(self, playlist_id: int, items: List[PlaylistItemWrite],
                        max_size: int, guild_id: int | None = None) -> List[PlaylistItemAddOutcome]:
        '''
        Add items to a playlist, stopping when it is full. One outcome per item attempted.

        playlist_id : Playlist row id
        items : Items to add, in order
        max_size : Ceiling on the playlist's item count
        guild_id : The guild the playlist belongs to, or None
        '''
        async with self._span('add_items', {'playlist.id': playlist_id}):
            result = await self._call('add_items', AddItemsRequest(
                playlist_id=playlist_id, items=items, max_size=max_size, guild_id=guild_id).model_dump(mode='json'))
        return [self._validate(PlaylistItemAddOutcome, outcome) for outcome in result]

    async def delete_item(self, item_id: int, guild_id: int | None = None) -> bool:
        '''
        Delete one item by row id. False when it is already gone.

        item_id : PlaylistItem row id
        guild_id : The guild the item's playlist belongs to, or None
        '''
        async with self._span('delete_item'):
            return await self._call('delete_item', DeleteItemRequest(
                item_id=item_id, guild_id=guild_id).model_dump(mode='json'))
