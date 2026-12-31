'''
Bot-side PlaylistStore that forwards to the db pod.

The mirror of servers/database_server.py's playlist routes, and the third HTTP
implementation of a persistence Protocol. Satisfies the same
interfaces.database_protocols.PlaylistStore that PlaylistClient does, so the
Music cog -- which annotates against the Protocol -- selects one or the other
with a constructor change and nothing else.

**Lives in core so the gateway and the commands pod can both build it (#1030, Phase 2).**

**Its own module, not beside PlaylistClient**, for the reason the video-cache and
media-search splits already established: the in-process client imports SQLAlchemy
models at module scope, so co-locating them would pull SQLAlchemy into whichever
process imported this one.

**The compound calls stay compound.** `add_items`, `record_history_item`,
`ensure_history_playlist` and `delete_item_by_index` each cross in one request,
and this is the layer where that stops being a style preference. `add_items`
against a per-item route would be one round trip per track in a queue save;
`ensure_history_playlist` split back into a read and a conditional write would be
a race between two players starting at once, resolved by a unique-constraint
violation on a path with no way to report one. The Protocol was sized per unit of
work before there was a wire; this class is what collects on that.

**The ceiling is enforced on the far side.** `max_size` is an argument rather
than something the caller checks first, because the count and the insert have to
be one transaction. Over HTTP the check-then-act version is not merely racy, it
is racy across processes with a network hop in the gap.
'''
import logging
from http import HTTPStatus
from typing import List

from aiohttp import ClientResponseError
from pydantic import BaseModel

from discord_core.utils.discord_context import DiscordContextNaming

from discord_core.clients.http_store_base import HttpStoreBase
from discord_core.routes import database as database_routes
from discord_core.types.database_requests import (
    AddItemsRequest, DeleteItemByIndexRequest, DeleteItemRequest, GuildNameRequest, GuildRequest,
    PlaylistRequest, RenamePlaylistRequest)
from discord_core.types.playlist import (
    PlaylistEntry,
    PlaylistItemAddOutcome,
    PlaylistItemEntry,
    PlaylistItemWrite,
)

logger = logging.getLogger(__name__)


class PlaylistNameTaken(Exception):
    '''The db pod answered 409: the guild already has a playlist with that name. Two creates racing get here; the
    command checks first, so a person never does. Not a store failure, and never retried.'''


class HttpPlaylistStore(HttpStoreBase):
    '''Forwards the playlist store's sixteen calls to a remote db pod.'''

    SPAN_PREFIX = 'playlist_store'
    GROUP = database_routes.PLAYLIST

    async def _guild_call(self, route: str, guild_id: int):
        '''
        Run one of the routes keyed by guild alone.

        route : Route name under the playlist prefix
        guild_id : Discord guild id
        '''
        async with self._span(route, {DiscordContextNaming.GUILD.value: guild_id}):
            return await self._call(route, GuildRequest(guild_id=guild_id).model_dump(mode='json'))

    async def _playlist_call(self, route: str, model: type[BaseModel], playlist_id: int,
                             guild_id: int | None = None, **extra):
        '''
        Run one of the routes keyed by playlist row id.

        The id is a span attribute rather than only a body field: a slow or
        failing playlist call is almost always about one playlist, and the
        alternative is reading the body off the request to find out which.

        route : Route name under the playlist prefix
        model : The route's request model
        playlist_id : Playlist row id
        guild_id : The guild the playlist belongs to, when the caller knows it (a sharded db routes by it)
        extra : Any further body fields the route takes
        '''
        async with self._span(route, {'playlist.id': playlist_id}):
            return await self._call(route, model(playlist_id=playlist_id, guild_id=guild_id,
                                                 **extra).model_dump(mode='json'))

    async def list_playlists(self, guild_id: int) -> List[PlaylistEntry]:
        '''
        Return a guild's non-history playlists, newest first.

        Order is the public index users type, and JSON array order is what
        carries it -- nothing downstream re-sorts.

        guild_id : Discord guild id
        '''
        result = await self._guild_call('list_playlists', guild_id)
        return [self._validate(PlaylistEntry, entry) for entry in result]

    async def count_playlists(self, guild_id: int) -> int:
        '''
        Return how many non-history playlists a guild has.

        guild_id : Discord guild id
        '''
        return await self._guild_call('count_playlists', guild_id)

    async def get_playlist(self, playlist_id: int, guild_id: int | None = None) -> PlaylistEntry | None:
        '''
        Return one playlist by row id, or None.

        playlist_id : Playlist row id
        guild_id : The guild the playlist belongs to, or None
        '''
        result = await self._playlist_call('get_playlist', PlaylistRequest, playlist_id, guild_id)
        return self._validate(PlaylistEntry, result) if result else None

    async def get_playlist_by_name(self, guild_id: int, name: str) -> PlaylistEntry | None:
        '''
        Return a guild's playlist with this name, or None.

        guild_id : Discord guild id
        name : Playlist name to look for
        '''
        async with self._span('get_playlist_by_name', {DiscordContextNaming.GUILD.value: guild_id}):
            result = await self._call('get_playlist_by_name', GuildNameRequest(
                guild_id=guild_id, name=name).model_dump(mode='json'))
        return self._validate(PlaylistEntry, result) if result else None

    async def get_history_playlist(self, guild_id: int) -> PlaylistEntry | None:
        '''
        Return a guild's history playlist, or None when it has none yet.

        guild_id : Discord guild id
        '''
        result = await self._guild_call('get_history_playlist', guild_id)
        return self._validate(PlaylistEntry, result) if result else None

    async def ensure_history_playlist(self, guild_id: int) -> int:
        '''
        Return the guild's history playlist id, creating it if absent.

        One request, never a read followed by a conditional write.

        guild_id : Discord guild id
        '''
        return await self._guild_call('ensure_history_playlist', guild_id)

    async def create_playlist(self, guild_id: int, name: str) -> PlaylistEntry:
        '''
        Create a playlist and return it.

        guild_id : Discord guild id
        name : Playlist name

        Raises PlaylistNameTaken when the guild already has a playlist of that name.
        '''
        async with self._span('create_playlist', {DiscordContextNaming.GUILD.value: guild_id}):
            try:
                result = await self._call('create_playlist', GuildNameRequest(
                    guild_id=guild_id, name=name).model_dump(mode='json'))
            except ClientResponseError as exc:
                if exc.status == HTTPStatus.CONFLICT:
                    raise PlaylistNameTaken(name) from exc
                raise
        return self._validate(PlaylistEntry, result)

    async def delete_playlist(self, playlist_id: int, guild_id: int | None = None) -> bool:
        '''
        Delete a playlist and every item in it.

        playlist_id : Playlist row id
        guild_id : The guild the playlist belongs to, or None
        '''
        return await self._playlist_call('delete_playlist', PlaylistRequest, playlist_id, guild_id)

    async def rename_playlist(self, playlist_id: int, name: str, guild_id: int | None = None) -> bool:
        '''
        Rename a playlist. False when there is no such playlist.

        playlist_id : Playlist row id
        name : New name
        guild_id : The guild the playlist belongs to, or None
        '''
        return await self._playlist_call('rename_playlist', RenamePlaylistRequest, playlist_id, guild_id, name=name)

    async def mark_queued(self, playlist_id: int, guild_id: int | None = None) -> bool:
        '''
        Record that a playlist was just queued.

        playlist_id : Playlist row id
        guild_id : The guild the playlist belongs to, or None
        '''
        return await self._playlist_call('mark_queued', PlaylistRequest, playlist_id, guild_id)

    async def list_items(self, playlist_id: int, guild_id: int | None = None) -> List[PlaylistItemEntry]:
        '''
        Return a playlist's items, oldest first.

        playlist_id : Playlist row id
        guild_id : The guild the playlist belongs to, or None
        '''
        result = await self._playlist_call('list_items', PlaylistRequest, playlist_id, guild_id)
        return [self._validate(PlaylistItemEntry, entry) for entry in result]

    async def add_items(self, playlist_id: int, items: List[PlaylistItemWrite],
                        max_size: int, guild_id: int | None = None) -> List[PlaylistItemAddOutcome]:
        '''
        Add items to a playlist, stopping when it is full.

        One request for the whole batch. Fewer outcomes than items means the
        playlist filled: the item that hit the ceiling reports PLAYLIST_FULL and
        the ones after it were never attempted.

        playlist_id : Playlist row id
        items : Items to add, in order
        max_size : Ceiling on the playlist's item count
        guild_id : The guild the playlist belongs to, or None
        '''
        result = await self._playlist_call(
            'add_items', AddItemsRequest, playlist_id, guild_id, items=items, max_size=max_size)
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

    async def delete_item_by_index(self, playlist_id: int, index: int,
                                   guild_id: int | None = None) -> PlaylistItemEntry | None:
        '''
        Delete the item at a zero-based position, returning what was deleted.

        Zero is a position, not an absence -- the first item in the list is the
        most commonly deleted one.

        playlist_id : Playlist row id
        index : Zero-based position in list order
        guild_id : The guild the playlist belongs to, or None
        '''
        result = await self._playlist_call(
            'delete_item_by_index', DeleteItemByIndexRequest, playlist_id, guild_id, index=index)
        return self._validate(PlaylistItemEntry, result) if result else None
