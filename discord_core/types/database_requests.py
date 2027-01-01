'''
The request bodies of the database seam (routes/database.py), served by the db pod and called by the bot's
store clients and the broker's video-cache store.

Here so the clients build and the server reads the SAME model rather than each writing out the field names,
and so the contract tests read them. The envelope every route answers with is `types/database_wire.py`; the
rest of the answers are the DTOs each Protocol method returns.

A route that takes no arguments (`list_channels`, `get_deletable_entries`, `get_cache_count`) has no model: its
body is ignored.

One model serves every route that takes the same arguments, so the names say what is sent, not which route
sends it (`GuildRequest` is six routes). Every field is required unless it says otherwise, and a missing or
null one is a 422 rather than an error envelope: the request never reached the database, and sending the same
bytes again cannot fix it.
'''
from pydantic import BaseModel

from discord_core.types.playlist import PlaylistItemWrite


class GuildRequest(BaseModel):
    '''guild_analytics/get_analytics, markov/list_guild_channel_ids, playlist/{list,count}_playlists,
    playlist/{get,ensure}_history_playlist'''
    guild_id: int


class RecordPlayRequest(BaseModel):
    '''guild_analytics/record_play'''
    guild_id: int
    duration_seconds: int
    cache_hit: bool


class GuildChannelRequest(BaseModel):
    '''markov/{get,add,remove}_channel'''
    guild_id: int
    channel_id: int


class GenerateWordsRequest(BaseModel):
    '''markov/generate_words'''
    guild_id: int
    count: int
    # `!markov speak` with no seed sends null.
    first_word: str | None = None


class PlaylistRequest(BaseModel):
    '''playlist/{get,delete}_playlist, mark_queued, get_playlist_size, list_items'''
    playlist_id: int
    # The guild the row belongs to: a sharded db finds the shard by it, and a row of another guild is not there.
    guild_id: int


class GuildNameRequest(BaseModel):
    '''playlist/get_playlist_by_name, create_playlist'''
    guild_id: int
    name: str


class RenamePlaylistRequest(BaseModel):
    '''playlist/rename_playlist'''
    playlist_id: int
    name: str
    # The guild the row belongs to: a sharded db finds the shard by it, and a row of another guild is not there.
    guild_id: int


class AddItemsRequest(BaseModel):
    '''playlist/add_items: a batch, so a bad item fails the request instead of half-writing it.'''
    playlist_id: int
    items: list[PlaylistItemWrite]
    max_size: int
    # The guild the row belongs to: a sharded db finds the shard by it, and a row of another guild is not there.
    guild_id: int


class DeleteItemRequest(BaseModel):
    '''playlist/delete_item'''
    item_id: int
    # The guild the row belongs to: a sharded db finds the shard by it, and a row of another guild is not there.
    guild_id: int


class DeleteItemByIndexRequest(BaseModel):
    '''playlist/delete_item_by_index. Index 0 is the first item, not a missing argument.'''
    playlist_id: int
    index: int
    # The guild the row belongs to: a sharded db finds the shard by it, and a row of another guild is not there.
    guild_id: int


class RecordHistoryItemRequest(BaseModel):
    '''playlist/record_history_item'''
    playlist_id: int
    item: PlaylistItemWrite
    max_size: int
    # The guild the row belongs to: a sharded db finds the shard by it, and a row of another guild is not there.
    guild_id: int


class TouchLinkRequest(BaseModel):
    '''video_cache/touch_link: a guild used a cached object. The far side creates the guild's link to it or bumps the
    one it has. The object is named by its key (the audio's, under the entry's own prefix), not by a catalog row.'''
    guild_id: int
    cache_key: str
    size_bytes: int | None = None


class EvictLinksRequest(BaseModel):
    '''video_cache/evict_links: drop the links over the per-guild limits, or every link with `evict_all`.'''
    evict_all: bool = False


class CacheKeysRequest(BaseModel):
    '''video_cache/links_exist and remove_links: objects by key, whichever guild links them. A shard answers for the
    links it holds, so the caller asks every shard.'''
    cache_keys: list[str]


# The ten models /v3 took, where `guild_id` was optional (#1431). /v4 requires it; /v3 is answered until no client
# is left on it, and these are what its documents and its 422s say. Removed with /v3.
class PlaylistRequestV3(PlaylistRequest):
    '''/v3 playlist/{get,delete}_playlist, mark_queued, get_playlist_size, list_items'''
    guild_id: int | None = None


class RenamePlaylistRequestV3(RenamePlaylistRequest):
    '''/v3 playlist/rename_playlist'''
    guild_id: int | None = None


class AddItemsRequestV3(AddItemsRequest):
    '''/v3 playlist/add_items'''
    guild_id: int | None = None


class DeleteItemRequestV3(DeleteItemRequest):
    '''/v3 playlist/delete_item'''
    guild_id: int | None = None


class DeleteItemByIndexRequestV3(DeleteItemByIndexRequest):
    '''/v3 playlist/delete_item_by_index'''
    guild_id: int | None = None


class RecordHistoryItemRequestV3(RecordHistoryItemRequest):
    '''/v3 playlist/record_history_item'''
    guild_id: int | None = None


#: Every route's request model, keyed `(group, route)`; None for a route that takes no arguments.
#: Not trusted by hand: `tests/types/test_database_requests.py` checks it covers every route in
#: `routes/database.py` and that each model's fields are the arguments of the Protocol method the route is named for.
REQUESTS: dict[tuple[str, str], type[BaseModel] | None] = {
    ('guild_analytics', 'get_analytics'): GuildRequest,
    ('guild_analytics', 'record_play'): RecordPlayRequest,
    ('markov', 'list_guild_channel_ids'): GuildRequest,
    ('markov', 'get_channel'): GuildChannelRequest,
    ('markov', 'add_channel'): GuildChannelRequest,
    ('markov', 'remove_channel'): GuildChannelRequest,
    ('markov', 'generate_words'): GenerateWordsRequest,
    ('playlist', 'list_playlists'): GuildRequest,
    ('playlist', 'count_playlists'): GuildRequest,
    ('playlist', 'get_playlist'): PlaylistRequest,
    ('playlist', 'get_playlist_by_name'): GuildNameRequest,
    ('playlist', 'get_history_playlist'): GuildRequest,
    ('playlist', 'ensure_history_playlist'): GuildRequest,
    ('playlist', 'create_playlist'): GuildNameRequest,
    ('playlist', 'delete_playlist'): PlaylistRequest,
    ('playlist', 'rename_playlist'): RenamePlaylistRequest,
    ('playlist', 'mark_queued'): PlaylistRequest,
    ('playlist', 'get_playlist_size'): PlaylistRequest,
    ('playlist', 'list_items'): PlaylistRequest,
    ('playlist', 'add_items'): AddItemsRequest,
    ('playlist', 'delete_item'): DeleteItemRequest,
    ('playlist', 'delete_item_by_index'): DeleteItemByIndexRequest,
    ('playlist', 'record_history_item'): RecordHistoryItemRequest,
    ('video_cache', 'touch_link'): TouchLinkRequest,
    ('video_cache', 'evict_links'): EvictLinksRequest,
    ('video_cache', 'links_exist'): CacheKeysRequest,
    ('video_cache', 'remove_links'): CacheKeysRequest,
}


#: The request model of each route /v3 still answers as its own (`routes.database.PLAYLIST_V3`), keyed `(group, route)`.
REQUESTS_V3: dict[tuple[str, str], type[BaseModel]] = {
    ('playlist', 'get_playlist'): PlaylistRequestV3,
    ('playlist', 'delete_playlist'): PlaylistRequestV3,
    ('playlist', 'rename_playlist'): RenamePlaylistRequestV3,
    ('playlist', 'mark_queued'): PlaylistRequestV3,
    ('playlist', 'get_playlist_size'): PlaylistRequestV3,
    ('playlist', 'list_items'): PlaylistRequestV3,
    ('playlist', 'add_items'): AddItemsRequestV3,
    ('playlist', 'delete_item'): DeleteItemRequestV3,
    ('playlist', 'delete_item_by_index'): DeleteItemByIndexRequestV3,
    ('playlist', 'record_history_item'): RecordHistoryItemRequestV3,
}
