'''
HTTP server for the persistence tier — the db pod's route family.

Fronts the stores from interfaces/database_protocols.py so the bot and the
broker can read and write the database without either of them holding an engine.
MR 2 of projects/discord-db-tier-extraction, and **inert**: nothing constructs
this yet. The entrypoint that does is MR 3.

    POST /database/guild_analytics/get_analytics  {guild_id} -> GuildAnalyticsEntry
    POST /database/guild_analytics/record_play    {guild_id, duration_seconds,
                                                   cache_hit} -> bool
    POST /database/markov/list_channels           {} -> [MarkovChannelEntry]
    POST /database/markov/list_guild_channel_ids  {guild_id} -> [int]
    POST /database/markov/get_channel             {guild_id, channel_id}
                                                  -> MarkovChannelEntry | null
    POST /database/markov/add_channel             {guild_id, channel_id}
                                                  -> MarkovChannelEntry
    POST /database/markov/remove_channel          {guild_id, channel_id} -> bool
    POST /database/markov/reset_channel           {guild_id, channel_id} -> bool
    POST /database/markov/save_messages           {guild_id, channel_id,
                                                   messages} -> int | null
    POST /database/markov/generate_words          {guild_id, count, first_word?}
                                                  -> [str]
    POST /database/markov/prune_relations_before  {cutoff} -> bool
    POST /database/playlist/list_playlists        {guild_id} -> [PlaylistEntry]
    POST /database/playlist/count_playlists       {guild_id} -> int
    POST /database/playlist/get_playlist          {playlist_id, guild_id} -> PlaylistEntry | null
    POST /database/playlist/get_playlist_by_name  {guild_id, name}
                                                  -> PlaylistEntry | null
    POST /database/playlist/get_history_playlist  {guild_id} -> PlaylistEntry | null
    POST /database/playlist/ensure_history_playlist {guild_id} -> int
    POST /database/playlist/create_playlist       {guild_id, name} -> PlaylistEntry
    POST /database/playlist/delete_playlist       {playlist_id, guild_id} -> bool
    POST /database/playlist/rename_playlist       {playlist_id, name, guild_id} -> bool
    POST /database/playlist/mark_queued           {playlist_id, guild_id} -> bool
    POST /database/playlist/get_playlist_size     {playlist_id, guild_id} -> int
    POST /database/playlist/list_items            {playlist_id, guild_id} -> [PlaylistItemEntry]
    POST /database/playlist/add_items             {playlist_id, items, max_size, guild_id}
                                                  -> [PlaylistItemAddOutcome]
    POST /database/playlist/delete_item           {item_id, guild_id} -> bool
    POST /database/playlist/delete_item_by_index  {playlist_id, index, guild_id}
                                                  -> PlaylistItemEntry | null
    POST /database/playlist/record_history_item   {playlist_id, item, max_size, guild_id} -> bool
    POST /database/video_cache/touch_link          {guild_id, cache_key, size_bytes?} -> bool
    POST /database/video_cache/evict_links         {evict_all?} -> [str]
    POST /database/video_cache/links_exist         {cache_keys} -> [str]
    POST /database/video_cache/remove_links        {cache_keys} -> int

**Stores are optional and routes are registered per store given.** The groups
cross the seam one at a time, and a constructor that grew one required
positional per slice would rewrite every existing test on each of them --
churn that says nothing about the change being made. A group with no store
registers no routes and answers 404, which `async_retry_broker_command`
propagates immediately rather than laddering, so a misconfigured pod fails
loudly and fast. MR 3 constructs this with all four.

Like media_search_server and unlike every queue-backed route in this repo, this
subclasses AiohttpServerBase directly. There is no queue, no worker and no
consumer loop: a store call is request/response by definition -- the caller
cannot proceed until the row comes back -- so the submit/clear/block/status shape
has nothing to describe.

**Every route answers 200, including failures.** See types/database_wire for the
full reasoning; the short version is that `raise_for_status()` lives inside the
client's retry wrapper, so a non-2xx both triggers a retry ladder and discards
the body explaining why. A store that has already exhausted its own retries
against the local engine has nothing to gain from three more attempts from
across the network. Non-2xx is left to mean "this pod is broken", which aiohttp
raises on its own and which the client's ladder is genuinely the right response
to.

**No heartbeat gauge here, on purpose** -- same reason as media_search_server.
Whoever owns the composite that fronts these routes owns the listener heartbeat.
'''
import contextvars
import functools
import logging
from typing import Callable

from aiohttp import web
from opentelemetry import trace
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError

from discord_core.servers.base import AiohttpServerBase
from discord_core.utils.sharding import shard_of

from discord_core.interfaces.database_protocols import (
    DbGuildAnalyticsStore,
    DbPlaylistStore,
    MarkovStore,
    VideoCacheStore,
)
from discord_core.routes import database as database_routes
from discord_core.types import database_requests
from discord_core.types.database_wire import DatabaseErrorBody, DatabaseResponse
from discord_core.types.database_requests import (
    AddItemsRequest, DeleteItemByIndexRequest, DeleteItemRequest, GenerateWordsRequest,
    GuildChannelRequest, GuildNameRequest, GuildRequest, PlaylistRequest, RecordHistoryItemRequest,
    RecordPlayRequest, RenamePlaylistRequest)

# 'main', not __name__: the OTLP log handler hangs off 'main' (see discord_db/cli/database.py), so a logger named
# after this module never reached Loki, including the 'database tier failed serving ...' exception line below.
logger = logging.getLogger('main')
DEFAULT_PORT = 8085

# Set while a /v3 spelling of a row-id playlist route is being answered, and the guild such a request that names none is
# read as: one no Discord guild has, so the store answers as for a row that is not there. A context variable, because
# an aiohttp request takes no new keys, and reset when the request is done because a connection's requests share a task.
GUILD_OPTIONAL = contextvars.ContextVar('database_v3_guild_optional', default=False)
NO_GUILD = 0


class DatabaseHttpServer(AiohttpServerBase):
    '''aiohttp HTTP server fronting the persistence-tier stores.'''

    # The server-up gauge's name, which core's AiohttpServerBase publishes: ``heartbeat{background_job="db_server"}``.
    SERVER_NAME = 'db_server'

    # One SERVER span per request, opened by the base (core 3.67.0): named by route, so handlers open none.
    TRACE_REQUESTS = True

    def __init__(self, guild_analytics_store: DbGuildAnalyticsStore | None = None,
                 markov_store: MarkovStore | None = None,
                 playlist_store: DbPlaylistStore | None = None,
                 video_cache_store: VideoCacheStore | None = None,
                 host: str = '0.0.0.0',  # nosec B104
                 port: int = DEFAULT_PORT,
                 shard_index: int = 0,
                 shard_count: int = 1):
        '''
        guild_analytics_store : Serves the guild-analytics routes, or None to omit them
        markov_store : Serves the markov routes, or None to omit them
        playlist_store : Serves the playlist routes, or None to omit them
        video_cache_store : Serves the video-cache routes, or None to omit them
        host : Bind address; 0.0.0.0 because bot and broker pods reach this
               across the network
        port : Bind port
        shard_index : Which shard of a sharded db this pod is (see ``database_shard_id``)
        shard_count : How many shards the db has; above 1, a request naming a guild of another shard is refused
        '''
        super().__init__()
        self._shard_index = shard_index
        self._shard_count = shard_count
        self._guild_analytics_store = guild_analytics_store
        self._markov_store = markov_store
        self._playlist_store = playlist_store
        self._video_cache_store = video_cache_store
        self._host = host
        self._port = port

    def build_app(self) -> web.Application:
        '''Build and return the aiohttp Application. Exposed for testing.'''
        app = web.Application(middlewares=[self._get_drain_middleware()])
        handlers = {}
        served = []
        if self._guild_analytics_store is not None:
            handlers.update(database_routes.GUILD_ANALYTICS.bind({
                'get_analytics': self._handle_get_analytics,
                'record_play': self._handle_record_play,
            }))
            served.append(database_routes.GUILD_ANALYTICS.name)
        if self._markov_store is not None:
            markov_handlers = {
                'list_guild_channel_ids': self._handle_list_guild_channel_ids,
                'get_channel': self._handle_get_channel,
                'add_channel': self._handle_add_channel,
                'remove_channel': self._handle_remove_channel,
                'generate_words': self._handle_generate_words,
            }
            handlers.update(database_routes.MARKOV.bind(markov_handlers))
            served.append(database_routes.MARKOV.name)
        if self._playlist_store is not None:
            handlers.update(database_routes.PLAYLIST.bind({
                'list_playlists': self._handle_list_playlists,
                'count_playlists': self._handle_count_playlists,
                'get_playlist': self._handle_get_playlist,
                'get_playlist_by_name': self._handle_get_playlist_by_name,
                'get_history_playlist': self._handle_get_history_playlist,
                'ensure_history_playlist': self._handle_ensure_history_playlist,
                'create_playlist': self._handle_create_playlist,
                'delete_playlist': self._handle_delete_playlist,
                'rename_playlist': self._handle_rename_playlist,
                'mark_queued': self._handle_mark_queued,
                'get_playlist_size': self._handle_get_playlist_size,
                'list_items': self._handle_list_items,
                'add_items': self._handle_add_items,
                'delete_item': self._handle_delete_item,
                'delete_item_by_index': self._handle_delete_item_by_index,
                'record_history_item': self._handle_record_history_item,
            }))
            # The ten routes keyed by a row id are still answered at /v3, where `guild_id` was optional (#1431). An
            # older core, which this pod can still be pinned to, has no such group and nothing to add.
            legacy = getattr(database_routes, 'PLAYLIST_V3', None)
            legacy_routes = legacy.routes if legacy else {}
            handlers.update(database_routes.DatabaseGroup('playlist', legacy_routes).bind({
                name: self._legacy_guild(getattr(self, f'_handle_{name}')) for name in legacy_routes}))
            served.append(database_routes.PLAYLIST.name)
        if self._video_cache_store is not None:
            video_cache_handlers = {
                'touch_link': self._handle_touch_link,
                'evict_links': self._handle_evict_links,
                'links_exist': self._handle_links_exist,
                'remove_links': self._handle_remove_links,
            }
            handlers.update(database_routes.VIDEO_CACHE.bind(video_cache_handlers))
            served.append(database_routes.VIDEO_CACHE.name)
        self.register_seam_routes(app, {route: self._shard_guarded(handler) for route, handler in handlers.items()})
        logger.info('database server serving route groups: %s',
                    ', '.join(sorted(served)) or 'none')
        return app

    @staticmethod
    async def _read_body(request: web.Request) -> tuple:
        '''
        The base's read, except that a /v3 request for a row-id route that names no guild names `NO_GUILD`.

        The store needs a guild now, and a guild no row belongs to makes it answer as for a row that is not there (None,
        False, 0 or nothing) and read and write nothing. `guild_id` is required at /v4 and still optional at /v3.
        '''
        ctx, body = await AiohttpServerBase._read_body(request)
        if GUILD_OPTIONAL.get() and isinstance(body, dict) and body.get('guild_id') is None:
            body = {**body, 'guild_id': NO_GUILD}
        return ctx, body

    @staticmethod
    def _legacy_guild(handler):
        '''`handler`, answering a /v3 request, where a row-id route's `guild_id` may be left out (see `_read_body`).'''
        @functools.wraps(handler)
        async def legacy(request):
            token = GUILD_OPTIONAL.set(True)
            try:
                return await handler(request)
            finally:
                # A connection's requests share a task, so the next one must not inherit this.
                GUILD_OPTIONAL.reset(token)
        return legacy

    def _shard_guarded(self, handler):
        '''
        `handler`, but a request for a guild that belongs to another shard is answered in the envelope instead.

        Only a request whose body names a ``guild_id`` can be judged; the row-id routes that still omit it pass, and
        the fan-out routes name none. The answer is a 200 carrying ``wrong_shard``, for the reason the envelope
        exists: the client discards the body of a non-2xx. It is also marked on the request's span as an error,
        since a guild routed here by the wrong count is a misconfiguration somebody has to see. It wraps the
        handler, not the app, so that the span exists to be marked.
        '''
        @functools.wraps(handler)
        async def guarded(request):
            if self._shard_count > 1:
                try:
                    body = await request.json()
                    guild_id = int(body['guild_id']) if isinstance(body, dict) and body.get('guild_id') is not None \
                        else None
                except (ValueError, TypeError):
                    # Not JSON, or a guild id that is no number: the handler answers 422 as it always has.
                    guild_id = None
                if guild_id is not None and shard_of(guild_id, self._shard_count) != self._shard_index:
                    logger.warning('database shard %s of %s refused guild %s, which belongs to shard %s',
                                   self._shard_index, self._shard_count, guild_id,
                                   shard_of(guild_id, self._shard_count))
                    trace.get_current_span().set_status(trace.StatusCode.ERROR)
                    return web.json_response(DatabaseResponse(error=DatabaseErrorBody.for_wrong_shard(
                        guild_id, self._shard_index, self._shard_count)).model_dump(mode='json'))
            return await handler(request)
        return guarded

    @staticmethod
    def _parse(model, body):
        '''
        Read a request body as its core model, 422 if it does not fit.

        422 rather than the error envelope, and the distinction is worth holding:
        the envelope describes what the *database* said, and a caller that
        omitted `guild_id`, or sent a batch with one malformed item, never reached
        the database. It is also the one class of failure a retry genuinely cannot
        fix, which is why async_retry_broker_command propagates 4xx immediately.
        A batch is checked whole before the store call, so a bad item in twenty
        fails the request rather than half-writing it.

        model : The route's request model, from discord_core.types.database_requests
        body : Parsed JSON request body
        '''
        try:
            return model.model_validate(body)
        except ValidationError as exc:
            raise web.HTTPUnprocessableEntity() from exc

    async def _respond(self, span_name: str, call: Callable) -> web.Response:
        '''
        Run one store call and serialise whatever it produced.

        The single place a store exception becomes a wire error, so that every
        route gets the same envelope without repeating the try/except. Broad on
        purpose: what reaches here has already been through the store's own
        retries, and the caller can do nothing different for an OperationalError
        than for anything else the tier failed with -- both mean "the pod tried
        and could not". Narrowing to SQLAlchemy's hierarchy would also put
        SQLAlchemy in the signature of a module whose whole job is to keep it out
        of the callers.

        span_name : Which store call this is, for the log line
        call : Zero-arg coroutine function running the store method

        The failure is recorded on the request's span as an exception event and marks it ERROR, though the
        response is a 200: the status is the wire contract callers parse, the span is what the error rate reads.
        '''
        try:
            result = await call()
        except web.HTTPException:
            # A handler's own answer (the 409 below), not a store failure: it goes out as it is.
            raise
        except Exception as exc:
            span = trace.get_current_span()
            span.record_exception(exc)
            # The wire answer below is a 200 with the failure in its body, which the callers read, so the request
            # span would end OK and the server error rate would never see a failing store. Say so on the span.
            span.set_status(trace.StatusCode.ERROR)
            logger.exception('database tier failed serving %s', span_name)
            return web.json_response(DatabaseResponse(
                error=DatabaseErrorBody.from_exception(exc)).model_dump(mode='json'))
        return web.json_response(DatabaseResponse(result=result).model_dump(mode='json'))

    async def _handle_get_analytics(self, request: web.Request) -> web.Response:
        '''POST /database/guild_analytics/get_analytics — a guild's play totals.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildRequest, body)

        async def call():
            entry = await self._guild_analytics_store.get_analytics(request_body.guild_id)
            return entry.model_dump(mode='json')

        return await self._respond('guild_analytics.get_analytics', call)

    async def _handle_record_play(self, request: web.Request) -> web.Response:
        '''POST /database/guild_analytics/record_play — add one play to the totals.'''
        _, body = await self._read_body(request)
        request_body = self._parse(RecordPlayRequest, body)

        async def call():
            return await self._guild_analytics_store.record_play(
                request_body.guild_id, request_body.duration_seconds, request_body.cache_hit)

        return await self._respond('guild_analytics.record_play', call)

    async def _handle_list_guild_channel_ids(self, request: web.Request) -> web.Response:
        '''POST /database/markov/list_guild_channel_ids — a guild's channel ids.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildRequest, body)

        async def call():
            return await self._markov_store.list_guild_channel_ids(request_body.guild_id)

        return await self._respond('markov.list_guild_channel_ids', call)

    async def _handle_get_channel(self, request: web.Request) -> web.Response:
        '''POST /database/markov/get_channel — one tracked channel, or null.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildChannelRequest, body)

        async def call():
            entry = await self._markov_store.get_channel(request_body.guild_id, request_body.channel_id)
            return entry.model_dump(mode='json') if entry else None

        return await self._respond('markov.get_channel', call)

    async def _handle_add_channel(self, request: web.Request) -> web.Response:
        '''POST /database/markov/add_channel — start tracking a channel.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildChannelRequest, body)

        async def call():
            entry = await self._markov_store.add_channel(request_body.guild_id, request_body.channel_id)
            return entry.model_dump(mode='json')

        return await self._respond('markov.add_channel', call)

    async def _handle_remove_channel(self, request: web.Request) -> web.Response:
        '''POST /database/markov/remove_channel — stop tracking a channel.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildChannelRequest, body)

        async def call():
            return await self._markov_store.remove_channel(request_body.guild_id, request_body.channel_id)

        return await self._respond('markov.remove_channel', call)

    async def _handle_generate_words(self, request: web.Request) -> web.Response:
        '''POST /database/markov/generate_words — walk the chain for a sentence.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GenerateWordsRequest, body)

        async def call():
            return await self._markov_store.generate_words(
                request_body.guild_id, request_body.count, request_body.first_word)

        return await self._respond('markov.generate_words', call)

    async def _handle_list_playlists(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/list_playlists — a guild's playlists, newest first.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildRequest, body)

        async def call():
            return [entry.model_dump(mode='json')
                    for entry in await self._playlist_store.list_playlists(request_body.guild_id)]

        return await self._respond('playlist.list_playlists', call)

    async def _handle_count_playlists(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/count_playlists — how many a guild has.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildRequest, body)

        async def call():
            return await self._playlist_store.count_playlists(request_body.guild_id)

        return await self._respond('playlist.count_playlists', call)

    async def _handle_get_playlist(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/get_playlist — one playlist by id, or null.'''
        _, body = await self._read_body(request)
        request_body = self._parse(PlaylistRequest, body)

        async def call():
            entry = await self._playlist_store.get_playlist(
                request_body.playlist_id, guild_id=request_body.guild_id)
            return entry.model_dump(mode='json') if entry else None

        return await self._respond('playlist.get_playlist', call)

    async def _handle_get_playlist_by_name(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/get_playlist_by_name — one playlist by name, or null.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildNameRequest, body)

        async def call():
            entry = await self._playlist_store.get_playlist_by_name(request_body.guild_id, request_body.name)
            return entry.model_dump(mode='json') if entry else None

        return await self._respond('playlist.get_playlist_by_name', call)

    async def _handle_get_history_playlist(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/get_history_playlist — a guild's history row, or null.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildRequest, body)

        async def call():
            entry = await self._playlist_store.get_history_playlist(request_body.guild_id)
            return entry.model_dump(mode='json') if entry else None

        return await self._respond('playlist.get_history_playlist', call)

    async def _handle_ensure_history_playlist(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/ensure_history_playlist — id, creating if absent.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildRequest, body)

        async def call():
            return await self._playlist_store.ensure_history_playlist(request_body.guild_id)

        return await self._respond('playlist.ensure_history_playlist', call)

    async def _handle_create_playlist(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/create_playlist — make one and return it.'''
        _, body = await self._read_body(request)
        request_body = self._parse(GuildNameRequest, body)

        async def call():
            try:
                entry = await self._playlist_store.create_playlist(request_body.guild_id, request_body.name)
            except IntegrityError as exc:
                # The (name, server_id) unique constraint: the name is taken. The commands pod checks first, so
                # only two creates racing get here. A 409 is a caller's answer, not a store failure: it is not
                # an error span and not a retry, and the caller says so in words rather than quoting SQL.
                raise web.HTTPConflict(text='a playlist with that name already exists') from exc
            return entry.model_dump(mode='json')

        return await self._respond('playlist.create_playlist', call)

    async def _handle_delete_playlist(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/delete_playlist — drop a playlist and its items.'''
        _, body = await self._read_body(request)
        request_body = self._parse(PlaylistRequest, body)

        async def call():
            return await self._playlist_store.delete_playlist(
                request_body.playlist_id, guild_id=request_body.guild_id)

        return await self._respond('playlist.delete_playlist', call)

    async def _handle_rename_playlist(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/rename_playlist — rename one.'''
        _, body = await self._read_body(request)
        request_body = self._parse(RenamePlaylistRequest, body)

        async def call():
            return await self._playlist_store.rename_playlist(
                request_body.playlist_id, request_body.name, guild_id=request_body.guild_id)

        return await self._respond('playlist.rename_playlist', call)

    async def _handle_mark_queued(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/mark_queued — stamp last_queued.'''
        _, body = await self._read_body(request)
        request_body = self._parse(PlaylistRequest, body)

        async def call():
            return await self._playlist_store.mark_queued(
                request_body.playlist_id, guild_id=request_body.guild_id)

        return await self._respond('playlist.mark_queued', call)

    async def _handle_get_playlist_size(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/get_playlist_size — how many items it holds.'''
        _, body = await self._read_body(request)
        request_body = self._parse(PlaylistRequest, body)

        async def call():
            return await self._playlist_store.get_playlist_size(
                request_body.playlist_id, guild_id=request_body.guild_id)

        return await self._respond('playlist.get_playlist_size', call)

    async def _handle_list_items(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/list_items — a playlist's items, oldest first.'''
        _, body = await self._read_body(request)
        request_body = self._parse(PlaylistRequest, body)

        async def call():
            return [entry.model_dump(mode='json')
                    for entry in await self._playlist_store.list_items(
                        request_body.playlist_id, guild_id=request_body.guild_id)]

        return await self._respond('playlist.list_items', call)

    async def _handle_add_items(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/add_items — add a batch, stopping when full.'''
        _, body = await self._read_body(request)
        request_body = self._parse(AddItemsRequest, body)

        async def call():
            return [outcome.model_dump(mode='json') for outcome in
                    await self._playlist_store.add_items(
                        request_body.playlist_id, request_body.items, request_body.max_size,
                        guild_id=request_body.guild_id)]

        return await self._respond('playlist.add_items', call)

    async def _handle_delete_item(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/delete_item — drop one item by row id.'''
        _, body = await self._read_body(request)
        request_body = self._parse(DeleteItemRequest, body)

        async def call():
            return await self._playlist_store.delete_item(
                request_body.item_id, guild_id=request_body.guild_id)

        return await self._respond('playlist.delete_item', call)

    async def _handle_delete_item_by_index(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/delete_item_by_index — drop the item at a position.'''
        _, body = await self._read_body(request)
        # index 0 is the first item, not a missing argument: the model requires the
        # field, not a truthy value, and this is the route where the difference is a
        # user deleting the wrong track.
        request_body = self._parse(DeleteItemByIndexRequest, body)

        async def call():
            entry = await self._playlist_store.delete_item_by_index(
                request_body.playlist_id, request_body.index, guild_id=request_body.guild_id)
            return entry.model_dump(mode='json') if entry else None

        return await self._respond('playlist.delete_item_by_index', call)

    async def _handle_record_history_item(self, request: web.Request) -> web.Response:
        '''POST /database/playlist/record_history_item — write one played track.'''
        _, body = await self._read_body(request)
        request_body = self._parse(RecordHistoryItemRequest, body)

        async def call():
            return await self._playlist_store.record_history_item(
                request_body.playlist_id, request_body.item, request_body.max_size, guild_id=request_body.guild_id)

        return await self._respond('playlist.record_history_item', call)

    async def _handle_touch_link(self, request: web.Request) -> web.Response:
        '''POST /database/video_cache/touch_link — a guild used a cached object: create its link, or bump it.'''
        _, body = await self._read_body(request)
        request_body = self._parse(database_requests.TouchLinkRequest, body)

        async def call():
            return await self._video_cache_store.touch_link(
                request_body.guild_id, request_body.cache_key, size_bytes=request_body.size_bytes)

        return await self._respond('video_cache.touch_link', call)

    async def _handle_evict_links(self, request: web.Request) -> web.Response:
        '''POST /database/video_cache/evict_links — drop the links over each guild's limits, and say which keys went.'''
        _, body = await self._read_body(request)
        evict_all = self._parse(database_requests.EvictLinksRequest, body).evict_all

        async def call():
            return await self._video_cache_store.evict_links(evict_all=evict_all)

        return await self._respond('video_cache.evict_links', call)

    async def _handle_links_exist(self, request: web.Request) -> web.Response:
        '''POST /database/video_cache/links_exist — which of the given objects this store still holds a link to.'''
        _, body = await self._read_body(request)
        cache_keys = self._parse(database_requests.CacheKeysRequest, body).cache_keys

        async def call():
            return await self._video_cache_store.links_exist(cache_keys)

        return await self._respond('video_cache.links_exist', call)

    async def _handle_remove_links(self, request: web.Request) -> web.Response:
        '''POST /database/video_cache/remove_links — drop every link to the given objects, whichever guild holds it.'''
        _, body = await self._read_body(request)
        cache_keys = self._parse(database_requests.CacheKeysRequest, body).cache_keys

        async def call():
            return await self._video_cache_store.remove_links(cache_keys)

        return await self._respond('video_cache.remove_links', call)
