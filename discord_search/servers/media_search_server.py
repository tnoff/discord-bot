'''
HTTP server for the media-search providers — the search pod's 2nd route family.

Fronts a MediaSearchClient (in practice LocalMediaSearchClient, holding the
real SpotifyClient and YoutubeClient) so bot pods can expand a Spotify or YouTube
URL without carrying those SDKs themselves.

    POST /search/spotify   {playlist_id | album_id | track_id} -> MediaSearchResponse
    POST /search/youtube   {playlist_id}                       -> MediaSearchResponse
    POST /search/input     SearchInputRequest                  -> 202 SearchInputResponse

Not a QueueWorkerHttpServer subclass, and that is the structural difference from
every other pod route in this repo. There is no queue, no worker and no consumer
loop here: source expansion is request/response inside !play -- the cog cannot
enqueue anything until the expansion returns -- so the four-verb
submit/clear/block/status shape has nothing to describe.

The routes sit under /search/ because the search pod reserved that namespace for
exactly this (see youtube_music_search_server's docstring): co-hosting providers
keeps one image, one pin and one netpol tier, and every extra pod is another pin
a revert-then-auto-bump can strand out of step with the bot.

**No heartbeat gauge here, on purpose.** AiohttpServerBase sets _serving in
serve(), so a server whose routes are merged into a composite app -- which is how
this one will actually run, alongside YoutubeMusicSearchHttpServer on one bind --
would report a permanent 0 while serving fine. Whoever owns the composite owns
the listener heartbeat; publishing a second one from here would just add a series
that reads dead.
'''
import logging
from typing import Protocol

from aiohttp import web
from opentelemetry.trace import SpanKind
from pydantic import ValidationError

from discord_core.exceptions import MediaSearchError
from discord_core.servers.base import AiohttpServerBase
from discord_core.utils.otel import otel_span_wrapper

from discord_core.interfaces.media_search_protocols import MediaSearchClient
from discord_core.routes import media_search as media_search_routes
from discord_core.types.media_search import (MediaSearchErrorBody, MediaSearchResponse, SpotifySourceRequest,
                                             YoutubeSourceRequest)
from discord_core.types.search_input import SearchInputRequest, SearchInputResponse

logger = logging.getLogger(__name__)

SPAN_PREFIX = 'media_search'
# Single definition lives in the registry; see routes/media_search.py.
ROUTE_PREFIX = media_search_routes.ROUTE_PREFIX
DEFAULT_PORT = 8084


class SearchInputSink(Protocol):
    '''Where an accepted `!play` input goes: the search pod's input queue.'''

    async def submit_input(self, request: SearchInputRequest) -> bool:
        '''Store the input durably and return True when its request_id was already stored.'''


class MediaSearchHttpServer(AiohttpServerBase):
    '''aiohttp HTTP server fronting a MediaSearchClient's two provider calls.'''

    def __init__(self, media_search_client: MediaSearchClient,
                 host: str = '0.0.0.0',  # nosec B104
                 port: int = DEFAULT_PORT,
                 input_sink: SearchInputSink | None = None):
        '''
        media_search_client : Does the provider work; the server only speaks HTTP
        host : Bind address; 0.0.0.0 because bot pods reach this across the network
        port : Bind port
        input_sink : Takes the `!play` inputs this pod expands; a pod without one answers /search/input with 503
        '''
        super().__init__()
        self.input_sink = input_sink
        self._media_search_client = media_search_client
        self._host = host
        self._port = port

    def build_app(self) -> web.Application:
        '''Build and return the aiohttp Application. Exposed for testing.'''
        app = web.Application(middlewares=[self._get_drain_middleware()])
        self.register_seam_routes(app, {
            media_search_routes.SPOTIFY: self._handle_spotify,
            media_search_routes.YOUTUBE: self._handle_youtube,
            media_search_routes.INPUT: self._handle_input,
        })
        self.add_contract_route(app)
        return app

    @staticmethod
    def _respond(catalog) -> web.Response:
        '''Serialise a successful expansion.'''
        return web.json_response(
            MediaSearchResponse(catalog=catalog).model_dump(mode='json'))

    @staticmethod
    def _respond_error(error: MediaSearchError, span) -> web.Response:
        '''
        Serialise a provider failure as a 200 with a typed error body.

        Kept OK on the span as well as on the wire. A provider saying "no such
        playlist" is an answer, not a fault of this pod, and marking it ERROR
        would put every mistyped Spotify URL on the pod's error-rate panels --
        the same call queue_worker_server makes for a blocked-guild submit.
        '''
        span.set_attributes({'media_search.provider': error.provider,
                             'media_search.reason': error.reason})
        return web.json_response(
            MediaSearchResponse(error=MediaSearchErrorBody.from_exception(error)).model_dump(mode='json'))

    async def _handle_spotify(self, request: web.Request) -> web.Response:
        '''POST /search/spotify — expand a Spotify playlist, album or track.'''
        ctx, body = await self._read_body(request)
        try:
            ids = SpotifySourceRequest.model_validate(body).ids()
        except ValidationError as exc:
            # Exactly one id, not at least one: see SpotifySourceRequest.
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper(f'{SPAN_PREFIX}.spotify', context=ctx, kind=SpanKind.SERVER) as span:
            try:
                catalog = await self._media_search_client.spotify_source(**ids)
            except MediaSearchError as exc:
                return self._respond_error(exc, span)
            return self._respond(catalog)

    async def _handle_youtube(self, request: web.Request) -> web.Response:
        '''POST /search/youtube — expand a YouTube playlist.'''
        ctx, body = await self._read_body(request)
        try:
            playlist_id = YoutubeSourceRequest.model_validate(body).playlist_id
        except ValidationError as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper(f'{SPAN_PREFIX}.youtube', context=ctx, kind=SpanKind.SERVER) as span:
            try:
                catalog = await self._media_search_client.youtube_source(playlist_id)
            except MediaSearchError as exc:
                return self._respond_error(exc, span)
            return self._respond(catalog)

    async def _handle_input(self, request: web.Request) -> web.Response:
        '''POST /search/input — store a `!play` input; the expansion happens off the request.'''
        ctx, body = await self._read_body(request)
        try:
            search_input = SearchInputRequest.model_validate(body)
        except ValidationError as exc:
            raise web.HTTPUnprocessableEntity() from exc
        if self.input_sink is None:
            raise web.HTTPServiceUnavailable(reason='No input queue on this pod')
        with otel_span_wrapper(f'{SPAN_PREFIX}.input', context=ctx, kind=SpanKind.SERVER):
            duplicate = await self.input_sink.submit_input(search_input)
        return web.json_response(
            SearchInputResponse(request_id=search_input.request_id, duplicate=duplicate).model_dump(),
            status=202)
