'''
HTTP server for the `!play` input -- the search pod's 2nd route family.

    POST /search/input     SearchInputRequest                  -> 202 SearchInputResponse

Not a QueueWorkerHttpServer subclass, and that is the structural difference from every other pod route in this
repo: it stores one input and answers, and the expansion happens off the request in the pod's own workers. (It also
served `/search/spotify` and `/search/youtube`, request/response expansion for the bot pods, until nothing called
them: the pod expands those playlists itself, in process.)

The route sits under /search/ because the search pod reserved that namespace (see youtube_music_search_server's
docstring): co-hosting keeps one image, one pin and one netpol tier, and every extra pod is another pin a
revert-then-auto-bump can strand out of step with the bot.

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
from pydantic import ValidationError

from discord_core.servers.base import AiohttpServerBase

from discord_core.routes import media_search as media_search_routes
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
    '''aiohttp HTTP server for the `!play` input route.'''

    # One SERVER span per request, opened by the base (core 3.67.0): named by route, so handlers open none.
    TRACE_REQUESTS = True

    def __init__(self, host: str = '0.0.0.0',  # nosec B104
                 port: int = DEFAULT_PORT,
                 input_sink: SearchInputSink | None = None):
        '''
        host : Bind address; 0.0.0.0 because bot pods reach this across the network
        port : Bind port
        input_sink : Takes the `!play` inputs this pod expands; a pod without one answers /search/input with 503
        '''
        super().__init__()
        self.input_sink = input_sink
        self._host = host
        self._port = port

    def build_app(self) -> web.Application:
        '''Build and return the aiohttp Application. Exposed for testing.'''
        app = web.Application(middlewares=[self._get_drain_middleware()])
        self.register_seam_routes(app, {
            media_search_routes.INPUT: self._handle_input,
        })
        return app

    async def _handle_input(self, request: web.Request) -> web.Response:
        '''POST /search/input — store a `!play` input; the expansion happens off the request.'''
        _, body = await self._read_body(request)
        try:
            search_input = SearchInputRequest.model_validate(body)
        except ValidationError as exc:
            raise web.HTTPUnprocessableEntity() from exc
        if self.input_sink is None:
            raise web.HTTPServiceUnavailable(reason='No input queue on this pod')
        duplicate = await self.input_sink.submit_input(search_input)
        return web.json_response(
            SearchInputResponse(request_id=search_input.request_id, duplicate=duplicate).model_dump(),
            status=202)
