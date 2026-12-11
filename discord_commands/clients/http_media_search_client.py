'''
Bot-side MediaSearchClient that forwards source expansion to the search pod.

The mirror of servers/media_search_server.py. Two calls, both request/response:
the cog cannot enqueue anything from !play until the expansion returns, so there
is no queue, no poller and no cached read surface here -- which is why this shares
nothing with HttpQueueWorkerClient beyond the session mixin.

**Its own module, separate from clients/media_search_client.py, and that is
load-bearing.** The in-memory client imports spotipy and googleapiclient at module
scope to catch their exceptions. If this class lived beside it, importing the HTTP
client would drag both SDKs into whichever process did the importing -- which is
the bot, the exact process the media_search extraction exists to get them out of.
Same split, and the same reason, as HttpBrokerClient moving out of
clients/broker_client.py (see reference: slim pod import-chain leaks).

The cog constructs this and nothing else -- there is no in-process branch left
on the bot side, which is what took spotipy and google-api-python-client out
of [bot].
'''
import logging

from opentelemetry.trace import SpanKind

from discord_core.clients.http_client_base import HttpClientMixin
from discord_core.routes.route import Route
from discord_core.utils.otel import async_otel_span_wrapper

from discord_core.routes import media_search as media_search_routes
from discord_core.types.catalog import CatalogResponse
from discord_core.types.media_search import MediaSearchResponse, SpotifySourceRequest, YoutubeSourceRequest
from discord_core.types.search_input import SearchInputRequest, SearchInputResponse

logger = logging.getLogger(__name__)

SPAN_PREFIX = 'media_search'
# Re-exported from the registry rather than restated: this module used to own the
# literal, and the server owned an identical one. There is now a single
# definition and this name is kept only so existing imports resolve.
ROUTE_PREFIX = media_search_routes.ROUTE_PREFIX


class HttpMediaSearchClient(HttpClientMixin):
    '''Forwards spotify_source / youtube_source to a remote search pod.'''

    def __init__(self, base_url: str, session=None, seam_contract=None):
        '''
        base_url : Root URL of the search pod, e.g. http://discord-search:8084
        session : Pre-built aiohttp session; the mixin makes one lazily otherwise
        seam_contract : a SeamContractConfig enabling the peer route check
        '''
        self._base_url = base_url.rstrip('/')
        self._session = session
        self._seam_contract_config = seam_contract

    #: The seam this client speaks, for HttpClientMixin.start_seam_check.
    SEAM = 'media_search'
    ROUTES_CALLED = media_search_routes.ALL

    async def _expand(self, route: Route, body: dict) -> CatalogResponse:
        '''
        POST one provider route and return its catalog, or raise its failure.

        A provider failure arrives as HTTP 200 with a typed error body rather than
        a status code, so it is re-raised here as the same MediaSearchError the
        in-process client would have raised -- which is what keeps the cog's
        `except MediaSearchError` working identically on both sides of the split.
        '''
        payload = await self._call_route(route, body)
        response = self._validate(MediaSearchResponse, payload)
        if response.error is not None:
            raise response.error.to_exception()
        return response.catalog

    async def spotify_source(self, playlist_id: str = None, album_id: str = None,
                             track_id: str = None) -> CatalogResponse:
        '''
        Expand exactly one of a Spotify playlist, album or track.

        playlist_id : Playlist id
        album_id : Album id
        track_id : Track id
        '''
        if not (playlist_id or album_id or track_id):
            # Raised here rather than at the pod so the caller gets the same
            # ValueError it gets in-process, without paying a round trip to learn
            # it passed nothing.
            raise ValueError('Playlist, album, or track id must be passed')
        # Built from the shared model, so two ids fail here as the pod would refuse them (a ValueError)
        # rather than after a round trip and its retries.
        request = SpotifySourceRequest(playlist_id=playlist_id or None, album_id=album_id or None,
                                       track_id=track_id or None)
        async with async_otel_span_wrapper(f'{SPAN_PREFIX}.spotify', kind=SpanKind.CLIENT):
            return await self._expand(media_search_routes.SPOTIFY, request.ids())

    async def youtube_source(self, playlist_id: str) -> CatalogResponse:
        '''
        Expand a YouTube playlist.

        playlist_id : ID of youtube playlist
        '''
        async with async_otel_span_wrapper(f'{SPAN_PREFIX}.youtube', kind=SpanKind.CLIENT):
            return await self._expand(media_search_routes.YOUTUBE,
                                      YoutubeSourceRequest(playlist_id=playlist_id).model_dump())

    async def submit_input(self, request: SearchInputRequest) -> bool:
        '''
        Hand the search pod a `!play` input to expand and queue, returning whether it had already been accepted.

        The pod answers once the input is stored, and nothing after that depends on this process. A
        retry sends the same request id, so it can never queue the input twice.
        '''
        async with async_otel_span_wrapper(f'{SPAN_PREFIX}.submit_input', kind=SpanKind.CLIENT):
            payload = await self._call_route(media_search_routes.INPUT, request.model_dump(mode='json'))
        return self._validate(SearchInputResponse, payload).duplicate
