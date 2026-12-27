'''
Bot-side client that hands a `!play` input to the search pod.

The mirror of servers/media_search_server.py. One call: the pod stores the input and answers 202, and the
expansion happens off the request, so there is no queue, no poller and no cached read surface here -- which is why
this shares nothing with HttpQueueWorkerClient beyond the session mixin. (It also forwarded Spotify and YouTube
source expansion until nothing called it: the pod expands those playlists itself.)

**Its own module, separate from the search pod's provider client, and that is load-bearing.** That client
imports spotipy and googleapiclient at module scope to catch their exceptions; importing this one must not drag
either SDK into the commands pod.
'''
import logging

from discord_core.clients.http_client_base import HttpClientMixin

from discord_core.routes import media_search as media_search_routes
from discord_core.types.search_input import SearchInputRequest, SearchInputResponse

logger = logging.getLogger(__name__)

SPAN_PREFIX = 'media_search'
# Re-exported from the registry rather than restated: this module used to own the
# literal, and the server owned an identical one. There is now a single
# definition and this name is kept only so existing imports resolve.
ROUTE_PREFIX = media_search_routes.ROUTE_PREFIX


class HttpMediaSearchClient(HttpClientMixin):
    '''Hands a `!play` input to the search pod.'''

    def __init__(self, base_url: str, session=None):
        '''
        base_url : Root URL of the search pod, e.g. http://discord-search:8084
        session : Pre-built aiohttp session; the mixin makes one lazily otherwise
        '''
        self._base_url = base_url.rstrip('/')
        self._session = session

    #: The seam this client speaks.
    SEAM = 'media_search'
    ROUTES_CALLED = media_search_routes.ALL

    async def submit_input(self, request: SearchInputRequest) -> bool:
        '''
        Hand the search pod a `!play` input to expand and queue, returning whether it had already been accepted.

        The pod answers once the input is stored, and nothing after that depends on this process. A
        retry sends the same request id, so it can never queue the input twice.
        '''
        async with self.op_span(f'{SPAN_PREFIX}.submit_input'):
            payload = await self._call_route(media_search_routes.INPUT, request.model_dump(mode='json'))
        return self._validate(SearchInputResponse, payload).duplicate
