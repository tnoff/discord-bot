'''
Shared wire handling for the persistence-tier HTTP stores.

Three classes now forward a database Protocol to the db pod, and a fourth is
coming. What they share is not the store's shape -- the four groups have almost
nothing in common -- but the envelope: every route is a POST under a group
prefix, every answer is a DatabaseResponse, and an error field in that response
is a failure the pod already retried and must not be retried again from here.

Extracted rather than repeated, and pylint's duplicate-code check is what forced
the timing: three copies of the same eleven lines is exactly the shape that
drifts. It is also the layer that would have to be edited if the envelope ever
gained a field, and doing that in four places is how the two halves of one
contract stop agreeing.

**Nothing here retries.** `_http` already wraps every call in
async_retry_broker_command, which handles the failure this side is nearest to --
the pod being absent or restarting. A DatabaseUnavailable inside the envelope
means the pod was reachable and its store had already exhausted its own retries
against the engine; re-running it from here turns one query into nine attempts.
See types/database_wire for the full split.

**Sharded db.** Given several URLs, a store sends each call to the db pod whose shard holds the request's guild
(``shard_of(guild_id, len(urls))``, the URL's position being its shard). A route whose body names no guild is
either one the subclass lists in ``FAN_OUT`` (asked of every shard, the answers merged) or an error: there is no
shard to pick, and quietly using the first would be right only until the second exists. With one URL nothing
changes: every call goes to it, guild or not.
'''
import asyncio
import logging
from typing import Callable, Sequence

from discord_core.clients.http_client_base import HttpClientMixin
from discord_core.exceptions import DiscordBotException
from discord_core.types.database_wire import DatabaseResponse
from discord_core.utils.sharding import shard_of

logger = logging.getLogger(__name__)


def merge_unique(answers: list) -> list:
    '''Every shard's list of keys as one, each key once, in the order first seen.'''
    return list(dict.fromkeys(key for answer in answers for key in answer))


class HttpStoreBase(HttpClientMixin):
    '''Base for the HTTP implementations of the persistence Protocols.'''

    # Set by each subclass: the span name prefix and the registry group it speaks.
    SPAN_PREFIX = ''
    #: One of routes/database.py's groups. ROUTE_PREFIX is derived from it by
    #: __init_subclass__ rather than declared -- it used to be a literal here and
    #: the identical string was generated server-side.
    GROUP = None
    ROUTE_PREFIX = ''
    #: Routes that name no guild and are asked of every shard: route name -> how to merge the shards' answers
    #: (given a list of them, in shard order). Set by a subclass; a route not listed here is sent to one shard.
    FAN_OUT: dict[str, Callable[[list], object]] = {}
    #: Every store client speaks this seam.
    SEAM = 'database'

    def __init_subclass__(cls, **kwargs):
        """Derive ROUTE_PREFIX and ROUTES_CALLED from GROUP.

        A real class attribute, because ROUTE_PREFIX was one and callers read it
        off the class. Deriving leaves one definition of the prefix instead of the
        two that used to agree by coincidence.

        ROUTES_CALLED is this group ONLY, never the whole seam: a markov client
        must not demand its peer serve the playlist routes. On this tier that is
        not hypothetical -- the groups are configured per pod, so a db pod
        legitimately serves a subset, and requiring all 33 would fire the subset
        check against a correctly-configured peer.
        """
        super().__init_subclass__(**kwargs)
        if cls.GROUP is not None:
            cls.ROUTE_PREFIX = cls.GROUP.prefix
            cls.ROUTES_CALLED = cls.GROUP.all

    def __init__(self, base_url: str | Sequence[str], session=None):
        '''
        base_url : Root URL of the db pod, e.g. http://discord-db:8085; or the URLs of a sharded db's pods, in
                   shard order (the first is shard 0)
        session : Pre-built aiohttp session; the mixin makes one lazily otherwise
        '''
        urls = [base_url] if isinstance(base_url, str) else list(base_url)
        if not urls:
            raise ValueError('a store needs at least one db pod URL')
        self._base_urls = [url.rstrip('/') for url in urls]
        self._base_url = self._base_urls[0]
        self._session = session

    def _shard_url(self, route: str, body: dict) -> str:
        '''The db pod holding the guild this request names.'''
        if len(self._base_urls) == 1:
            return self._base_url
        guild_id = body.get('guild_id')
        if guild_id is None:
            raise DiscordBotException(
                f'{self.GROUP.prefix}/{route} names no guild, so it cannot be routed across '
                f'{len(self._base_urls)} database shards')
        return self._base_urls[shard_of(guild_id, len(self._base_urls))]

    async def _call_shard(self, route: str, body: dict, base_url: str):
        '''POST one route to one db pod and return its result, or raise its failure.'''
        payload = await self._call_route(self.GROUP.routes[route], body, base_url=base_url)
        response = self._validate(DatabaseResponse, payload)
        if response.error is not None:
            raise response.error.to_exception()
        return response.result

    async def _call(self, route: str, body: dict = None):
        '''
        POST one store route and return its result, or raise its failure.

        route : Route NAME under this client's group. Resolved through the
                registry, so a name this seam does not define raises KeyError here
                rather than 404ing against a route that never existed -- which on
                this seam is indistinguishable from the supported
                "that store is not configured on this pod".
        body : Request body; {} for the routes that take no arguments
        '''
        body = body if body is not None else {}
        merge = self.FAN_OUT.get(route)
        if merge is not None and len(self._base_urls) > 1:
            return merge(list(await asyncio.gather(
                *(self._call_shard(route, body, url) for url in self._base_urls))))
        return await self._call_shard(route, body, self._shard_url(route, body))

    def _span(self, route: str, attributes: dict = None):
        '''
        Open a client span named for the route being called.

        route : Route name, used as the span suffix
        attributes : Span attributes, or None
        '''
        return self.op_span(f'{self.SPAN_PREFIX}.{route}', attributes=attributes)
