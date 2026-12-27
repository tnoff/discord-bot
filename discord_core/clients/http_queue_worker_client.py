'''
Shared bot-side HTTP client for the pod-hosted queue workers.

The mirror image of servers/queue_worker_server.py: HttpDownloadClient and
HttpYoutubeMusicSearchClient talk to structurally identical pods, so the producer
surface (submit / block_guild / clear_guild_queue) and the cached read surface
(queue_size / failure_summary / backoff_seconds_remaining, refreshed by a
background status poller) live here once, parameterised by route + span prefix.
Two copies would trip pylint's duplicate-code check (R0801); sharing rather than
disabling follows the call made for workers/redis_guild_queue.py.

Scoped to what the bot pod can do from outside the worker pod.  There is no
`run` and no `local_worker`: the consumer loop belongs to the pod that owns the
queue.  There is also no cached read surface: the client used to poll
GET {prefix}/status once a second to feed queue_size / failure_summary /
backoff_seconds_remaining, and nothing read them once the commands pod stopped
asking the downloader how busy it was (#1396).  The status route stays on the
server for operators and the metrics tier.
'''
import logging
from typing import Callable, ClassVar

from aiohttp import ClientResponseError

from discord_core.clients.http_client_base import HttpClientMixin
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import parse_media_request
from discord_core.utils.otel import AttributeNaming

from discord_core.routes.queue_worker import QueueWorkerRoutes
from discord_core.types.clear_guild_result import ClearGuildResult
from discord_core.types.queue import SUBMIT_REJECTION_BY_STATUS
from discord_core.types.queue_worker_requests import BlockRequestBody, ClearRequestBody, SubmitRequestBody

logger = logging.getLogger(__name__)

class HttpQueueWorkerClient(HttpClientMixin):
    '''
    Forwards the cog-facing queue-client surface to a remote worker pod.

    Producer methods POST to the pod's QueueWorkerHttpServer and await the result
    inline.  The sync read surface is served from a per-client cache the poller
    refreshes from GET {prefix}/status — the bot pod doesn't run the worker loop,
    so it can't read the shared Redis queue/backoff state directly.
    '''

    # The seam's route group for this client's peer, set by the subclass to one of
    # routes/queue_worker.py's groups -- the SAME object the matching server
    # subclass uses, which is the whole point. ROUTE_PREFIX is derived from it;
    # it used to be a bare literal here and an identical one on the server.
    ROUTES: ClassVar[QueueWorkerRoutes]
    #: The seam this client speaks.
    SEAM = 'queue_worker'
    # otel span prefix ('downloader', 'youtube_music_search') — set by the subclass.
    SPAN_PREFIX: ClassVar[str]

    def __init__(self, base_url: str, session=None):
        '''
        base_url : the worker pod's base URL.
        session : optional shared aiohttp session.
        '''
        self._base_url = base_url.rstrip('/')
        self._session = session

    def __init_subclass__(cls, **kwargs):
        """Derive ROUTE_PREFIX from ROUTES on every subclass.

        A real class attribute rather than a property, because ROUTE_PREFIX was a
        ClassVar and callers (including tests) read it off the CLASS. Deriving it
        here keeps that working while leaving exactly one definition of the
        prefix -- the registry group -- instead of the two matching literals that
        used to sit on the server subclass and its client.
        """
        super().__init_subclass__(**kwargs)
        routes = getattr(cls, 'ROUTES', None)
        if routes is not None:
            cls.ROUTE_PREFIX = routes.prefix
            # This peer's group only, never both. A downloader client that declared
            # all eight routes would have its subset check demand /search/ytmusic
            # of the downloader pod, which correctly does not serve it -- turning a
            # healthy peer into a permanent breach.
            cls.ROUTES_CALLED = routes.all

    async def block_guild(self, guild_id: int) -> bool:
        '''POST {prefix}/block — refuse subsequent submits for this guild.'''
        async with self.op_span(f'{self.SPAN_PREFIX}.block'):
            await self._call_route(self.ROUTES.block, BlockRequestBody(guild_id=guild_id).model_dump())
        return True

    async def clear_guild_queue(self, guild_id: int,
                                preserve_predicate: Callable[[MediaRequest], bool] | None = None,
                                ) -> ClearGuildResult:
        '''POST {prefix}/clear — drop the guild's pending requests.

        A predicate can't cross HTTP, so we forward preserve_playlist_adds=True when
        a predicate is supplied (the cog only passes one to preserve the metadata-only
        playlist-add items); the worker pod translates that to a server-side predicate.
        The response carries the dropped requests (so the cog can still push their
        DISCARDED lifecycle states from the bot pod) and the bundle_uuids the pod
        preserved (so the cog skips deleting those bundles — the reconciliation the
        in-memory client does in-process).
        '''
        body = ClearRequestBody(guild_id=guild_id,
                                preserve_playlist_adds=preserve_predicate is not None).model_dump()
        async with self.op_span(f'{self.SPAN_PREFIX}.clear'):
            resp = await self._call_route(self.ROUTES.clear, body)
        resp = resp or {}
        return ClearGuildResult(
            dropped=[parse_media_request(item) for item in resp.get('dropped', [])],
            preserved_bundle_uuids=set(resp.get('preserved_bundle_uuids', [])),
        )


class HttpSubmittingQueueWorkerClient(HttpQueueWorkerClient):
    '''
    A queue-worker client for a pod that also takes submits over HTTP: the downloader's.

    The search pod takes none (its own workers enqueue straight onto its Redis queue, #1254), so its client
    is the base and has no `submit` to call.
    '''

    @staticmethod
    def _build_submit_body(guild_id: int, media_request: MediaRequest,
                           priority: int | None) -> dict:
        '''Canonical submit body: guild + priority + serialised request, built from the model the server reads.'''
        return SubmitRequestBody(guild_id=guild_id, media_request=media_request,
                                 priority=priority).model_dump(mode='json')

    async def submit(self, guild_id: int, media_request: MediaRequest,
                     priority: int | None = None) -> None:
        '''POST {prefix} — the worker pod enqueues the request on its Redis queue.

        Re-raises a queue refusal as the in-process exception the cog already
        handles.  The worker pod cannot send PutsBlocked/QueueFull over HTTP, so
        it encodes them as the statuses in SUBMIT_REJECTION_BY_STATUS; decoding
        here is what keeps `except PutsBlocked` at the call sites working across
        the pod split rather than surfacing a bare ClientResponseError.
        '''
        rejection: Exception | None = None
        async with self.op_span(f'{self.SPAN_PREFIX}.submit') as span:
            try:
                await self._call_route(self.ROUTES.submit,
                                 self._build_submit_body(guild_id, media_request, priority))
            except ClientResponseError as exc:
                rejection_type = SUBMIT_REJECTION_BY_STATUS.get(exc.status)
                if rejection_type is None:
                    raise
                # Raised after the span closes so a refusal leaves this span OK,
                # mirroring the server side.
                rejection = rejection_type(
                    f'{rejection_type.__name__} for guild {guild_id} from the {self.SPAN_PREFIX} worker')
                span.set_attributes({AttributeNaming.SUBMIT_REJECTION.value: rejection_type.__name__})
        if rejection is not None:
            raise rejection
