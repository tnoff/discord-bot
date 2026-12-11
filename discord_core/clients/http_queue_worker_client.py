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
queue.  start() / stop() drive the status poller, mirroring the in-memory
clients' run() lifecycle.

The poller deliberately does NOT register a LoopHealth.  Every other background
loop does, but this one runs in the *bot* pod and only refreshes display values;
a wedged poller that failed the bot's livenessProbe would restart the bot pod
over a worker-pod outage a bot restart cannot fix — the failure mode
utils/loop_health.py exists to prevent.  What a stall could actually come from is
an unbounded request, so each poll carries its own timeout instead
(STATUS_REQUEST_TIMEOUT_SECONDS).
'''
# TEMPORARY (#1356): the commands pod still holds its own copy until it pins the release that carries this
# module. The follow-up PR deletes that copy and this disable together.
# pylint: disable=duplicate-code
import asyncio
import logging
from typing import Callable, ClassVar

from aiohttp import ClientResponseError
from opentelemetry.trace import SpanKind

from discord_core.clients.http_client_base import HttpClientMixin
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import parse_media_request
from discord_core.utils.otel import async_otel_span_wrapper, AttributeNaming

from discord_core.routes.queue_worker import QueueWorkerRoutes
from discord_core.types.clear_guild_result import ClearGuildResult
from discord_core.types.queue import SUBMIT_REJECTION_BY_STATUS
from discord_core.types.queue_worker_requests import BlockRequestBody, ClearRequestBody, SubmitRequestBody

logger = logging.getLogger(__name__)

_DEFAULT_FAILURE_SUMMARY = '0 failures in queue'


def _exception_detail(exc: BaseException) -> str:
    '''Describe *exc* for a log line, including the ones that describe themselves
    as nothing at all.

    str(asyncio.TimeoutError()) is the empty string.  That matters here because a
    timeout is not an incidental failure mode for this poller -- it is the one the
    STATUS_REQUEST_TIMEOUT_SECONDS cap exists to produce, and so the first thing
    raised when a worker pod stops answering rather than refusing.  Interpolated
    with a bare %s it rendered the opening line of an outage as
    "downloader status poller error: " and nothing more (2026-09-03 20:07 UTC).

    Falling back to the type name keeps the informative case byte-identical --
    aiohttp's connector errors carry a good message and it is used as-is -- while
    giving the message-less ones the only detail they have.
    '''
    return str(exc) or type(exc).__name__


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
    #: For HttpClientMixin.start_seam_check.
    SEAM = 'queue_worker'
    # otel span prefix ('downloader', 'youtube_music_search') — set by the subclass.
    SPAN_PREFIX: ClassVar[str]

    POLL_INTERVAL_SECONDS: ClassVar[float] = 1.0
    # Cap on a single status request, retries included.  Without it an aiohttp
    # request inherits the 5-minute default, so a blackholed worker pod could
    # park one poll iteration for far longer than the poll interval.
    STATUS_REQUEST_TIMEOUT_SECONDS: ClassVar[float] = 10.0

    def __init__(self, base_url: str, session=None, trace_status_poll: bool = False,
                 seam_contract=None):
        '''
        base_url : the worker pod's base URL.
        session : optional shared aiohttp session.
        trace_status_poll : True restores the status poller's span. Default False,
            which is the behaviour that shipped -- see _poll_status_loop_once for
            why it was turned off, and monitoring.tracing.trace_queue_worker_status_poll
            for the toggle that turns it back on without an image build.
        seam_contract : a SeamContractConfig enabling the peer route check
        '''
        self._base_url = base_url.rstrip('/')
        self._session = session
        self._trace_status_poll = trace_status_poll
        self._seam_contract_config = seam_contract
        self._cached_failure_summary: str = _DEFAULT_FAILURE_SUMMARY
        self._cached_backoff_seconds: int | None = None
        self._cached_queue_sizes: dict[int, int] = {}
        self._poller_task: asyncio.Task | None = None
        self._poller_stop: asyncio.Event = asyncio.Event()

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
        async with async_otel_span_wrapper(f'{self.SPAN_PREFIX}.submit', kind=SpanKind.CLIENT) as span:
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

    async def block_guild(self, guild_id: int) -> bool:
        '''POST {prefix}/block — refuse subsequent submits for this guild.'''
        async with async_otel_span_wrapper(f'{self.SPAN_PREFIX}.block', kind=SpanKind.CLIENT):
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
        async with async_otel_span_wrapper(f'{self.SPAN_PREFIX}.clear', kind=SpanKind.CLIENT):
            resp = await self._call_route(self.ROUTES.clear, body)
        resp = resp or {}
        return ClearGuildResult(
            dropped=[parse_media_request(item) for item in resp.get('dropped', [])],
            preserved_bundle_uuids=set(resp.get('preserved_bundle_uuids', [])),
        )

    async def queue_size(self, guild_id: int) -> int:
        '''Cached pending count for a guild, refreshed by the background poller.'''
        return self._cached_queue_sizes.get(guild_id, 0)

    @property
    def failure_summary(self) -> str:
        '''Cached failure-queue summary refreshed by the background poller.'''
        return self._cached_failure_summary

    @property
    def backoff_seconds_remaining(self) -> int | None:
        '''Cached backoff seconds refreshed by the background poller.'''
        return self._cached_backoff_seconds

    async def start(self, bot=None, shutdown_event: asyncio.Event | None = None) -> None:
        '''Start the background status poller.  Idempotent.  bot / shutdown_event are
        accepted for symmetry with the in-memory client's run() driver but unused —
        the worker loop runs in the worker pod.'''
        del bot, shutdown_event
        if self._poller_task is not None and not self._poller_task.done():
            return
        self._poller_stop.clear()
        self._poller_task = asyncio.create_task(self._poll_status_loop())

    async def stop(self) -> None:
        '''Stop the poller and close the http session.'''
        self._poller_stop.set()
        if self._poller_task and not self._poller_task.done():
            self._poller_task.cancel()
            try:
                await self._poller_task
            except asyncio.CancelledError:
                pass
        await self.close()

    async def _poll_status_loop_once(self) -> None:
        '''One status-refresh iteration.  Errors are swallowed so a transient
        worker-pod hiccup doesn't kill the poller.  Factored out so tests can drive
        the cache-update logic without the loop timing.

        Untraced (traced=False): this runs every POLL_INTERVAL_SECONDS whether or
        not anything changed, so its spans are emitted at the poll rate rather than
        per unit of work.  Two clients at 1Hz made this span ~99% of the bot's span
        volume, and while the worker pod was being rescheduled every tick also
        landed an ERROR span for a failure this method already handles by keeping
        the cached values.  The warning below is the signal; the span was noise.

        Untraced by DEFAULT rather than unconditionally: the span is noise while
        the poller is healthy and is the only per-iteration record of it while it
        is not, so trace_status_poll re-enables it for the duration of an
        incident.  Note this is a manual span, so it is governed by traced= --
        suppress_instrumentation() would not touch it.'''
        try:
            status = await asyncio.wait_for(
                self._http(self.ROUTES.status.method, self._route_url(self.ROUTES.status),
                           traced=self._trace_status_poll),
                timeout=self.STATUS_REQUEST_TIMEOUT_SECONDS)
        except Exception as exc:
            logger.warning('%s status poller error: %s', self.SPAN_PREFIX,
                           _exception_detail(exc))
            return
        if not status:
            return
        self._cached_failure_summary = status.get('failure_summary', _DEFAULT_FAILURE_SUMMARY)
        self._cached_backoff_seconds = status.get('backoff_seconds_remaining')
        self._cached_queue_sizes = {
            int(k): int(v) for k, v in status.get('queue_sizes', {}).items()
        }

    async def _poll_status_loop(self) -> None:
        '''Periodically refresh cached read values until stop() fires.'''
        while not self._poller_stop.is_set():
            await self._poll_status_loop_once()
            try:
                await asyncio.wait_for(self._poller_stop.wait(),
                                       timeout=self.POLL_INTERVAL_SECONDS)
            except asyncio.TimeoutError:
                continue
