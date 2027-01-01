'''HTTP client for cross-process dispatch via DispatchHttpServer (HA mode).'''
import asyncio
import logging
from functools import partial

import aiohttp

from discord_core.clients.http_client_base import HttpClientMixin
from discord_core.routes.route import Route
from discord_core.utils.circuit_breaker import CircuitBreaker, CircuitBreakerOpenError

from discord_core.clients.dispatch_client_base import DispatchClientBase, DispatchRemoteError
from discord_core.routes import dispatch as dispatch_routes
from discord_core.types.dispatch_request import (
    DeleteRequest,
    SendRequest,
)
from discord_core.types.requests import (
    DeleteRequestBody, RemoveMutableRequestBody, SendRequestBody,
    UpdateMutableChannelRequestBody, UpdateMutableRequestBody,
)
from discord_core.types.dispatch_responses import (
    FetchEmojisResponse, FetchHistoryResponse,
)
from discord_core.types.results import (
    ChannelHistoryResultBody, DispatchErrorResultBody, GuildEmojisResultBody,
)
from discord_core.utils.dispatch_queue import dispatch_request_id

logger = logging.getLogger(__name__)

_POLL_INTERVAL_BASE = 0.5   # seconds — first poll delay
_POLL_INTERVAL_MAX = 10.0   # seconds — cap for exponential backoff
_POLL_TIMEOUT = 300.0       # seconds — give up after this long

# How long close() waits for the sends and fetches still in flight before cancelling them.
_BACKGROUND_DRAIN_SECONDS = 10.0

_BREAKER_FAILURE_THRESHOLD = 5
_BREAKER_RECOVERY_TIMEOUT = 30.0  # seconds

# One breaker per process — the dispatcher URL is shared across cogs, so all
# HttpDispatchClient instances see the same up/down state.
_BREAKER = CircuitBreaker(
    name='dispatch',
    failure_threshold=_BREAKER_FAILURE_THRESHOLD,
    recovery_timeout=_BREAKER_RECOVERY_TIMEOUT,
)


class HttpDispatchClient(HttpClientMixin, DispatchClientBase):
    '''
    DispatchClient that forwards calls to a remote DispatchHttpServer over HTTP.

    Fire-and-forget calls (send_message, delete_message, update_mutable, etc.) POST
    to the server and return immediately.

    Awaitable calls (via submit_request with FetchChannelHistoryRequest /
    FetchGuildEmojisRequest) submit a POST, receive a request_id, then poll
    GET /dispatch/results/{request_id} with exponential backoff until the result
    is available, then deliver it to the registered cog result queue.
    '''

    #: The seam this client speaks.
    SEAM = 'dispatch'
    ROUTES_CALLED = dispatch_routes.ALL

    def __init__(self, base_url: str, session: aiohttp.ClientSession | None = None):
        self._base_url = base_url.rstrip('/')
        self._session = session
        self._cog_queues: dict[str, asyncio.Queue] = {}
        self._background: set[asyncio.Task] = set()
        # lane -> the last fire-and-forget call queued on it; see _spawn_ordered
        self._lanes: dict[tuple, asyncio.Task] = {}

    async def start(self) -> None:
        '''No-op — no background poller needed (polling happens per-request).'''

    async def close(self) -> None:
        '''Let the fire-and-forget sends and fetches in flight finish, then close the client.

        A send is accepted from the caller before it has reached the dispatcher, so a pod that closed
        the session under it would lose the message with no error anyone sees. The wait is bounded: past
        it the stragglers are cancelled, logged.'''
        await self._drain_background(_BACKGROUND_DRAIN_SECONDS)
        await super().close()

    # ------------------------------------------------------------------
    # Ordering
    # ------------------------------------------------------------------

    def _spawn_ordered(self, lane: tuple, route: Route, body: dict) -> None:
        '''Fire-and-forget POST, sent only after every earlier call on the same lane has been answered.

        Each call is a task of its own so the caller never waits, but tasks racing each other over separate
        connections reach the dispatcher in any order, and the dispatcher delivers in the order it is asked: a
        command that said three things in a row (a long table is one send per page) saw them posted reversed.
        So calls that must keep their order share a lane and go one after another. A lane is a guild for the
        messages in it, and a bundle key for the mutable bundle calls; calls on different lanes still overlap,
        so a dispatcher that answers one guild slowly holds up nothing else.
        '''
        behind = self._lanes.get(lane)
        task = self._spawn(self._after(behind, partial(self._post, route, body)))
        self._lanes[lane] = task
        task.add_done_callback(partial(self._release_lane, lane))

    def _release_lane(self, lane: tuple, task: asyncio.Task) -> None:
        '''Forget a lane once its last call is done, so an idle guild holds nothing.'''
        if self._lanes.get(lane) is task:
            del self._lanes[lane]

    @staticmethod
    async def _after(behind: asyncio.Task | None, post) -> None:
        '''Run `post` once the call ahead of it has finished, however it finished.

        `wait`, not `await`: a call cancelled at shutdown must not cancel the ones queued behind it, and
        `_post` swallows its own errors, so there is nothing to re-raise either way.'''
        if behind is not None:
            await asyncio.wait({behind})
        await post()

    # ------------------------------------------------------------------
    # DispatchClientBase transport hooks
    # ------------------------------------------------------------------

    def _handle_send(self, request: SendRequest) -> None:
        # NOTE: this body now carries `allow_404: false`, which it did not before.
        # There were two client paths to POST /dispatch/send sending DIFFERENT
        # bodies -- this one omitted allow_404, send_message() included it -- and
        # the server reads `body.get('allow_404', False)`, so this path always got
        # False anyway. Sending it explicitly is the same behaviour and one body
        # shape instead of two. It is the only deliberate byte change in this
        # seam; see projects/seam-body-typing.
        self._spawn_ordered(('guild', request.guild_id), dispatch_routes.SEND, SendRequestBody(
            guild_id=request.guild_id, channel_id=request.channel_id,
            content=request.content, delete_after=request.delete_after,
            span_context=request.span_context,
        ).model_dump())

    def _handle_delete(self, request: DeleteRequest) -> None:
        self._spawn_ordered(('guild', request.guild_id), dispatch_routes.DELETE, DeleteRequestBody(
            guild_id=request.guild_id, channel_id=request.channel_id,
            message_id=request.message_id, span_context=request.span_context,
        ).model_dump())

    # ------------------------------------------------------------------
    # Fire-and-forget methods
    # ------------------------------------------------------------------

    def update_mutable(self, key: str, guild_id: int, content: list,
                       channel_id: int | None, sticky: bool = True, delete_after: int | None = None):
        '''Fire-and-forget: POST /dispatch/update_mutable.'''
        if not content:
            logger.debug('update_mutable: empty content for key=%s, routing to remove_mutable', key)
            return self.remove_mutable(key)
        req_id = dispatch_request_id({'key': key, 'guild_id': guild_id, 't': str(asyncio.get_running_loop().time())})
        logger.debug('update_mutable: key=%s dispatch.request_id=%s', key, req_id)
        self._spawn_ordered(('key', key), dispatch_routes.UPDATE_MUTABLE, UpdateMutableRequestBody(
            key=key, guild_id=guild_id, content=content,
            channel_id=channel_id, sticky=sticky, delete_after=delete_after,
        ).model_dump())
        return req_id

    def remove_mutable(self, key: str):
        '''Fire-and-forget: POST /dispatch/remove_mutable.'''
        logger.debug('remove_mutable: key=%s', key)
        self._spawn_ordered(('key', key), dispatch_routes.REMOVE_MUTABLE,
                            RemoveMutableRequestBody(key=key).model_dump())

    def update_mutable_channel(self, key: str, guild_id: int, new_channel_id: int):
        '''Fire-and-forget: POST /dispatch/update_mutable_channel.'''
        self._spawn_ordered(('key', key), dispatch_routes.UPDATE_MUTABLE_CHANNEL, UpdateMutableChannelRequestBody(
            key=key, guild_id=guild_id, new_channel_id=new_channel_id,
        ).model_dump())

    def send_message(self, guild_id: int, channel_id: int, content: str,
                     delete_after: int | None = None, allow_404: bool = False,
                     span_context: dict | None = None):
        '''Fire-and-forget: POST /dispatch/send.'''
        self._spawn_ordered(('guild', guild_id), dispatch_routes.SEND, SendRequestBody(
            guild_id=guild_id, channel_id=channel_id, content=content,
            delete_after=delete_after, allow_404=allow_404, span_context=span_context,
        ).model_dump())

    def delete_message(self, guild_id: int, channel_id: int, message_id: int,
                       span_context: dict | None = None):
        '''Fire-and-forget: POST /dispatch/delete.'''
        self._spawn_ordered(('guild', guild_id), dispatch_routes.DELETE, DeleteRequestBody(
            guild_id=guild_id, channel_id=channel_id,
            message_id=message_id, span_context=span_context,
        ).model_dump())

    # ------------------------------------------------------------------
    # Transport implementations for DispatchClientBase
    # ------------------------------------------------------------------

    async def _do_fetch_history(self, params: dict) -> dict:
        request_id = await self._submit_fetch(dispatch_routes.FETCH_HISTORY, params,
                                              FetchHistoryResponse)
        payload = await self._poll_result(request_id)
        return self._checked_result(payload, ChannelHistoryResultBody)

    async def _do_fetch_emojis(self, params: dict) -> dict:
        request_id = await self._submit_fetch(dispatch_routes.FETCH_EMOJIS, params,
                                              FetchEmojisResponse)
        payload = await self._poll_result(request_id)
        return self._checked_result(payload, GuildEmojisResultBody)

    def _checked_result(self, payload: dict, model):
        """
        Validate a polled result body, then hand back the dict callers expect.

        The polled body was the one response on this seam that reached a caller
        UNVALIDATED: `_submit_fetch` checks its 202, but the 200 from
        GET /dispatch/results/{id} went straight through to
        `DispatchClientBase.decode_*`. So a db pod shipping a changed result
        shape produced a KeyError deep in a cog rather than
        `SeamResponseInvalid` with the peer's name on it -- the attribution
        #953 built for every other seam, missing on this one.

        Returns the raw dict rather than the model so `decode_history_result`
        and the cog-facing DTOs are untouched: this adds a check, not a type.
        """
        if 'error' in payload:
            # Validated too. A malformed ERROR body is the case most likely to
            # be wrong and least likely to be noticed, since it is already the
            # unhappy path.
            self._validate(DispatchErrorResultBody, payload)
            raise DispatchRemoteError.from_payload(payload)
        self._validate(model, payload)
        return payload

    # ------------------------------------------------------------------
    # HTTP helpers
    # ------------------------------------------------------------------

    async def _post(self, route: Route, body: dict) -> None:
        '''POST *body* on *route* with retry+breaker; logs and swallows errors so callers are fire-and-forget.

        The call's outcome is its CLIENT span's status, which the collector counts by route; there is no
        counter of its own.
        '''
        try:
            await _BREAKER.call(lambda: self._call_route(route, body))
        except CircuitBreakerOpenError:
            logger.error('HttpDispatchClient :: dispatch breaker open, dropping POST %s', route.template)
        except Exception as exc:
            logger.error('HttpDispatchClient :: POST %s failed: %s', route.template, exc)

    async def _submit_fetch(self, route: Route, params: dict, response_model) -> str:
        '''
        POST *params* on *route* and return the request_id from the 202 response.

        `response_model` is passed in rather than looked up because the seam has
        one response model per route: FETCH_HISTORY and FETCH_EMOJIS happen to
        answer the same shape today, and the day one of them gains a field, the
        caller that asked for it is the one that should have to change.
        '''
        data = await _BREAKER.call(lambda: self._call_route(route, params))
        # Through `self._validate`, not `model_validate` directly: the helper
        # reads `seam`/`prefix` off the client and logs and raises SeamResponseInvalid,
        # which is the attribution #953 built. tests/checks/test_response_
        # validation.py enforces that every client response goes through it.
        return self._validate(response_model, data).request_id

    async def _poll_result(self, request_id: str) -> dict:
        '''Poll GET /dispatch/results/{request_id} with exponential backoff until available.'''
        interval = _POLL_INTERVAL_BASE
        deadline = asyncio.get_running_loop().time() + _POLL_TIMEOUT
        while True:
            # A 202 is "not yet": an idle poll, kept out of Tempo by the collector like the other pollers.
            status, data = await _BREAKER.call(lambda: self._call_route(
                dispatch_routes.GET_RESULT, want_status=True, idle=lambda code, _: code == 202,
                request_id=request_id))
            if status == 200:
                return data
            # 202 means still pending -- back off and retry. Deliberately keyed on
            # the STATUS CODE, not on validating the body as ResultPendingResponse:
            # today an unrecognised 202 body backs off harmlessly, and validating
            # would turn it into a raise. The model documents that body; it does
            # not gate the loop.
            if asyncio.get_running_loop().time() >= deadline:
                raise DispatchRemoteError(f'poll timeout for request_id={request_id}')
            await asyncio.sleep(interval)
            interval = min(interval * 2, _POLL_INTERVAL_MAX)
