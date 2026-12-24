'''Shared aiohttp session helpers used by HTTP client classes.'''
import logging
from collections.abc import Callable
from contextlib import asynccontextmanager

import aiohttp
from opentelemetry import trace
from opentelemetry.propagate import inject
from pydantic import ValidationError

from discord_core.exceptions import SeamResponseInvalid
from discord_core.routes.route import Route, template_version
from discord_core.utils.otel import (AttributeNaming, CLIENT_OPERATION_ATTRIBUTES, METER_PROVIDER, MetricNaming,
                                    async_otel_span_wrapper, mark_idle_poll)
from discord_core.utils.retry import async_retry_broker_command

logger = logging.getLogger(__name__)

#: Module level, and therefore created exactly once per process. A meter keeps
#: only the FIRST instrument registered under a given name and silently discards
#: the rest, which is how eight of twelve seam checks shipped dark in #951 --
#: every client built its own instrument and only the first pod-wide one
#: survived. One counter here, labelled per call, cannot repeat that.
_RESPONSE_INVALID_COUNTER = METER_PROVIDER.create_counter(
    name=MetricNaming.SEAM_RESPONSE_INVALID.value,
    description='Responses from a peer that this build could not parse',
    unit='1',
)


class HttpClientMixin:
    '''Mixin providing lazy aiohttp session management and trace header injection.'''
    _session: aiohttp.ClientSession | None = None
    # Set by every concrete client's __init__, already rstrip('/')ed. Annotated
    # rather than assigned so _route_url can rely on it without the mixin
    # pretending to own it.
    _base_url: str
    #: Set by subclasses that speak a seam with a route registry: the seam's
    #: low-cardinality name and the routes this client actually calls. The seam
    #: names the peer on a body it could not parse, and the routes are what the
    #: topology and agreement tests read.
    SEAM: str | None = None
    ROUTES_CALLED: tuple = ()
    #: True: a call to a route has ONE CLIENT span, named `{METHOD} {route template}` (the retry wrapper's),
    #: carrying http.route, api_version, http.status_code and the operation's own attributes; `op_span`
    #: opens nothing of its own. False: the operation span and the retry span both open, as they did.
    #: Mirrors AiohttpServerBase.TRACE_REQUESTS; a pod turns it on with enable_request_spans().
    TRACE_REQUESTS: bool = False

    def _get_session(self) -> aiohttp.ClientSession:
        '''Return the shared session, creating it lazily on first use.'''
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def close(self) -> None:
        """Close the shared session, if one was opened."""
        if self._session and not self._session.closed:
            await self._session.close()

    def _validate(self, model, payload):
        """Parse a peer's response body, naming the peer if it does not fit.

        **Every `model_validate` on a response body in `clients/` goes through
        here**, enforced by tests/checks/test_response_validation.py. The point
        is not the try/except -- it is that `seam` and `prefix` are read off the
        client rather than passed in, so a caller cannot label a failure with the
        wrong peer, and a new client gets correct attribution by declaring the
        same `SEAM` as its route registry.

        A route that still exists but whose body gained a required field is only
        visible in a real response, and only after it arrives.

        Control flow is unchanged: SeamResponseInvalid propagates exactly where
        the ValidationError did. `async_retry_broker_command` catches neither, so
        neither is mistaken for a retryable transport error, and both land in the
        same broad catch in return_loop_runner. What changes is that the failure
        now says which peer sent it.

        model : The pydantic model to parse into
        payload : The decoded body, or a fragment of it
        """
        try:
            return model.model_validate(payload)
        except ValidationError as error:
            prefix = getattr(self, 'ROUTE_PREFIX', '') or ''
            seam = self.SEAM or ''
            _RESPONSE_INVALID_COUNTER.add(1, {
                AttributeNaming.SEAM.value: seam,
                AttributeNaming.SEAM_PREFIX.value: prefix,
                AttributeNaming.SEAM_RESPONSE_MODEL.value: model.__name__,
            })
            logger.error('seam %s%s: peer sent a body this build cannot parse as %s. '
                         'The route is being served, so the route check cannot see '
                         'this -- suspect a model change that shipped on one side '
                         'only. %s', seam, prefix, model.__name__, error)
            raise SeamResponseInvalid(seam, prefix, model, error) from error

    def _trace_headers(self) -> dict[str, str]:
        '''Return headers dict with W3C traceparent injected from the active span, if any.'''
        headers: dict[str, str] = {}
        inject(headers)
        return headers

    @asynccontextmanager
    async def op_span(self, name: str, attributes: dict | None = None):
        '''The span a client operation (`broker.bump_queued_track`) wraps its call in.

        Without TRACE_REQUESTS that is the operation's own CLIENT span. With it there is no span here:
        the call's single CLIENT span is the retry wrapper's, and `attributes` ride to it through
        CLIENT_OPERATION_ATTRIBUTES, so the guild and the request uuid land on the span that is named
        by route and sent to the peer as the traceparent.'''
        if not self.TRACE_REQUESTS:
            async with async_otel_span_wrapper(name, kind=trace.SpanKind.CLIENT, attributes=attributes) as span:
                yield span
            return
        token = CLIENT_OPERATION_ATTRIBUTES.set(attributes)
        try:
            # Not the ambient span: the caller's own span is not the operation's to stamp.
            yield trace.INVALID_SPAN
        finally:
            CLIENT_OPERATION_ATTRIBUTES.reset(token)

    def _tag_request_span(self, route: Route, status: int | None = None) -> None:
        '''Put the route, method, version, operation attributes and (once known) status on the CLIENT span
        of the call in flight. A no-op without TRACE_REQUESTS, where the retry span keeps its old shape.'''
        if not self.TRACE_REQUESTS:
            return
        attributes = {AttributeNaming.HTTP_ROUTE.value: route.template,
                      AttributeNaming.HTTP_REQUEST_METHOD.value: route.method,
                      AttributeNaming.API_VERSION.value: template_version(route.template),
                      **(CLIENT_OPERATION_ATTRIBUTES.get() or {})}
        if status is not None:
            attributes['http.status_code'] = status
        trace.get_current_span().set_attributes(attributes)

    def _request_span_name(self, route: Route) -> str | None:
        '''`{METHOD} {route template}` when requests are traced by route, else None (the default name).'''
        return f'{route.method} {route.template}' if self.TRACE_REQUESTS else None

    def _route_url(self, route: Route, **params: object) -> str:
        '''Absolute URL for one call on `route`, with path parameters filled in.

        The only place a client turns a route into a URL. Callers name the
        shared `routes/<seam>.py` symbol, never a path literal, so the string
        the client requests and the string the server registered come from one
        definition.
        '''
        return f'{self._base_url}{route.path(**params)}'

    async def _call_route(self, route: Route, body: dict | None = None,
                          patient: bool = True, idle: Callable[[int, object], bool] | None = None,
                          want_status: bool = False, **params: object):
        '''Execute `route` against this client's peer; returns parsed JSON or None.

        Named `_call_route`, not `_call`: `HttpStoreBase._call` already exists on
        the database seam and takes a route NAME string under a prefix. The two
        will converge when that seam gets its own registry; until then the
        distinct name keeps the override honest rather than shadowing it.

        Takes the method from the route rather than a separate argument — the
        verb was the second thing written twice on every seam, and it drifts the
        same way a path does. `**params` fills the route template, so a template
        placeholder may not be named `body`, `patient`, `idle` or `want_status`; none is.
        '''
        return await self._http(route.method, self._route_url(route, **params), body, patient=patient,
                                api_version=template_version(route.template), route=route, idle=idle,
                                want_status=want_status)

    async def _http(self, method: str, url: str, body: dict | None = None,
                    patient: bool = True, api_version: str | None = None, route: Route | None = None,
                    idle: Callable[[int, object], bool] | None = None, want_status: bool = False):
        '''Execute an HTTP request with retry; returns parsed JSON or None, or `(status, JSON or None)` with
        `want_status` for a caller that tells its answers apart by status (a 202 that means "not yet").

        patient=False is for a fixed-interval poller; see async_retry_broker_command. api_version,
        when the caller knows it, goes on the call's span, and with TRACE_REQUESTS so do the route,
        the status and the operation's attributes (`route` names the span and is what `http.route`
        is). `idle(status, payload)` says the call found nothing to do; its span is then marked
        (mark_idle_poll) and the collector keeps it out of Tempo unless the call failed.'''
        session = self._get_session()
        api_version = api_version or (template_version(route.template) if route is not None else None)
        by_route = self.TRACE_REQUESTS and route is not None
        async def _call():
            span = trace.get_current_span()
            if api_version:
                span.set_attribute(AttributeNaming.API_VERSION.value, api_version)
            if by_route:
                self._tag_request_span(route)
            async with session.request(
                method, url,
                headers=self._trace_headers(),
                json=body,
            ) as resp:
                if by_route:
                    self._tag_request_span(route, resp.status)
                resp.raise_for_status()
                payload = await resp.json() if resp.content_type == 'application/json' else None
                if idle is not None and idle(resp.status, payload):
                    mark_idle_poll(span)
                return (resp.status, payload) if want_status else payload
        return await async_retry_broker_command(_call, patient=patient,
                                                span_name=self._request_span_name(route) if by_route else None)


def enable_request_spans() -> None:
    '''Turn on route-named CLIENT spans for every HTTP client in this process (see TRACE_REQUESTS).'''
    HttpClientMixin.TRACE_REQUESTS = True
