'''Shared base classes for HTTP servers.'''
import asyncio
import functools
import logging
from contextlib import contextmanager
from typing import ClassVar

from aiohttp import web
from opentelemetry import trace
from opentelemetry.propagate import extract

from discord_core.routes import contract, versions
from discord_core.routes.route import template_version
from discord_core.utils.otel import (METER_PROVIDER, TRACER, AttributeNaming, MetricNaming, SERVED_API_VERSION,
                                    create_observable_gauge, otel_span_wrapper, server_up_observations,
                                    mark_cancelled, set_ok_unless_already_set)

logger = logging.getLogger(__name__)

#: What a request that matched no route is called, in a span name and as its `http.route`: one value, because
#: the path is whatever the caller sent and a span name per path is a series per path.
UNMATCHED_ROUTE = 'unmatched'
#: The methods a span name may carry. Any other (a scanner's) is `OTHER`, for the same reason.
_SPAN_METHODS = frozenset({'GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'})


class AiohttpServerBase:
    '''Base class for aiohttp HTTP servers with a standard serve() lifecycle.'''
    _host: str
    _port: int
    # What this server is called on its server-up gauge (the ``heartbeat`` series' ``background_job``). Every
    # server a pod runs sets one, so "is its HTTP server accepting requests" is visible for every pod the same
    # way. A subclass that leaves it unset publishes nothing (a child of a composite, whose parent publishes).
    SERVER_NAME: ClassVar[str | None] = None
    # True: every request opens ONE SERVER span here, named `{METHOD} {route template}` and carrying
    # http.route, http.request.method and api_version, so the span count is the request count and a handler
    # opens no SERVER span of its own. False: the handlers open theirs, as they did before this existed.
    # A pod flips it together with removing its handlers' spans; the two cannot both be on.
    TRACE_REQUESTS: ClassVar[bool] = False

    def __init__(self):
        self._draining: bool = False
        self._active_requests: int = 0
        self._shutdown_event: asyncio.Event = asyncio.Event()
        # True only while the TCP site is up and accepting requests. It is what
        # server_up reports; it flips False as soon
        # as draining starts and once serve() tears the site down.
        self._serving: bool = False
        if self.server_name is not None:
            # The name is in the description on purpose: the SDK treats an instrument with the same name, unit and
            # description as the one it already has and drops the new callback, so two servers in one process
            # with identical descriptions would publish only the first.
            create_observable_gauge(METER_PROVIDER, MetricNaming.SERVER_UP.value, self.server_up_observations,
                                    f'Whether the {self.server_name} HTTP server is accepting requests: 1 while it '
                                    'is, 0 once it is draining or stopped')

    @property
    def server_name(self) -> str | None:
        '''The name this server publishes its server-up gauge under, or None for no gauge.'''
        return self.SERVER_NAME

    def server_up_observations(self, _options=None):
        '''``server_up`` callback: 1 while the HTTP server is accepting requests, else 0.'''
        return server_up_observations(self.server_name, self.is_serving)

    @staticmethod
    async def _read_body(request: web.Request) -> tuple:
        '''Extract the inbound trace context and parse the JSON request body,
        raising 422 on malformed JSON.  Returns (trace_context, body_dict); each
        handler reads and validates its own fields from the dict (re-raising 422
        on bad values).  Centralising the extract+parse here keeps the per-handler
        boilerplate from duplicating across the broker and dispatch servers — the
        duplicate-code (R0801) check compares those modules pairwise.'''
        ctx = extract(request.headers)
        try:
            body = await request.json()
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        return ctx, body

    def register_seam_routes(self, app: web.Application, handlers: dict) -> None:
        """Register one seam registry's routes onto `app` from a route->handler map.

        Shared rather than repeated per server: the same six lines in two
        build_app()s already tripped R0801, and there are five seams to convert.

        GET goes through add_get, which registers HEAD alongside it. add_route does
        not, and these GET routes answered HEAD before the registries landed -- so
        using add_route uniformly would silently narrow what every server answers.
        """
        explicit = {(route.method, route.template) for route in handlers}
        for route, handler in handlers.items():
            for template in self._served_templates(route.template):
                # An older major's spelling is an alias only where that major has no route of its
                # own: a route that changed shape is declared at the older major and registered
                # as itself, not shadowed by an alias of the current one.
                if template != route.template and (route.method, template) in explicit:
                    continue
                counted = self._counted(handler, route, template)
                if route.method == 'GET':
                    app.router.add_get(template, counted)
                else:
                    app.router.add_route(route.method, template, counted)

    def _counted(self, handler, route, served_template: str):
        '''`handler` wrapped to mark its API version, as the path it was reached by says: `v1` for the
        prefixed spelling, `unversioned` for the legacy one.

        With TRACE_REQUESTS the request also gets its SERVER span here (see `_request_span`).'''
        version = template_version(served_template)
        route_template = route.template

        @functools.wraps(handler)
        async def counted(request):
            token = SERVED_API_VERSION.set(version)
            try:
                if not self.TRACE_REQUESTS:
                    return await handler(request)
                return await self._request_span(handler, request, route.method, route_template, version)
            finally:
                SERVED_API_VERSION.reset(token)
        return counted

    @contextmanager
    def handler_span(self, name: str, ctx, attributes: dict | None = None):
        '''The span a handler shared by several servers does its work under.

        Without TRACE_REQUESTS that is the handler's own SERVER span, `name`, parented on `ctx` (the
        inbound context). With it, the request already has its one SERVER span (`_request_span`), so no
        second one is opened: `attributes` go on that span and it is what is yielded. For a handler that
        lives in core and is served by pods that have not all flipped the flag.
        '''
        if self.TRACE_REQUESTS:
            span = trace.get_current_span()
            if attributes:
                span.set_attributes(attributes)
            yield span
        else:
            with otel_span_wrapper(name, context=ctx, kind=trace.SpanKind.SERVER, attributes=attributes) as span:
                yield span

    @staticmethod
    async def _request_span(handler, request, method: str, route_template: str, version: str):
        '''Run `handler` inside the one SERVER span of this request.

        Named by method and route TEMPLATE, so the name set is the route list and no more, and a request
        to either spelling of a route lands on one name. A response below 500 is OK, including a 4xx
        raised as web.HTTPException: the pod answered, which is not it failing (the collector's status
        transform treats http.status_code the same way). Anything else escaping the handler is an ERROR.

        The parent is whatever traceparent the request carried, an unsampled one included, so a caller
        that asked not to be recorded gets a non-recording span here and in every child.
        '''
        attributes = {
            AttributeNaming.HTTP_ROUTE.value: route_template,
            AttributeNaming.HTTP_REQUEST_METHOD.value: method,
            AttributeNaming.API_VERSION.value: version,
        }
        with TRACER.start_as_current_span(f'{method} {route_template}', context=extract(request.headers),
                                          kind=trace.SpanKind.SERVER, attributes=attributes,
                                          record_exception=False, set_status_on_exception=False) as span:
            try:
                response = await handler(request)
            except web.HTTPException as exc:
                span.set_attribute('http.status_code', exc.status)
                if exc.status >= 500:
                    span.set_status(trace.StatusCode.ERROR)
                else:
                    set_ok_unless_already_set(span)
                raise
            except asyncio.CancelledError:
                mark_cancelled(span)
                raise
            except Exception as exc:
                span.set_attribute('http.status_code', 500)
                span.record_exception(exc)
                span.set_status(trace.StatusCode.ERROR)
                raise
            span.set_attribute('http.status_code', response.status)
            if response.status >= 500:
                span.set_status(trace.StatusCode.ERROR)
            else:
                set_ok_unless_already_set(span)
            return response

    @property
    def api_pod(self) -> str:
        '''The package this server belongs to (`discord_broker`), read off its module.

        Not a class attribute each server sets, so a pod's server needs no edit, and so the
        queue-worker base, which two pods subclass, reports whichever pod the subclass is in.
        A server defined outside a pod package (a test double) gets a name no pod has, which
        is the right answer: it has no API version.
        '''
        return type(self).__module__.split('.', maxsplit=1)[0]

    def _served_templates(self, template: str) -> list[str]:
        '''The paths one route is registered at: its own, plus its spelling under each older major the
        pod still serves, plus the unversioned one while the pod is still migrating
        (routes/versions.py).'''
        served = [template, *versions.older_templates(self.api_pod, template)]
        if versions.serves_legacy(self.api_pod):
            legacy = versions.legacy_template(self.api_pod, template)
            if legacy is not None:
                served.append(legacy)
        return served

    def add_contract_route(self, app: web.Application) -> None:
        """Register the route-contract endpoint on `app`.

        Called at the end of every concrete `build_app()`. The handler reads
        `request.app`, not `self`, so a server whose routes get merged into
        someone else's Application still advertises the set that Application
        really serves — which is what the composite search pod needs.
        """
        app.router.add_route(contract.CONTRACT_ROUTE.method,
                             contract.CONTRACT_ROUTE.template,
                             self._handle_route_contract)

    @staticmethod
    async def _handle_route_contract(request: web.Request) -> web.Response:
        """Advertise the routes this listener actually serves.

        Derived from the live router on every request rather than cached at
        build time: `database_server` registers its store groups conditionally,
        so the honest answer is whatever is registered right now.
        """
        return web.json_response(contract.encode(contract.served_routes(request.app)))

    def _get_drain_middleware(self):
        '''
        Return an aiohttp middleware that enforces drain behaviour.

        While draining, new requests receive 503. In-flight requests are tracked
        via _active_requests so drain_and_stop() can wait for them to finish.
        '''
        @web.middleware
        async def drain_middleware(request, handler):
            if self._draining:
                return web.Response(status=503, reason='Service Draining',
                                    text='Service is draining, try another instance')
            self._active_requests += 1
            try:
                if self.TRACE_REQUESTS and request.match_info.http_exception is not None:
                    return await self._unmatched_span(handler, request)
                return await handler(request)
            finally:
                self._active_requests -= 1
        return drain_middleware

    @staticmethod
    async def _unmatched_span(handler, request: web.Request):
        '''
        Run the handler aiohttp gives a request that matched no route (it raises the 404 or 405) inside a span.

        Without this a wrong path or a wrong method is a request that no span and no metric ever saw: nothing
        in the traces says a caller is calling something that is not there. Named `{METHOD} unmatched`, never
        the path, so the set of names stays the set of routes plus this one. A 4xx is the caller's mistake and
        leaves the span OK, as it does for a route that matched.
        '''
        method = request.method if request.method in _SPAN_METHODS else 'OTHER'
        attributes = {AttributeNaming.HTTP_ROUTE.value: UNMATCHED_ROUTE,
                      AttributeNaming.HTTP_REQUEST_METHOD.value: method}
        with TRACER.start_as_current_span(f'{method} {UNMATCHED_ROUTE}', context=extract(request.headers),
                                          kind=trace.SpanKind.SERVER, attributes=attributes,
                                          record_exception=False, set_status_on_exception=False) as span:
            try:
                return await handler(request)
            except web.HTTPException as exc:
                span.set_attribute('http.status_code', exc.status)
                set_ok_unless_already_set(span)
                raise
            except asyncio.CancelledError:
                mark_cancelled(span)
                raise
            except Exception as exc:
                span.set_attribute('http.status_code', 500)
                span.record_exception(exc)
                span.set_status(trace.StatusCode.ERROR)
                raise

    def set_serving(self, value: bool) -> None:
        '''
        Record whether this server's routes are currently being served.

        serve() calls it for a server that owns its own TCP site. A composite
        server calls it on each child it fronts: the children's routes are merged
        into one Application on one bind, so their own serve() never runs and
        their _serving would otherwise stay False forever -- while their heartbeat
        gauges, built on is_serving, reported a permanent 0 for a listener that
        was up. Public rather than a direct attribute write so a composite does
        not have to reach into another object's protected state.
        '''
        self._serving = value

    @property
    def is_serving(self) -> bool:
        '''True while the TCP site is up and accepting requests (False before
        serve() starts, once draining begins, and after the site is torn down).'''
        return self._serving

    def start_draining(self) -> None:
        '''Begin refusing new requests without waiting for in-flight ones to finish.
        Use drain_and_stop() to also wait and shut down.'''
        self._draining = True
        self.set_serving(False)

    async def drain_and_stop(self, timeout: float = 30.0) -> None:
        '''
        Stop accepting new requests, wait for in-flight ones to complete, then
        unblock serve(). Call from a shutdown handler after serve() is running.
        '''
        self.start_draining()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        logger.info('%s :: draining, %d active requests in flight',
                    self.__class__.__name__, self._active_requests)
        while self._active_requests > 0:
            if loop.time() >= deadline:
                logger.warning('%s :: drain timeout reached with %d requests still active',
                               self.__class__.__name__, self._active_requests)
                break
            await asyncio.sleep(0.05)
        self._shutdown_event.set()

    def build_app(self) -> web.Application:
        '''Build and return the aiohttp Application.'''
        raise NotImplementedError

    async def serve(self) -> None:
        '''Asyncio coroutine — schedule with asyncio.create_task().'''
        app = self.build_app()
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, self._host, self._port)
        await site.start()
        self.set_serving(True)
        logger.info('%s listening on %s:%s', self.__class__.__name__, self._host, self._port)
        try:
            await self._shutdown_event.wait()
        finally:
            self.set_serving(False)
            await runner.cleanup()
