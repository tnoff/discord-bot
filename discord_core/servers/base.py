'''Shared base classes for HTTP servers.'''
import asyncio
import functools
import logging
from typing import ClassVar

from aiohttp import web
from opentelemetry.metrics import Observation
from opentelemetry.propagate import extract

from discord_core.routes import contract, versions
from discord_core.routes.route import template_version
from discord_core.utils.api_requests import SERVED, count_api_request
from discord_core.utils.otel import (AttributeNaming, METER_PROVIDER, MetricNaming, SERVED_API_VERSION,
                                    create_observable_gauge, server_up_observations)

logger = logging.getLogger(__name__)


class AiohttpServerBase:
    '''Base class for aiohttp HTTP servers with a standard serve() lifecycle.'''
    _host: str
    _port: int
    # What this server is called on its server-up gauge (the ``heartbeat`` series' ``background_job``). Every
    # server a pod runs sets one, so "is its HTTP server accepting requests" is visible for every pod the same
    # way. A subclass that leaves it unset publishes nothing (a child of a composite, whose parent publishes).
    SERVER_NAME: ClassVar[str | None] = None

    def __init__(self):
        self._draining: bool = False
        self._active_requests: int = 0
        self._shutdown_event: asyncio.Event = asyncio.Event()
        # True only while the TCP site is up and accepting requests. Subclasses
        # can surface this as a liveness/heartbeat signal; it flips False as soon
        # as draining starts and once serve() tears the site down.
        self._serving: bool = False
        if self.server_name is not None:
            create_observable_gauge(METER_PROVIDER, MetricNaming.HEARTBEAT.value, self.heartbeat_observations,
                                    self.server_description)
            create_observable_gauge(METER_PROVIDER, MetricNaming.SERVER_UP.value, self.server_up_observations,
                                    'Whether an HTTP server is accepting requests: 1 while it is, 0 once it is '
                                    'draining or stopped')

    @property
    def server_name(self) -> str | None:
        '''The name this server publishes its server-up gauge under, or None for no gauge.'''
        return self.SERVER_NAME

    @property
    def server_description(self) -> str:
        '''The server-up gauge's description.'''
        return f'{self.server_name} HTTP server accepting requests'

    def server_up_observations(self, _options=None):
        '''``server_up`` callback: 1 while the HTTP server is accepting requests, else 0.'''
        return server_up_observations(self.server_name, self.is_serving)

    def heartbeat_observations(self, _options=None):
        '''Server-up gauge callback: 1 while the HTTP server is accepting requests, else 0.'''
        return self._serving_heartbeat_observations(self.server_name)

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
                counted = self._counted(handler, route.template, template)
                if route.method == 'GET':
                    app.router.add_get(template, counted)
                else:
                    app.router.add_route(route.method, template, counted)

    @staticmethod
    def _counted(handler, route_template: str, served_template: str):
        '''`handler` wrapped to count the request and mark its API version, as the path it was
        reached by says: `v1` for the prefixed spelling, `unversioned` for the legacy one. The
        count is keyed by the route's own (prefixed) template so both spellings of one route
        add up under one path and differ only in the version label.'''
        version = template_version(served_template)

        @functools.wraps(handler)
        async def counted(request):
            count_api_request(SERVED, route_template, version)
            token = SERVED_API_VERSION.set(version)
            try:
                return await handler(request)
            finally:
                SERVED_API_VERSION.reset(token)
        return counted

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
                return await handler(request)
            finally:
                self._active_requests -= 1
        return drain_middleware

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

    def _serving_heartbeat_observations(self, job_name: str):
        '''Shared OTEL observable-gauge body: 1 while the TCP site is up and
        accepting requests, else 0, tagged with the given background-job label.
        Subclasses register a zero-arg callback that delegates here so the broker
        and downloader heartbeat gauges don't duplicate the body (R0801).'''
        value = 1 if self.is_serving else 0
        return [Observation(value, attributes={AttributeNaming.BACKGROUND_JOB.value: job_name})]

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
