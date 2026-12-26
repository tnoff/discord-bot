'''
A peer pod that answers every route of the registries it is given, for a pod's flow tests.

A pod's telemetry manifest is collected from its own tests, and the CLIENT spans a pod emits (`POST /v2/bundles`
and the like) only exist when one of its real clients makes the call. The pod's worker tests give the workers a
mock client, so those spans never happened. A flow test builds the pod's workers over the real clients and points
them here instead: the request goes over HTTP, the client opens its route-named span, and the manifest records it.

The peer is deliberately dumb. It does not implement the seam (that is `tests/integration`, and the peer pods'
own tests); it answers `{}` unless the test gives a route a reply, and it records what was asked.
'''
from aiohttp import web
from aiohttp.test_utils import TestServer

from discord_core.routes.route import Route


class StubPeer:
    '''An aiohttp server with one handler per Route, over `routes`; `replies` maps a Route to its JSON body, or to a
    function of the request's JSON body when the answer has to echo something the client sent.'''

    def __init__(self, routes, replies: dict[Route, object] | None = None):
        self.calls: list[Route] = []
        self._replies = replies or {}
        app = web.Application()
        for route in routes:
            app.router.add_route(route.method, route.template, self._handler(route))
        self._server = TestServer(app)

    def _handler(self, route: Route):
        async def answer(request: web.Request) -> web.Response:
            self.calls.append(route)
            reply = self._replies.get(route, {})
            if callable(reply):
                reply = reply(await request.json() if request.can_read_body else {})
            return web.json_response(reply)
        return answer

    @property
    def url(self) -> str:
        '''The peer's base URL, which is what a client is built over.'''
        return str(self._server.make_url('')).rstrip('/')

    async def __aenter__(self) -> 'StubPeer':
        await self._server.start_server()
        return self

    async def __aexit__(self, *_exc) -> None:
        await self._server.close()
