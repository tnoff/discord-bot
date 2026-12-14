'''
Rolling-deploy version skew between a pod and the broker, on the download-result poll.

The bot and the broker roll independently, so for a few seconds a Service can still route a
call to a broker that predates a route. ``HttpBrokerClient.next_result`` reads that 404 as
"nothing ready" instead of failing the consumer loop (2026-07-31 incident, when the search-result
poll did the opposite and the loop gave up for the life of the pod). The test drives a real
``BrokerHttpServer`` whose ``build_app()`` has had ``/results/next`` removed, standing in for the
older peer.
'''
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from discord_core.clients.http_broker_client import HttpBrokerClient

from testing.fakes.asyncio_broker import AsyncioBroker as MediaBroker
from testing.fakes.broker_servers import make_broker_http_server
from testing.api_paths import under


@pytest.mark.asyncio(loop_scope="session")
class TestSeamClientToleratesSkew:
    '''A 404 from an un-upgraded peer means "not there yet", not "fatal".'''

    async def test_next_result_treats_404_as_empty(self):
        server = make_broker_http_server(MediaBroker())
        app = server.build_app()
        stripped = web.Application(middlewares=app.middlewares)
        for route in app.router.routes():
            if route.resource.canonical == under('discord_broker', '/results/next'):
                continue
            stripped.router.add_route(route.method, route.resource.canonical, route.handler)
        async with TestClient(TestServer(stripped)) as tc:
            hc = HttpBrokerClient(str(tc.make_url('')), session=tc.session)
            assert await hc.next_result() is None
