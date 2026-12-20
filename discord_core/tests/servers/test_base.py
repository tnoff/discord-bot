'''
Tests for AiohttpServerBase (discord_bot/servers/base.py).

Uses a minimal concrete subclass (SimpleServer) with /ping and /slow endpoints.
TestClient is used for middleware tests that don't need the full serve() lifecycle;
real ports (18100-18105) are used for serve() / drain integration tests.
'''
import asyncio
import logging

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from discord_core.servers.base import AiohttpServerBase

from testing.net_support import cancel_task, wait_for_port


# ---------------------------------------------------------------------------
# Minimal concrete server
# ---------------------------------------------------------------------------

class SimpleServer(AiohttpServerBase):
    '''Concrete AiohttpServerBase for testing: /ping returns immediately, /slow blocks.'''

    def __init__(self, host: str = '127.0.0.1', port: int = 18100):
        super().__init__()
        self._host = host
        self._port = port
        self.slow_release: asyncio.Event = asyncio.Event()

    def build_app(self) -> web.Application:
        app = web.Application(middlewares=[self._get_drain_middleware()])
        app.router.add_get('/ping', self._handle_ping)
        app.router.add_get('/slow', self._handle_slow)
        return app

    @property
    def inflight(self) -> int:
        '''Requests currently in flight, as `drain_and_stop` counts them.

        Exposed here rather than reached into from the tests: this is the
        subclass, so reading the inherited counter is its business, and the
        tests get a name instead of a `# pylint: disable=protected-access` or a
        `getattr` that dodges the linter while hiding what it wants.
        '''
        return self._active_requests

    async def _handle_ping(self, _request: web.Request) -> web.Response:
        return web.Response(text='pong')

    async def _handle_slow(self, _request: web.Request) -> web.Response:
        await self.slow_release.wait()
        return web.Response(text='done')


async def _wait_for_inflight(server, timeout: float = 5.0) -> None:
    '''Poll until the server actually has a request in flight.

    These three tests used `await asyncio.sleep(0.1)  # let request reach the
    handler`, which is a guess rather than a wait. When a loaded runner does not
    deliver the request inside 100ms there is nothing in flight, drain_and_stop
    finds zero active requests, returns cleanly, and the test asserting a drain
    TIMEOUT fails with no timeout to find. That is what failed tox 3.11 while
    3.13 passed on the same commit.

    `SimpleServer.inflight` is the same counter drain_and_stop loops on, so
    waiting on it waits for exactly the condition under test rather than for a
    duration that usually correlates with it.
    '''
    deadline = asyncio.get_event_loop().time() + timeout
    while server.inflight == 0:
        if asyncio.get_event_loop().time() >= deadline:
            raise AssertionError(
                'no request reached the handler within '
                f'{timeout}s -- the test cannot observe a drain without one')
        await asyncio.sleep(0.005)


# ---------------------------------------------------------------------------
# build_app
# ---------------------------------------------------------------------------

class TestBuildApp:
    def test_raises_not_implemented(self):
        server = AiohttpServerBase()
        with pytest.raises(NotImplementedError):
            server.build_app()


# ---------------------------------------------------------------------------
# _serving liveness flag
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestIsServing:
    async def test_not_serving_before_serve(self):
        assert SimpleServer().is_serving is False

    async def test_serving_true_while_up_then_false_after_drain(self):
        '''serve() reports is_serving True once listening; drain_and_stop()
        (via start_draining) and the serve() teardown clear it.'''
        server = SimpleServer(port=18110)
        task = asyncio.create_task(server.serve())
        await wait_for_port(18110, host='127.0.0.1')
        try:
            assert server.is_serving is True
        finally:
            await asyncio.wait_for(server.drain_and_stop(timeout=5.0), timeout=5.0)
            await asyncio.wait_for(task, timeout=2.0)
        assert server.is_serving is False

    async def test_not_serving_after_cancel(self):
        '''Cancelling serve() runs the finally block, clearing is_serving.'''
        server = SimpleServer(port=18111)
        task = asyncio.create_task(server.serve())
        await wait_for_port(18111, host='127.0.0.1')
        await cancel_task(task)
        assert server.is_serving is False


# ---------------------------------------------------------------------------
# Drain middleware (no real server needed — TestClient suffices)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestDrainMiddleware:
    async def test_normal_request_returns_200(self):
        server = SimpleServer()
        async with TestClient(TestServer(server.build_app())) as client:
            resp = await client.get('/ping')
            assert resp.status == 200
            assert await resp.text() == 'pong'

    async def test_start_draining_causes_503(self):
        server = SimpleServer()
        async with TestClient(TestServer(server.build_app())) as client:
            server.start_draining()
            resp = await client.get('/ping')
            assert resp.status == 503

    async def test_start_draining_is_idempotent(self):
        server = SimpleServer()
        async with TestClient(TestServer(server.build_app())) as client:
            server.start_draining()
            server.start_draining()
            resp = await client.get('/ping')
            assert resp.status == 503

    async def test_drain_response_body_is_informative(self):
        server = SimpleServer()
        async with TestClient(TestServer(server.build_app())) as client:
            server.start_draining()
            resp = await client.get('/ping')
            assert resp.status == 503
            body = await resp.text()
            assert 'draining' in body.lower()

    async def test_active_count_zero_after_request_completes(self):
        '''
        After requests finish, drain_and_stop() completes immediately —
        confirming _active_requests returns to zero between requests.
        '''
        server = SimpleServer()
        async with TestClient(TestServer(server.build_app())) as client:
            await client.get('/ping')
            await client.get('/ping')
        await asyncio.wait_for(server.drain_and_stop(timeout=1.0), timeout=2.0)


# ---------------------------------------------------------------------------
# drain_and_stop (no in-flight — needs only the asyncio loop, not a real port)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestDrainAndStopNoServer:
    async def test_completes_immediately_with_no_inflight(self):
        server = SimpleServer()
        await asyncio.wait_for(server.drain_and_stop(timeout=5.0), timeout=2.0)

    async def test_sets_draining_flag(self):
        '''After drain_and_stop, new requests via middleware return 503.'''
        server = SimpleServer()
        await server.drain_and_stop(timeout=1.0)
        async with TestClient(TestServer(server.build_app())) as client:
            resp = await client.get('/ping')
            assert resp.status == 503


# ---------------------------------------------------------------------------
# serve() + drain_and_stop() integration (requires real ports)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestServeLifecycle:
    async def test_serve_responds_to_requests(self):
        server = SimpleServer(port=18100)
        task = asyncio.create_task(server.serve())
        await wait_for_port(18100, host='127.0.0.1')
        try:
            async with aiohttp.ClientSession() as session:
                resp = await session.get('http://127.0.0.1:18100/ping')
                assert resp.status == 200
        finally:
            await cancel_task(task)

    async def test_serve_cleanup_on_cancel(self):
        '''Cancelling serve() runs runner.cleanup() without raising unexpected errors.'''
        server = SimpleServer(port=18101)
        task = asyncio.create_task(server.serve())
        await wait_for_port(18101, host='127.0.0.1')
        await cancel_task(task)  # nothing but the expected CancelledError may propagate

    async def test_serve_exits_cleanly_after_drain(self):
        '''drain_and_stop() unblocks serve() so the task exits without cancellation.'''
        server = SimpleServer(port=18102)
        task = asyncio.create_task(server.serve())
        await wait_for_port(18102, host='127.0.0.1')
        await asyncio.wait_for(server.drain_and_stop(timeout=5.0), timeout=5.0)
        result = await asyncio.wait_for(task, timeout=2.0)
        assert result is None  # normal return, not CancelledError

    async def test_drain_rejects_new_requests_after_start(self):
        '''Once draining, the live server returns 503 to new requests.'''
        server = SimpleServer(port=18103)
        task = asyncio.create_task(server.serve())
        await wait_for_port(18103, host='127.0.0.1')
        try:
            server.start_draining()
            async with aiohttp.ClientSession() as session:
                resp = await session.get('http://127.0.0.1:18103/ping')
                assert resp.status == 503
        finally:
            await server.drain_and_stop(timeout=1.0)
            await asyncio.wait_for(task, timeout=2.0)


# ---------------------------------------------------------------------------
# drain_and_stop() with in-flight requests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestDrainWithInflight:
    async def test_waits_for_inflight_before_stopping(self):
        '''drain_and_stop() blocks until the slow in-flight request completes.'''
        server = SimpleServer(port=18104)
        serve_task = asyncio.create_task(server.serve())
        await wait_for_port(18104, host='127.0.0.1')
        try:
            async with aiohttp.ClientSession() as session:
                slow_task = asyncio.create_task(
                    session.get('http://127.0.0.1:18104/slow')
                )
                await _wait_for_inflight(server)

                drain_task = asyncio.create_task(server.drain_and_stop(timeout=5.0))
                await asyncio.sleep(0.05)
                assert not drain_task.done(), 'drain_and_stop must wait for in-flight request'

                server.slow_release.set()  # let the handler return

                await asyncio.wait_for(drain_task, timeout=3.0)
                await asyncio.wait_for(serve_task, timeout=3.0)

                resp = await asyncio.wait_for(slow_task, timeout=3.0)
                assert resp.status == 200
        except Exception:
            await cancel_task(serve_task)
            raise

    async def test_timeout_exits_despite_inflight(self):
        '''drain_and_stop() gives up after timeout even if requests are still active.'''
        server = SimpleServer(port=18105)
        serve_task = asyncio.create_task(server.serve())
        await wait_for_port(18105, host='127.0.0.1')
        try:
            async with aiohttp.ClientSession() as session:
                slow_task = asyncio.create_task(
                    session.get('http://127.0.0.1:18105/slow')
                )
                await _wait_for_inflight(server)
                # Key assertion: drain_and_stop returns despite the blocked in-flight request.
                await asyncio.wait_for(server.drain_and_stop(timeout=0.2), timeout=2.0)
                slow_task.cancel()
                try:
                    await slow_task
                except (asyncio.CancelledError, aiohttp.ClientError):
                    pass
        finally:
            # runner.cleanup() hangs while the handler is blocked, so cancel the task.
            await cancel_task(serve_task)

    async def test_timeout_logs_warning(self, caplog):
        '''drain_and_stop() emits a WARNING when the timeout expires with active requests.'''
        server = SimpleServer(port=18106)
        serve_task = asyncio.create_task(server.serve())
        await wait_for_port(18106, host='127.0.0.1')
        try:
            async with aiohttp.ClientSession() as session:
                slow_task = asyncio.create_task(
                    session.get('http://127.0.0.1:18106/slow')
                )
                await _wait_for_inflight(server)
                with caplog.at_level(logging.WARNING, logger='discord_core.servers.base'):
                    await asyncio.wait_for(server.drain_and_stop(timeout=0.2), timeout=2.0)
                assert 'drain timeout reached' in caplog.text
                slow_task.cancel()
                try:
                    await slow_task
                except (asyncio.CancelledError, aiohttp.ClientError):
                    pass
        finally:
            await cancel_task(serve_task)


# ---------------------------------------------------------------------------
# Server-up gauge
# ---------------------------------------------------------------------------

def test_a_server_that_names_itself_publishes_the_server_up_gauge(monkeypatch):
    '''SERVER_NAME gives every HTTP server the same gauge: 1 while accepting requests, 0 before and once draining.'''
    gauges = []
    monkeypatch.setattr('discord_core.servers.base.create_observable_gauge',
                        lambda *args, **kwargs: gauges.append(args))

    class NamedServer(SimpleServer):
        '''A server with a name, so it publishes.'''
        SERVER_NAME = 'named_server'

    server = NamedServer()
    assert [gauge[1] for gauge in gauges] == ['heartbeat', 'server_up']
    _, metric, callback, description = gauges[0]
    assert (metric, description) == ('heartbeat', 'named_server HTTP server accepting requests')
    assert (callback.__self__, callback.__name__) == (server, 'heartbeat_observations')
    assert (gauges[1][2].__self__, gauges[1][2].__name__) == (server, 'server_up_observations')
    [observation] = server.heartbeat_observations()
    assert (observation.value, observation.attributes) == (0, {'background_job': 'named_server'})
    server.set_serving(True)
    assert server.heartbeat_observations()[0].value == 1
    server.start_draining()
    assert server.heartbeat_observations()[0].value == 0


def test_server_up_is_the_same_bit_under_the_server_label(monkeypatch):
    '''server_up replaces the server half of heartbeat: same 1/0, labelled ``server``, 0 once draining.'''
    monkeypatch.setattr('discord_core.servers.base.create_observable_gauge', lambda *args, **kwargs: None)

    class NamedServer(SimpleServer):
        '''A server with a name, so it publishes.'''
        SERVER_NAME = 'named_server'

    server = NamedServer()
    [observation] = server.server_up_observations()
    assert (observation.value, observation.attributes) == (0, {'server': 'named_server'})
    server.set_serving(True)
    assert server.server_up_observations()[0].value == 1
    server.start_draining()
    assert server.server_up_observations()[0].value == 0


def test_a_server_with_no_name_publishes_nothing(monkeypatch):
    '''A child of a composite leaves SERVER_NAME unset: its parent publishes, so there is no second series.'''
    gauges = []
    monkeypatch.setattr('discord_core.servers.base.create_observable_gauge',
                        lambda *args, **kwargs: gauges.append(args))
    SimpleServer()
    assert not gauges
