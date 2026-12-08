'''api_requests: pod-to-pod requests counted at both ends, and the version on the spans (#1297).'''
from unittest.mock import patch

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from opentelemetry import context as otel_context, trace

from discord_core.clients.http_client_base import HttpClientMixin
from discord_core.routes import versions
from discord_core.routes.route import Route, template_version
from discord_core.servers.base import AiohttpServerBase
from discord_core.utils.api_requests import CALLED, SERVED, count_api_request
from discord_core.utils.otel import AttributeNaming, SERVED_API_VERSION, async_otel_span_wrapper
from discord_core.utils.otel import otel_span_wrapper

THIS_POD = 'discord_core'
PING = Route('GET', '/v1/ping')

SIDE = AttributeNaming.API_SIDE.value
PATH = AttributeNaming.PATH.value
VERSION = AttributeNaming.API_VERSION.value


@pytest.fixture(name='counter')
def fixture_counter():
    with patch('discord_core.utils.api_requests._API_REQUESTS') as counter:
        yield counter


def _added(counter):
    return [call.args[1] for call in counter.add.call_args_list]


class PingServer(AiohttpServerBase):
    '''Serves PING and reports the API version its handler saw.'''
    seen: list = []

    def build_app(self) -> web.Application:
        app = web.Application()
        self.register_seam_routes(app, {PING: self._ping})
        return app

    async def _ping(self, _request):
        with otel_span_wrapper('ping', kind=trace.SpanKind.SERVER) as span:
            type(self).seen.append((SERVED_API_VERSION.get(), span))
        return web.json_response({})


@pytest.mark.parametrize('template,version', [
    ('/v1/requests/{uuid}', 'v1'),
    ('/v12/requests', 'v12'),
    ('/v1', 'v1'),
    ('/requests/{uuid}', 'unversioned'),
    ('/value/v1', 'unversioned'),
    ('/version/3', 'unversioned'),
])
def test_the_version_is_read_off_the_path(template, version):
    assert template_version(template) == version


def test_a_request_is_counted_under_its_side_path_and_version(counter):
    assert count_api_request(CALLED, '/v1/ping') == 'v1'
    assert count_api_request(SERVED, '/v1/ping', 'unversioned') == 'unversioned'
    assert _added(counter) == [
        {SIDE: CALLED, PATH: '/v1/ping', VERSION: 'v1'},
        {SIDE: SERVED, PATH: '/v1/ping', VERSION: 'unversioned'},
    ]


@pytest.mark.asyncio
async def test_a_server_counts_each_spelling_under_one_path(counter, monkeypatch):
    monkeypatch.setitem(versions.API_MAJOR, THIS_POD, 1)
    monkeypatch.setattr(versions, 'LEGACY_UNVERSIONED', {THIS_POD: '99.0.0'})
    async with TestClient(TestServer(PingServer().build_app())) as client:
        await client.get('/v1/ping')
        await client.get('/ping')
    assert _added(counter) == [
        {SIDE: SERVED, PATH: '/v1/ping', VERSION: 'v1'},
        {SIDE: SERVED, PATH: '/v1/ping', VERSION: 'unversioned'},
    ]


@pytest.mark.asyncio
async def test_the_handlers_server_span_carries_the_version_and_it_does_not_leak(
        counter, recording_tracer, monkeypatch):  # pylint:disable=unused-argument
    tracer, exporter = recording_tracer
    monkeypatch.setitem(versions.API_MAJOR, THIS_POD, 1)
    monkeypatch.setattr(versions, 'LEGACY_UNVERSIONED', {THIS_POD: '99.0.0'})
    PingServer.seen = []
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with TestClient(TestServer(PingServer().build_app())) as client:
            await client.get('/ping')
        # Outside a request nothing is tagged, including a SERVER span.
        with otel_span_wrapper('after', kind=trace.SpanKind.SERVER):
            pass
    spans = {span.name: span for span in exporter.get_finished_spans()}
    assert spans['ping'].attributes[VERSION] == 'unversioned'
    assert VERSION not in spans['after'].attributes
    assert SERVED_API_VERSION.get() is None


def test_only_a_server_span_is_tagged(recording_tracer):
    tracer, exporter = recording_tracer
    token = SERVED_API_VERSION.set('v1')
    try:
        with patch('discord_core.utils.otel.TRACER', tracer):
            with otel_span_wrapper('inner'):
                pass
            with otel_span_wrapper('outer', kind=trace.SpanKind.SERVER):
                pass
    finally:
        SERVED_API_VERSION.reset(token)
    spans = {span.name: span for span in exporter.get_finished_spans()}
    assert VERSION not in spans['inner'].attributes
    assert spans['outer'].attributes[VERSION] == 'v1'


@pytest.mark.asyncio
async def test_the_async_wrapper_tags_a_server_span_too(recording_tracer):
    tracer, exporter = recording_tracer
    token = SERVED_API_VERSION.set('v2')
    try:
        with patch('discord_core.utils.otel.TRACER', tracer):
            async with async_otel_span_wrapper('async', kind=trace.SpanKind.SERVER):
                pass
    finally:
        SERVED_API_VERSION.reset(token)
    assert exporter.get_finished_spans()[0].attributes[VERSION] == 'v2'


class Caller(HttpClientMixin):
    '''A client with a base URL and nothing else.'''
    def __init__(self, base_url):
        self._base_url = base_url


@pytest.mark.asyncio
async def test_a_client_counts_the_call_and_marks_its_span(counter, recording_tracer):
    tracer, exporter = recording_tracer
    async with TestClient(TestServer(PingServer().build_app())) as peer:
        client = Caller(str(peer.make_url('')).rstrip('/'))
        with patch('discord_core.utils.otel.TRACER', tracer):
            assert await client._call_route(PING) == {}  # pylint:disable=protected-access
        await client.close()
    assert {SIDE: CALLED, PATH: '/v1/ping', VERSION: 'v1'} in _added(counter)
    retry = [s for s in exporter.get_finished_spans() if s.name.endswith('retry_broker_command')]
    assert retry[0].attributes[VERSION] == 'v1'


@pytest.mark.asyncio
async def test_an_untraced_call_leaves_the_ambient_span_alone(counter, recording_tracer, caplog):
    '''A poller's task inherits an ended span; stamping it logs "Setting attribute on ended span".'''
    tracer, _ = recording_tracer
    ended = tracer.start_span('ended')
    ended.end()
    async with TestClient(TestServer(PingServer().build_app())) as peer:
        client = Caller(str(peer.make_url('')).rstrip('/'))
        token = otel_context.attach(trace.set_span_in_context(ended))
        try:
            with caplog.at_level('WARNING'):
                assert await client._call_route(PING, traced=False) == {}  # pylint:disable=protected-access
        finally:
            otel_context.detach(token)
        await client.close()
    assert 'ended span' not in caplog.text
    assert {SIDE: CALLED, PATH: '/v1/ping', VERSION: 'v1'} in _added(counter)


def test_building_a_url_directly_is_counted_too(counter):
    '''Clients that build their own request go through _route_url, not _call_route.'''
    assert Caller('http://peer')._route_url(PING) == 'http://peer/v1/ping'  # pylint:disable=protected-access
    assert _added(counter) == [{SIDE: CALLED, PATH: '/v1/ping', VERSION: 'v1'}]
