'''One CLIENT span per call, named by route and linked to the server's span, when a client opts in.'''
import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from opentelemetry.trace import INVALID_SPAN, SpanKind, StatusCode

from discord_core.clients.http_client_base import HttpClientMixin, enable_request_spans
from discord_core.routes.route import Route
from discord_core.servers.base import AiohttpServerBase
from testing.tracing_support import recording_tracer

THINGS = Route('POST', '/v1/guilds/{guild_id}/things')


class _Server(AiohttpServerBase):
    '''Serves one route and records spans for it.'''
    TRACE_REQUESTS = True

    def build_app(self) -> web.Application:
        '''One route.'''
        app = web.Application()
        self.register_seam_routes(app, {THINGS: self._things})
        return app

    async def _things(self, _request):
        return web.json_response({'ok': True})


class _Client(HttpClientMixin):
    '''A client with one operation, written the way the real ones are.'''

    def __init__(self, base_url, session):
        self._base_url = base_url.rstrip('/')
        self._session = session

    async def make_thing(self, guild_id: int, uuid: str):
        '''POST the route inside an operation span.'''
        async with self.op_span('things.make', attributes={'music.guild_id': guild_id, 'uuid': uuid}):
            return await self._call_route(THINGS, {}, guild_id=guild_id)


class _OptedIn(_Client):
    TRACE_REQUESTS = True


@pytest.fixture(name='spans')
def spans_fixture(mocker):
    '''One exporter for every tracer in play.'''
    tracer, exporter = recording_tracer()
    for target in ('discord_core.utils.otel.TRACER', 'discord_core.servers.base.TRACER'):
        mocker.patch(target, tracer)
    return exporter


async def _call(client_cls):
    server = TestServer(_Server().build_app())
    await server.start_server()
    try:
        async with aiohttp.ClientSession() as session:
            return await client_cls(str(server.make_url('')), session).make_thing(5, 'abc')
    finally:
        await server.close()


@pytest.mark.asyncio
async def test_a_call_is_one_client_span_named_by_route_with_the_operations_attributes(spans):
    assert await _call(_OptedIn) == {'ok': True}
    by_kind = {s.kind: s for s in spans.get_finished_spans()}
    client, server = by_kind[SpanKind.CLIENT], by_kind[SpanKind.SERVER]
    assert client.name == server.name == 'POST /v1/guilds/{guild_id}/things'
    assert dict(client.attributes) == {
        'api_version': 'v1', 'http.route': '/v1/guilds/{guild_id}/things', 'http.request.method': 'POST',
        'http.status_code': 200, 'music.guild_id': 5, 'uuid': 'abc', 'retry_count': 0,
    }
    assert client.status.status_code is StatusCode.OK


@pytest.mark.asyncio
async def test_the_server_span_is_a_child_of_the_client_span(spans):
    '''The traceparent is injected inside the client span, so the trace links across the process boundary.'''
    await _call(_OptedIn)
    by_kind = {s.kind: s for s in spans.get_finished_spans()}
    client, server = by_kind[SpanKind.CLIENT], by_kind[SpanKind.SERVER]
    assert server.context.trace_id == client.context.trace_id
    assert server.parent.span_id == client.context.span_id
    assert server.parent.is_remote


@pytest.mark.asyncio
async def test_a_client_that_has_not_opted_in_keeps_its_two_spans(spans):
    await _call(_Client)
    client_spans = sorted(s.name for s in spans.get_finished_spans() if s.kind is SpanKind.CLIENT)
    assert client_spans == ['things.make', 'utils.retry_broker_command']


def test_tagging_the_request_span_is_a_noop_for_a_client_that_has_not_opted_in():
    '''A client that builds its own request (the gateway's commands client) tags unconditionally; the flag decides.'''
    client = _Client('http://peer', None)
    client._tag_request_span(THINGS, 200)  # pylint: disable=protected-access


def test_enable_request_spans_turns_it_on_for_every_client(monkeypatch):
    monkeypatch.setattr(HttpClientMixin, 'TRACE_REQUESTS', False)
    enable_request_spans()
    assert _Client.TRACE_REQUESTS is True


@pytest.mark.asyncio
async def test_an_operation_yields_a_span_that_is_not_the_callers(spans):
    '''`as span` in an operation must not stamp the caller's own span, so with the switch on it is a no-op.'''
    async with _OptedIn('http://peer', None).op_span('things.make') as span:
        assert span is INVALID_SPAN
    assert not spans.get_finished_spans()
