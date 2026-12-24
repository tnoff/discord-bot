'''One SERVER span per request, named by method and route template, when a server opts in.'''
import asyncio
from unittest.mock import MagicMock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode

from discord_core.routes.route import Route
from discord_core.servers.base import AiohttpServerBase
from testing.tracing_support import recording_tracer

SAMPLED = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'
UNSAMPLED = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00'


class _TracedServer(AiohttpServerBase):
    '''A server that opts in, with one route per outcome.'''
    TRACE_REQUESTS = True

    def build_app(self) -> web.Application:
        '''Register the routes through the seam helper.'''
        app = web.Application()
        self.register_seam_routes(app, {
            Route('GET', '/v1/things/{name}'): self._ok,
            Route('GET', '/v1/missing'): self._not_found,
            Route('GET', '/v1/unavailable'): self._unavailable,
            Route('GET', '/v1/crash'): self._crash,
            Route('GET', '/v1/handled-failure'): self._handled_failure,
            Route('GET', '/v1/returned-503'): self._returned_503,
        })
        return app

    async def _ok(self, request):
        return web.json_response({'name': request.match_info['name']})

    async def _not_found(self, _request):
        raise web.HTTPNotFound()

    async def _unavailable(self, _request):
        raise web.HTTPServiceUnavailable()

    async def _returned_503(self, _request):
        return web.json_response({'error': 'down'}, status=503)

    async def _handled_failure(self, _request):
        trace.get_current_span().set_status(StatusCode.ERROR)
        return web.json_response({'error': 'store down'})

    async def _crash(self, _request):
        raise ValueError('boom')


class _UntracedServer(_TracedServer):
    '''The same routes with the flag at its default.'''
    TRACE_REQUESTS = False


@pytest.fixture(name='spans')
def spans_fixture(mocker):
    '''The exporter the server's tracer reports to.'''
    tracer, exporter = recording_tracer()
    mocker.patch('discord_core.servers.base.TRACER', tracer)
    return exporter


async def _get(server, path, headers=None):
    async with TestClient(TestServer(server.build_app())) as client:
        return (await client.get(path, headers=headers)).status


@pytest.mark.asyncio
async def test_a_request_gets_one_server_span_named_by_its_route_template(spans):
    '''Two names per route would be two series; the name is the template, not the path.'''
    assert await _get(_TracedServer(), '/v1/things/ada') == 200
    assert await _get(_TracedServer(), '/v1/things/grace') == 200
    finished = spans.get_finished_spans()
    assert [s.name for s in finished] == ['GET /v1/things/{name}'] * 2
    span = finished[0]
    assert span.kind is SpanKind.SERVER
    assert span.status.status_code is StatusCode.OK
    assert dict(span.attributes) == {
        'http.route': '/v1/things/{name}', 'http.request.method': 'GET', 'api_version': 'v1',
        'http.status_code': 200,
    }


@pytest.mark.asyncio
async def test_a_4xx_is_the_pod_answering_not_failing(spans):
    assert await _get(_TracedServer(), '/v1/missing') == 404
    (span,) = spans.get_finished_spans()
    assert span.status.status_code is StatusCode.OK
    assert span.attributes['http.status_code'] == 404
    assert not span.events


@pytest.mark.asyncio
async def test_a_5xx_response_is_an_error(spans):
    assert await _get(_TracedServer(), '/v1/unavailable') == 503
    (span,) = spans.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
async def test_an_exception_out_of_the_handler_is_an_error_with_the_exception_recorded(spans):
    assert await _get(_TracedServer(), '/v1/crash') == 500
    (span,) = spans.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert [e.name for e in span.events] == ['exception']
    assert span.attributes['http.status_code'] == 500


@pytest.mark.asyncio
async def test_the_span_continues_the_callers_trace(spans):
    await _get(_TracedServer(), '/v1/things/ada', headers={'traceparent': SAMPLED})
    (span,) = spans.get_finished_spans()
    assert span.context.trace_id == 0x0af7651916cd43dd8448eb211c80319c
    assert span.parent.span_id == 0xb7ad6b7169203331


@pytest.mark.asyncio
async def test_a_caller_that_asked_not_to_be_recorded_is_not(spans):
    '''The unsampled traceparent a quiet poller sends still silences the span on this side.'''
    await _get(_TracedServer(), '/v1/things/ada', headers={'traceparent': UNSAMPLED})
    assert not spans.get_finished_spans()


@pytest.mark.asyncio
async def test_a_server_that_has_not_opted_in_opens_no_span(spans):
    assert await _get(_UntracedServer(), '/v1/things/ada') == 200
    assert not spans.get_finished_spans()


class _SharedHandlerServer(AiohttpServerBase):
    '''A handler of the kind core shares between pods: it asks for a span rather than opening one.'''

    def build_app(self) -> web.Application:
        '''One route whose handler works under handler_span.'''
        app = web.Application()
        self.register_seam_routes(app, {Route('POST', '/v1/shared'): self._shared})
        return app

    async def _shared(self, request):
        ctx, _ = await self._read_body(request)
        with self.handler_span('shared.work', ctx, attributes={'k': 'v'}):
            pass
        return web.json_response({})


class _SharedOptedIn(_SharedHandlerServer):
    TRACE_REQUESTS = True


async def _post(server):
    async with TestClient(TestServer(server.build_app())) as client:
        return (await client.post('/v1/shared', json={})).status


@pytest.mark.asyncio
async def test_a_shared_handler_opens_its_own_span_until_the_server_opts_in(spans, mocker):
    tracer, handler_spans = recording_tracer()
    mocker.patch('discord_core.utils.otel.TRACER', tracer)
    assert await _post(_SharedHandlerServer()) == 200
    (span,) = handler_spans.get_finished_spans()
    assert (span.name, span.kind) == ('shared.work', SpanKind.SERVER)
    assert span.attributes['k'] == 'v'
    assert not spans.get_finished_spans()


@pytest.mark.asyncio
async def test_a_shared_handler_adds_to_the_request_span_once_the_server_opts_in(spans, mocker):
    tracer, handler_spans = recording_tracer()
    mocker.patch('discord_core.utils.otel.TRACER', tracer)
    assert await _post(_SharedOptedIn()) == 200
    (span,) = spans.get_finished_spans()
    assert span.name == 'POST /v1/shared'
    assert span.attributes['k'] == 'v'
    assert not handler_spans.get_finished_spans()


@pytest.mark.asyncio
async def test_a_handler_that_marks_its_span_error_keeps_it_error(spans):
    '''A store failure answered with a body is still the pod failing: the request span does not turn it green.'''
    assert await _get(_TracedServer(), '/v1/handled-failure') == 200
    assert spans.get_finished_spans()[0].status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
async def test_a_returned_5xx_is_an_error_span(spans):
    '''A 503 sent as a response, not raised, fails the request just as a raised one does.'''
    assert await _get(_TracedServer(), '/v1/returned-503') == 503
    assert spans.get_finished_spans()[0].status.status_code is StatusCode.ERROR


class _GuardedServer(_TracedServer):
    '''The same routes behind the middleware every pod's server installs, which is where unmatched requests are seen.'''

    def build_app(self) -> web.Application:
        app = super().build_app()
        app.middlewares.append(self._get_drain_middleware())
        return app


class _UnguardedUntraced(_GuardedServer):
    TRACE_REQUESTS = False


async def _request(server, method, path):
    async with TestClient(TestServer(server.build_app())) as client:
        return (await client.request(method, path)).status


@pytest.mark.asyncio
@pytest.mark.parametrize('method,path,status,name', [
    ('GET', '/v1/no-such-route', 404, 'GET unmatched'),
    ('POST', '/v1/things/ada', 405, 'POST unmatched'),
    ('PROPFIND', '/anything', 404, 'OTHER unmatched'),
])
async def test_a_request_that_matched_no_route_gets_a_span_named_by_its_method_only(spans, method, path, status, name):
    '''A wrong path and a wrong method are requests too. The name never carries the path or an odd method, or
    every scanner's guess would be a new span name and a new series.'''
    assert await _request(_GuardedServer(), method, path) == status
    (span,) = spans.get_finished_spans()
    assert span.name == name
    assert span.kind is SpanKind.SERVER
    assert span.status.status_code is StatusCode.OK
    assert dict(span.attributes) == {
        'http.route': 'unmatched', 'http.request.method': name.split()[0], 'http.status_code': status,
    }


@pytest.mark.asyncio
async def test_a_matched_request_is_still_one_span_behind_the_middleware(spans):
    assert await _request(_GuardedServer(), 'GET', '/v1/things/ada') == 200
    assert [s.name for s in spans.get_finished_spans()] == ['GET /v1/things/{name}']


@pytest.mark.asyncio
async def test_a_server_that_did_not_opt_in_records_no_unmatched_span(spans):
    assert await _request(_UnguardedUntraced(), 'GET', '/v1/no-such-route') == 404
    assert not spans.get_finished_spans()


class _Cancelled:
    '''A handler whose request is cancelled, as aiohttp does when the caller hangs up.'''

    @staticmethod
    async def handler(_request):
        raise asyncio.CancelledError()


@pytest.mark.asyncio
async def test_a_cancelled_request_is_an_error_not_unset(spans):
    request = MagicMock(headers={})
    with pytest.raises(asyncio.CancelledError):
        await _TracedServer._request_span(_Cancelled.handler, request, 'GET', '/v1/x', 'v1')  # pylint: disable=protected-access
    (span,) = spans.get_finished_spans()
    assert (span.status.status_code, span.status.description) == (StatusCode.ERROR, 'cancelled')


@pytest.mark.asyncio
async def test_a_cancelled_unmatched_request_is_an_error_not_unset(spans):
    request = MagicMock(method='GET', headers={})
    with pytest.raises(asyncio.CancelledError):
        await _TracedServer._unmatched_span(_Cancelled.handler, request)  # pylint: disable=protected-access
    (span,) = spans.get_finished_spans()
    assert (span.status.status_code, span.status.description) == (StatusCode.ERROR, 'cancelled')


@pytest.mark.asyncio
async def test_an_exception_on_an_unmatched_request_is_an_error_not_unset(spans):
    async def crash(_request):
        raise ValueError('boom')

    request = MagicMock(method='GET', headers={})
    with pytest.raises(ValueError):
        await _TracedServer._unmatched_span(crash, request)  # pylint: disable=protected-access
    (span,) = spans.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert [e.name for e in span.events] == ['exception']
    assert span.attributes['http.status_code'] == 500
