'''The API version helpers, and a server answering both spellings while its pod migrates.'''
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from discord_core.routes import versions
from discord_core.routes.route import Route
from discord_core.servers import base
from discord_core.servers.base import AiohttpServerBase

from testing.tracing_support import recording_tracer

#: What a server defined in this package reports as its pod (see AiohttpServerBase.api_pod).
THIS_POD = 'discord_core'
GREET = Route('GET', '/v1/greet')
ECHO = Route('POST', '/v1/echo/{name}')


class GreetingServer(AiohttpServerBase):
    '''Two routes under /v1, registered the way every pod's server does.'''

    def build_app(self) -> web.Application:
        app = web.Application()
        self.register_seam_routes(app, {GREET: self._greet, ECHO: self._echo})
        return app

    @staticmethod
    async def _greet(_request):
        return web.json_response({'hello': 'world'})

    @staticmethod
    async def _echo(request):
        return web.json_response({'name': request.match_info['name']})


@pytest.fixture(name='migrating')
def fixture_migrating(monkeypatch):
    '''This test package as a serving pod at /v1.'''
    monkeypatch.setitem(versions.API_MAJOR, THIS_POD, 1)
    return monkeypatch


def test_the_prefix_is_the_pods_current_major(migrating):
    migrating.setitem(versions.API_MAJOR, THIS_POD, 3)
    assert versions.prefix(THIS_POD) == '/v3'
    assert versions.versioned(THIS_POD, '/requests/{uuid}') == '/v3/requests/{uuid}'


def test_every_serving_pod_has_a_major():
    assert set(versions.API_MAJOR) == set(versions.SERVING_PODS)
    assert versions.PENDING_VERSIONING <= set(versions.SERVING_PODS)


@pytest.mark.parametrize('template,legacy', [
    ('/v1/requests/{uuid}', '/requests/{uuid}'),
    ('/v1/downloads', '/downloads'),
    ('/v2/requests/{uuid}', None),     # another major is not this pod's prefix
    ('/v10/requests', None),           # nor is a longer number that starts the same
    ('/requests/{uuid}', None),        # already unversioned
    ('/v1', None),                     # the bare prefix is not a route
])
@pytest.mark.usefixtures('migrating')
def test_the_unversioned_spelling_is_only_taken_from_this_pods_prefix(template, legacy):
    assert versions.legacy_template(THIS_POD, template) == legacy


@pytest.mark.asyncio
async def test_a_pod_not_migrating_answers_only_the_versioned_paths(migrating):
    migrating.setattr(versions, 'LEGACY_UNVERSIONED', {})
    async with TestClient(TestServer(GreetingServer().build_app())) as client:
        assert (await client.get('/v1/greet')).status == 200
        assert (await client.get('/greet')).status == 404


@pytest.mark.asyncio
async def test_a_migrating_pod_answers_both_spellings_with_one_handler(migrating):
    migrating.setattr(versions, 'LEGACY_UNVERSIONED', {THIS_POD: '99.0.0'})
    async with TestClient(TestServer(GreetingServer().build_app())) as client:
        for path in ('/v1/greet', '/greet'):
            response = await client.get(path)
            assert response.status == 200 and await response.json() == {'hello': 'world'}
        # Method and path parameters survive the second spelling; GET keeps its HEAD.
        assert (await client.post('/echo/ada')).status == 200
        assert await (await client.post('/v1/echo/ada')).json() == {'name': 'ada'}
        assert (await client.head('/greet')).status == 200


@pytest.mark.asyncio
async def test_a_server_outside_every_pod_never_gets_the_legacy_paths(migrating):
    '''Migration is per pod: another pod being in the set changes nothing here.'''
    migrating.setattr(versions, 'LEGACY_UNVERSIONED', {'discord_broker': '99.0.0'})
    async with TestClient(TestServer(GreetingServer().build_app())) as client:
        assert (await client.get('/greet')).status == 404


def test_a_pod_is_labelled_by_its_version_once_it_has_moved(migrating):
    migrating.setattr(versions, 'PENDING_VERSIONING', frozenset({THIS_POD}))
    assert versions.label(THIS_POD) == 'unversioned'
    migrating.setattr(versions, 'PENDING_VERSIONING', frozenset())
    migrating.setitem(versions.API_MAJOR, THIS_POD, 2)
    assert versions.label(THIS_POD) == 'v2'


def test_a_retired_major_is_one_the_pod_has_moved_past():
    '''Retiring the major a pod currently serves would remove its whole API.'''
    for pod, majors in versions.RETIRED_MAJORS.items():
        assert pod in versions.SERVING_PODS
        assert all(major < versions.API_MAJOR[pod] for major in majors), pod


# A pod that has broken its contract once: `/v2` is current, `/v1` is still served. `greet` did not
# change, so `/v1/greet` is an alias of the `/v2` route. `echo` did, so the old shape is declared
# again at `/v1` with its own handler, and `/v2/echo` answers the new one.
GREET_V2 = Route('GET', '/v2/greet')
ECHO_V2 = Route('POST', '/v2/echo/{name}')
ECHO_V1 = Route('POST', '/v1/echo/{name}')


class TwoMajorServer(AiohttpServerBase):
    '''Registers the current routes and the one frozen older route, as a pod that moved to v2 does.'''

    def build_app(self) -> web.Application:
        app = web.Application()
        self.register_seam_routes(app, {GREET_V2: self._greet, ECHO_V2: self._echo_new, ECHO_V1: self._echo_old})
        return app

    @staticmethod
    async def _greet(_request):
        return web.json_response({'hello': 'world'})

    @staticmethod
    async def _echo_new(request):
        return web.json_response({'who': request.match_info['name']})

    @staticmethod
    async def _echo_old(request):
        return web.json_response({'name': request.match_info['name']})


@pytest.fixture(name='two_majors')
def fixture_two_majors(monkeypatch):
    '''This test package as a serving pod on v2 that still answers v1.'''
    monkeypatch.setitem(versions.API_MAJOR, THIS_POD, 2)
    monkeypatch.setitem(versions.OLDER_MAJORS, THIS_POD, (1,))
    monkeypatch.setattr(versions, 'LEGACY_UNVERSIONED', {})
    return monkeypatch


def test_a_pod_serves_its_older_majors_oldest_first_then_its_current_one(two_majors):
    assert versions.served_majors(THIS_POD) == (1, 2)
    two_majors.setitem(versions.OLDER_MAJORS, THIS_POD, (1, 2))
    two_majors.setitem(versions.API_MAJOR, THIS_POD, 3)
    assert versions.served_majors(THIS_POD) == (1, 2, 3)


def test_a_pod_with_no_older_major_serves_only_its_current_one():
    assert versions.served_majors('discord_commands') == (1,)


@pytest.mark.parametrize('template,older', [
    ('/v2/requests/{uuid}', ['/v1/requests/{uuid}']),
    ('/v2/downloads', ['/v1/downloads']),
    ('/v1/requests/{uuid}', []),       # already an older spelling
    ('/v20/requests', []),             # a longer number that starts the same
    ('/requests', []),                 # unversioned
    ('/v2', []),                       # the bare prefix is not a route
])
@pytest.mark.usefixtures('two_majors')
def test_older_spellings_are_taken_only_from_the_current_majors_prefix(template, older):
    assert versions.older_templates(THIS_POD, template) == older


def test_a_pod_the_table_does_not_know_has_no_older_spellings():
    assert versions.older_templates('not_a_pod', '/v1/requests') == []


@pytest.mark.asyncio
@pytest.mark.usefixtures('two_majors')
async def test_an_unchanged_route_answers_under_both_majors_with_one_handler():
    async with TestClient(TestServer(TwoMajorServer().build_app())) as client:
        for path in ('/v2/greet', '/v1/greet'):
            response = await client.get(path)
            assert response.status == 200 and await response.json() == {'hello': 'world'}
        assert (await client.head('/v1/greet')).status == 200


@pytest.mark.asyncio
@pytest.mark.usefixtures('two_majors')
async def test_a_route_that_changed_shape_answers_each_major_with_its_own_handler():
    async with TestClient(TestServer(TwoMajorServer().build_app())) as client:
        assert await (await client.post('/v2/echo/ada')).json() == {'who': 'ada'}
        # The explicit v1 route is registered as itself, not shadowed by an alias of the v2 one.
        assert await (await client.post('/v1/echo/ada')).json() == {'name': 'ada'}


@pytest.mark.asyncio
@pytest.mark.usefixtures('two_majors')
async def test_a_major_the_pod_does_not_serve_is_a_404():
    async with TestClient(TestServer(TwoMajorServer().build_app())) as client:
        assert (await client.get('/v3/greet')).status == 404
        assert (await client.get('/greet')).status == 404


@pytest.mark.asyncio
@pytest.mark.usefixtures('two_majors')
async def test_a_request_to_an_older_major_is_spanned_under_that_major(monkeypatch):
    tracer, exporter = recording_tracer()
    monkeypatch.setattr(base, 'TRACER', tracer)
    monkeypatch.setattr(TwoMajorServer, 'TRACE_REQUESTS', True)
    async with TestClient(TestServer(TwoMajorServer().build_app())) as client:
        await client.get('/v1/greet')
        await client.get('/v2/greet')
    # One name and one route, the route's own, so the majors add up under it and differ only in the version.
    spans = exporter.get_finished_spans()
    assert [(span.name, span.attributes['http.route'], span.attributes['api_version']) for span in spans] == [
        ('GET /v2/greet', '/v2/greet', 'v1'), ('GET /v2/greet', '/v2/greet', 'v2')]


def test_an_older_major_is_below_the_current_one_and_not_also_retired():
    for pod, majors in versions.OLDER_MAJORS.items():
        assert pod in versions.SERVING_PODS
        assert list(majors) == sorted(set(majors))
        assert all(major < versions.API_MAJOR[pod] for major in majors), pod
        assert not set(majors) & versions.RETIRED_MAJORS.get(pod, frozenset()), pod


def test_the_db_retired_v3_and_serves_no_older_major():
    '''The db's /v3 spelled guild_id as optional on ten routes; a sharded db cannot serve that (#1431).'''
    assert versions.API_MAJOR['discord_db'] == 4
    assert {1, 2, 3} <= versions.RETIRED_MAJORS['discord_db']
    assert 'discord_db' not in versions.OLDER_MAJORS
