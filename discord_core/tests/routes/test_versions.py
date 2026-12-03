'''The API version helpers, and a server answering both spellings while its pod migrates.'''
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from discord_core.routes import versions
from discord_core.routes.route import Route
from discord_core.servers.base import AiohttpServerBase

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
