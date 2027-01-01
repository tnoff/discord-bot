'''
Every route the database server registers is served once, against the real stores, in this pod's own tests.

The db pod's telemetry manifest is collected from `discord_db/tests`, and the route spans in it come from
requests that ran there. The server was only ever driven from `tests/integration`, whose runs belong to no
pod's manifest, so the manifest listed two of its 29 routes and the generated docs said the pod served two.

This drives each route in the registry once over aiohttp's TestClient, against the same SQLite-backed stores
the pod builds. A route added to the registry without a body here fails `test_every_route_has_a_body`, and
a route missing from the manifest fails `tests/checks/test_route_coverage.py`.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
from functools import partial

import pytest
from aiohttp.test_utils import TestClient, TestServer
from opentelemetry.trace import StatusCode

from discord_core.routes import database as database_routes
from discord_core.types.database_requests import REQUESTS

from discord_db.clients.guild_analytics_client import GuildAnalyticsClient
from discord_db.clients.markov_client import MarkovClient
from discord_db.clients.playlist_client import PlaylistClient
from discord_db.cogs.music_helpers.video_cache_client import VideoCacheClient
from discord_db.servers.database_server import GUILD_OPTIONAL, NO_GUILD, DatabaseHttpServer

from testing.db_helpers import fake_engine  #pylint:disable=unused-import
from testing.db_helpers import async_mock_session
from testing.tracing_support import record_spans

GUILD = 4101
CHANNEL = 4102
ITEM = {'video_url': 'https://media.example/item', 'title': 'an item', 'uploader': 'someone'}
MEDIA_REQUEST = {
    'guild_id': GUILD, 'channel_id': CHANNEL, 'requester_id': 4103, 'requester_name': 'requester',
    'search_result': {'search_type': 'direct', 'raw_search_string': 'https://media.example/item'},
}

#: One valid body per route, keyed `(group, route)` like `REQUESTS`. Ids that match no row are fine: the
#: store answers "nothing there", which is still a served request, and it is the route that is under test.
BODIES = {
    ('guild_analytics', 'get_analytics'): {'guild_id': GUILD},
    ('guild_analytics', 'record_play'): {'guild_id': GUILD, 'duration_seconds': 30, 'cache_hit': False},
    ('markov', 'list_guild_channel_ids'): {'guild_id': GUILD},
    ('markov', 'get_channel'): {'guild_id': GUILD, 'channel_id': CHANNEL},
    ('markov', 'add_channel'): {'guild_id': GUILD, 'channel_id': CHANNEL},
    ('markov', 'remove_channel'): {'guild_id': GUILD, 'channel_id': CHANNEL},
    ('markov', 'generate_words'): {'guild_id': GUILD, 'count': 3, 'first_word': None},
    ('playlist', 'list_playlists'): {'guild_id': GUILD},
    ('playlist', 'count_playlists'): {'guild_id': GUILD},
    ('playlist', 'get_playlist'): {'playlist_id': 1, 'guild_id': GUILD},
    ('playlist', 'get_playlist_by_name'): {'guild_id': GUILD, 'name': 'mix'},
    ('playlist', 'get_history_playlist'): {'guild_id': GUILD},
    ('playlist', 'ensure_history_playlist'): {'guild_id': GUILD},
    ('playlist', 'create_playlist'): {'guild_id': GUILD, 'name': 'mix'},
    ('playlist', 'delete_playlist'): {'playlist_id': 1, 'guild_id': GUILD},
    ('playlist', 'rename_playlist'): {'playlist_id': 1, 'name': 'renamed', 'guild_id': GUILD},
    ('playlist', 'mark_queued'): {'playlist_id': 1, 'guild_id': GUILD},
    ('playlist', 'get_playlist_size'): {'playlist_id': 1, 'guild_id': GUILD},
    ('playlist', 'list_items'): {'playlist_id': 1, 'guild_id': GUILD},
    ('playlist', 'add_items'): {'playlist_id': 1, 'items': [ITEM], 'max_size': 10, 'guild_id': GUILD},
    ('playlist', 'delete_item'): {'item_id': 1, 'guild_id': GUILD},
    ('playlist', 'delete_item_by_index'): {'playlist_id': 1, 'index': 0, 'guild_id': GUILD},
    ('playlist', 'record_history_item'): {'playlist_id': 1, 'item': ITEM, 'max_size': 10, 'guild_id': GUILD},
    ('video_cache', 'touch_link'): {'guild_id': GUILD, 'cache_key': 'cache/a/audio.mp3', 'size_bytes': 10},
    ('video_cache', 'evict_links'): {'evict_all': False},
    ('video_cache', 'links_exist'): {'cache_keys': ['cache/a/audio.mp3']},
    ('video_cache', 'remove_links'): {'cache_keys': ['cache/a/audio.mp3']},
}


async def _server(engine) -> DatabaseHttpServer:
    '''The db pod's server over every store group, on a real SQLite engine.

    One playlist is seeded, id 1, because adding an item to a playlist that does not exist is a foreign-key
    failure, not a served request.
    '''
    sessions = partial(async_mock_session, engine)
    playlists = PlaylistClient(sessions)
    await playlists.create_playlist(GUILD, 'seed')
    return DatabaseHttpServer(
        guild_analytics_store=GuildAnalyticsClient(sessions),
        markov_store=MarkovClient(sessions),
        playlist_store=playlists,
        video_cache_store=VideoCacheClient(5, sessions),
    )


def _key(route) -> tuple[str, str]:
    '''`(group, route)` from `/v2/database/{group}/{route}`.'''
    group, name = route.template.rsplit('/', 2)[-2:]
    return group, name


def test_every_route_has_a_body():
    '''A route added to the registry must be served here, so it reaches the manifest.'''
    assert {_key(route) for route in database_routes.ALL} == set(BODIES)
    assert set(BODIES) == set(REQUESTS)


@pytest.mark.asyncio
@pytest.mark.parametrize('route', database_routes.ALL, ids=lambda route: route.template)
async def test_each_route_is_served(fake_engine, route):  #pylint:disable=redefined-outer-name
    '''Each route answers 200 with no error envelope: the handler ran and its store call succeeded.'''
    server = await _server(fake_engine)
    async with TestClient(TestServer(server.build_app())) as client:
        response = await client.request(route.method, route.template, json=BODIES[_key(route)])
        payload = await response.json()
    assert response.status == 200
    assert payload['error'] is None


@pytest.mark.asyncio
async def test_a_store_failure_is_a_200_envelope_and_an_error_span(mocker, fake_engine):  #pylint:disable=redefined-outer-name
    '''The wire answer is the contract callers parse; the span is what the server error rate reads, and a
    failing store has to show in it.'''
    exporter = record_spans(mocker)
    server = await _server(fake_engine)
    mocker.patch.object(server._playlist_store, 'create_playlist',  #pylint:disable=protected-access
                        side_effect=RuntimeError('the store is down'))
    route = next(r for r in database_routes.ALL if _key(r) == ('playlist', 'create_playlist'))
    async with TestClient(TestServer(server.build_app())) as client:
        response = await client.request(route.method, route.template, json={'guild_id': GUILD, 'name': 'seed'})
        payload = await response.json()
    assert response.status == 200
    assert payload['error'] is not None
    (span,) = [s for s in exporter.get_finished_spans() if s.name == f'{route.method} {route.template}']
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes['http.status_code'] == 200


@pytest.mark.asyncio
async def test_a_taken_playlist_name_is_a_409_and_not_an_error_span(mocker, fake_engine):  #pylint:disable=redefined-outer-name
    '''A second playlist of the same name breaks the (name, server_id) unique constraint. That is the caller's
    answer, not a store failure: a 409 with a plain sentence (no SQL), and a request span that is not in error.'''
    exporter = record_spans(mocker)
    server = await _server(fake_engine)
    route = next(r for r in database_routes.ALL if _key(r) == ('playlist', 'create_playlist'))
    async with TestClient(TestServer(server.build_app())) as client:
        response = await client.request(route.method, route.template, json={'guild_id': GUILD, 'name': 'seed'})
        text = await response.text()
    assert response.status == 409
    assert text == 'a playlist with that name already exists'
    (span,) = [s for s in exporter.get_finished_spans() if s.name == f'{route.method} {route.template}']
    assert span.status.status_code is not StatusCode.ERROR
    assert span.attributes['http.status_code'] == 409


@pytest.mark.asyncio
async def test_a_path_no_route_serves_is_a_404_the_manifest_has_a_span_for(fake_engine):  #pylint:disable=redefined-outer-name
    '''A caller asking for a route the pod does not have gets a 404 inside a `GET unmatched` span. The span is
    recorded by the manifest run, not asserted here: a throwaway tracer would put it in a scope the manifest ignores.'''
    server = await _server(fake_engine)
    async with TestClient(TestServer(server.build_app())) as client:
        assert (await client.get('/v2/database/nothing')).status == 404


@pytest.mark.asyncio
async def test_a_row_id_route_given_the_wrong_guild_answers_as_for_a_missing_row(fake_engine):  #pylint:disable=redefined-outer-name
    '''A route keyed by row id, given the guild, serves the row to its guild and "nothing there" to any other.'''
    server = await _server(fake_engine)
    async with TestClient(TestServer(server.build_app())) as client:
        async def post(route_name, **body):
            route = database_routes.PLAYLIST.routes[route_name]
            response = await client.request(route.method, route.template, json=body)
            assert response.status == 200
            payload = await response.json()
            assert payload['error'] is None
            return payload['result']

        playlist = await post('create_playlist', guild_id=GUILD, name='mine')
        added = await post('add_items', playlist_id=playlist['id'], items=[ITEM], max_size=5, guild_id=GUILD)
        assert [outcome['status'] for outcome in added] == ['added']

        assert (await post('get_playlist', playlist_id=playlist['id'], guild_id=GUILD))['id'] == playlist['id']
        assert await post('get_playlist', playlist_id=playlist['id'], guild_id=GUILD + 1) is None
        assert await post('get_playlist_size', playlist_id=playlist['id'], guild_id=GUILD + 1) == 0
        assert await post('list_items', playlist_id=playlist['id'], guild_id=GUILD + 1) == []
        assert await post('rename_playlist', playlist_id=playlist['id'], name='x', guild_id=GUILD + 1) is False
        assert await post('add_items', playlist_id=playlist['id'], items=[ITEM], max_size=5, guild_id=GUILD + 1) == []


class _Request:
    '''The two things `_read_body` touches of a request.'''
    headers: dict = {}

    def __init__(self, body):
        self._body = body

    async def json(self):
        '''The JSON body, as the client sent it.'''
        return self._body


@pytest.mark.asyncio
@pytest.mark.parametrize('body, expected', [
    ({'playlist_id': 1}, {'playlist_id': 1, 'guild_id': NO_GUILD}),
    ({'playlist_id': 1, 'guild_id': None}, {'playlist_id': 1, 'guild_id': NO_GUILD}),
    ({'playlist_id': 1, 'guild_id': GUILD}, {'playlist_id': 1, 'guild_id': GUILD}),
    ([1, 2], [1, 2]),
])
async def test_a_v3_request_that_names_no_guild_names_the_guild_no_row_belongs_to(body, expected):
    '''Only while a /v3 spelling is being answered, and only for a body that is an object without a guild.'''
    seen = []

    async def handler(request):
        seen.append((await DatabaseHttpServer._read_body(request))[1])  #pylint:disable=protected-access
        return 'answered'

    assert await DatabaseHttpServer._legacy_guild(handler)(_Request(body)) == 'answered'  #pylint:disable=protected-access
    assert seen == [expected]


@pytest.mark.asyncio
async def test_a_v4_request_keeps_the_guild_it_names_or_lacks_and_v3_does_not_leak_into_it():
    '''The default is scoped to the /v3 request: the next request on the same connection reads its body as sent.'''
    async def handler(request):
        return (await DatabaseHttpServer._read_body(request))[1]  #pylint:disable=protected-access

    await DatabaseHttpServer._legacy_guild(handler)(_Request({'playlist_id': 1}))  #pylint:disable=protected-access
    assert await handler(_Request({'playlist_id': 1})) == {'playlist_id': 1}
    assert GUILD_OPTIONAL.get() is False


LEGACY = getattr(database_routes, 'PLAYLIST_V3', None)


@pytest.mark.skipif(LEGACY is None, reason='the pinned core has no /v3 playlist group')
@pytest.mark.asyncio
async def test_a_v3_row_id_route_serves_a_caller_that_names_no_guild_as_a_row_that_is_not_there(fake_engine):  #pylint:disable=redefined-outer-name
    '''/v3 left `guild_id` out of the contract; /v4 requires it, and the same body there is a 422.'''
    server = await _server(fake_engine)
    async with TestClient(TestServer(server.build_app())) as client:
        async def post(route, **body):
            response = await client.post(route.template, json=body)
            return response.status, (await response.json() if response.status == 200 else None)

        v3 = LEGACY.routes
        current = database_routes.PLAYLIST.routes
        status, payload = await post(v3['get_playlist'], playlist_id=1, guild_id=GUILD)
        assert status == 200 and payload['result']['id'] == 1
        assert await post(v3['get_playlist'], playlist_id=1) == (200, {'result': None, 'error': None})
        assert await post(v3['delete_item'], item_id=1) == (200, {'result': False, 'error': None})
        # A delete of a row that is not the named guild's reports done, as it always has, and touches nothing.
        assert (await post(v3['delete_playlist'], playlist_id=1))[0] == 200
        assert (await post(v3['get_playlist'], playlist_id=1, guild_id=GUILD))[1]['result']['id'] == 1
        assert (await post(current['get_playlist'], playlist_id=1))[0] == 422
        assert (await post(current['get_playlist'], playlist_id=1, guild_id=GUILD))[0] == 200
