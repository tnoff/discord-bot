'''
The cache link handlers' own behaviour: the wire body becomes the store call, a body that does not fit is a 422 that
never reaches the store, and a store failure is a 200 envelope. The routes themselves are served by
`test_database_server_routes.py` with the rest.
'''
from unittest.mock import AsyncMock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from discord_db.servers.database_server import DatabaseHttpServer


KEYS = ['cache/a/audio.mp3', 'cache/b/audio.mp3']


def _client(store: AsyncMock) -> TestClient:
    server = DatabaseHttpServer(video_cache_store=store)
    app = web.Application()
    for name in ('touch_link', 'evict_links', 'links_exist', 'remove_links'):
        app.router.add_post(f'/{name}', getattr(server, f'_handle_{name}'))
    return TestClient(TestServer(app))


@pytest.mark.asyncio
@pytest.mark.parametrize('route, body, method, arguments, kwargs, answer', [
    ('touch_link', {'guild_id': 7, 'cache_key': KEYS[0], 'size_bytes': 10}, 'touch_link', (7, KEYS[0]),
     {'size_bytes': 10}, True),
    ('touch_link', {'guild_id': 7, 'cache_key': KEYS[0]}, 'touch_link', (7, KEYS[0]), {'size_bytes': None}, True),
    ('evict_links', {}, 'evict_links', (), {'evict_all': False}, [KEYS[0]]),
    ('evict_links', {'evict_all': True}, 'evict_links', (), {'evict_all': True}, KEYS),
    ('links_exist', {'cache_keys': KEYS}, 'links_exist', (KEYS,), {}, [KEYS[1]]),
    ('remove_links', {'cache_keys': KEYS}, 'remove_links', (KEYS,), {}, 2),
])
async def test_each_handler_passes_the_request_to_the_store_and_answers_its_result(
        route, body, method, arguments, kwargs, answer):
    '''The wire body becomes the store call, and the store's answer is the `result`.'''
    store = AsyncMock()
    getattr(store, method).return_value = answer
    async with _client(store) as client:
        response = await client.post(f'/{route}', json=body)
        payload = await response.json()
    assert response.status == 200
    assert payload['error'] is None
    assert payload['result'] == answer
    getattr(store, method).assert_awaited_once_with(*arguments, **kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize('route, body', [
    ('touch_link', {'guild_id': 7}),
    ('touch_link', {'cache_key': KEYS[0]}),
    ('evict_links', {'evict_all': 'sometimes'}),
    ('links_exist', {}),
    ('remove_links', {'cache_keys': 'one'}),
])
async def test_a_body_that_does_not_fit_is_a_422_and_never_reaches_the_store(route, body):
    '''A request the store never saw is a 422, which the client does not retry.'''
    store = AsyncMock()
    async with _client(store) as client:
        response = await client.post(f'/{route}', json=body)
    assert response.status == 422
    assert not store.mock_calls


@pytest.mark.asyncio
@pytest.mark.parametrize('route, body', [
    ('touch_link', {'guild_id': 7, 'cache_key': KEYS[0]}),
    ('evict_links', {}),
    ('links_exist', {'cache_keys': KEYS}),
    ('remove_links', {'cache_keys': KEYS}),
])
async def test_a_store_failure_is_a_200_envelope(route, body):
    '''As every route on this seam: the failure rides in the body, not in the status.'''
    store = AsyncMock()
    getattr(store, route).side_effect = RuntimeError('database is down')
    async with _client(store) as client:
        response = await client.post(f'/{route}', json=body)
        payload = await response.json()
    assert response.status == 200
    assert payload['error'] is not None
