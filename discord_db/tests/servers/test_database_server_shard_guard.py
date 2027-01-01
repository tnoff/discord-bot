'''
A sharded db pod answers, in the envelope, for the guilds of its own shard only.

The guard is a middleware over the whole route family, so it is driven through the built app.
'''
from unittest.mock import AsyncMock

import pytest
from aiohttp.test_utils import TestClient, TestServer
from opentelemetry.trace import StatusCode

from discord_core.exceptions import WrongDatabaseShard
from discord_core.routes import database as database_routes
from discord_core.types.database_wire import DatabaseResponse
from testing.tracing_support import record_spans

from discord_db.servers.database_server import DatabaseHttpServer

# (guild_id >> 22) % 2: these two guilds are on shard 0 and shard 1 of two.
GUILD_ON_SHARD_0 = 2 << 22
GUILD_ON_SHARD_1 = 3 << 22
GET_CHANNEL = database_routes.MARKOV.routes['get_channel'].path()


def _client(shard_index=0, shard_count=2):
    store = AsyncMock()
    store.get_channel.return_value = None
    store.list_guild_channel_ids.return_value = [5]
    server = DatabaseHttpServer(markov_store=store, shard_index=shard_index, shard_count=shard_count)
    return TestClient(TestServer(server.build_app())), store


@pytest.mark.asyncio
async def test_a_guild_of_this_shard_is_served():
    client, store = _client(shard_index=0)
    async with client:
        response = await client.post(GET_CHANNEL, json={'guild_id': GUILD_ON_SHARD_0, 'channel_id': 1})
        payload = DatabaseResponse.model_validate(await response.json())
    assert response.status == 200 and payload.error is None
    store.get_channel.assert_awaited_once_with(GUILD_ON_SHARD_0, 1)


@pytest.mark.asyncio
async def test_a_guild_of_another_shard_is_refused_in_the_envelope_and_never_reaches_the_store(mocker):
    '''A 200 carrying wrong_shard, because the client throws away the body of any other status.'''
    client, store = _client(shard_index=0)
    exporter = record_spans(mocker)
    async with client:
        response = await client.post(GET_CHANNEL, json={'guild_id': GUILD_ON_SHARD_1, 'channel_id': 1})
        payload = DatabaseResponse.model_validate(await response.json())
    assert response.status == 200
    assert payload.error.wrong_shard is True
    assert isinstance(payload.error.to_exception(), WrongDatabaseShard)
    store.get_channel.assert_not_awaited()
    (span,) = [s for s in exporter.get_finished_spans() if s.name == f'POST {GET_CHANNEL}']
    assert span.status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
async def test_an_unsharded_pod_serves_every_guild():
    client, store = _client(shard_index=0, shard_count=1)
    async with client:
        response = await client.post(GET_CHANNEL, json={'guild_id': GUILD_ON_SHARD_1, 'channel_id': 1})
        assert DatabaseResponse.model_validate(await response.json()).error is None
    store.get_channel.assert_awaited_once()


class _Request:
    '''Just the part of a request the guard reads: its JSON body, or the failure of reading it.'''

    def __init__(self, body=None, error=None):
        self._body = body
        self._error = error

    async def json(self):
        '''The body, as aiohttp's request.json() returns it.'''
        if self._error:
            raise self._error
        return self._body


@pytest.mark.asyncio
@pytest.mark.parametrize('request_', [
    _Request({'guild_id': 'not-a-number', 'channel_id': 1}),
    _Request({'channel_id': 1}),
    _Request({'guild_id': None}),
    _Request([1, 2]),
    _Request(error=ValueError('not json')),
], ids=['not-a-number', 'no-guild', 'null-guild', 'not-an-object', 'not-json'])
async def test_a_body_the_guard_cannot_judge_is_left_to_the_handler(request_):
    '''No guild to judge, or one that is no number: the handler answers (422 as ever), not a shard answer.'''
    server = DatabaseHttpServer(markov_store=AsyncMock(), shard_index=0, shard_count=2)
    handler = AsyncMock(return_value='the handlers answer')
    assert await server._shard_guarded(handler)(request_) == 'the handlers answer'  # pylint: disable=protected-access
    handler.assert_awaited_once_with(request_)
