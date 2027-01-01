'''HttpStoreBase against a scripted db pod: the envelope, the error mapping and the span helper.'''
from unittest.mock import AsyncMock

import aiohttp
import pytest

from discord_core.clients.http_client_base import SeamResponseInvalid
from discord_core.clients.http_store_base import HttpStoreBase, merge_unique
from discord_core.exceptions import DatabaseUnavailable, DiscordBotException, WrongDatabaseShard
from discord_core.routes import database as database_routes
from discord_core.tests.clients.stub_broker import serve
from discord_core.types.database_wire import DatabaseErrorBody
from discord_core.tests.clients.stub_http import ScriptedServer, ok, plain, recording_tracer
from testing.api_paths import under

LIST_GUILD_CHANNELS = database_routes.MARKOV.routes['list_guild_channel_ids']
ADD_CHANNEL = database_routes.MARKOV.routes['add_channel']


class _MarkovStore(HttpStoreBase):
    '''A store client on the markov group, exposing the base's helpers.'''
    GROUP = database_routes.MARKOV
    SPAN_PREFIX = 'markov_store'

    async def run(self, route, body=None):
        '''Forward to the base class call.'''
        return await self._call(route, body)

    def open_span(self, route, attributes=None):
        '''Forward to the base class span.'''
        return self._span(route, attributes)


class _UngroupedStore(HttpStoreBase):
    '''A store that never names a group.'''


@pytest.fixture(name='no_sleep')
def fixture_no_sleep(mocker):
    '''Make the retry ladder instant.'''
    return mocker.patch('discord_core.utils.retry.async_sleep', new=AsyncMock())


def test_group_derives_the_prefix_and_the_routes_called():
    '''A subclass naming a group gets that group's prefix and exactly its routes.'''
    assert _MarkovStore.ROUTE_PREFIX == under('discord_db', '/database/markov')
    assert _MarkovStore.ROUTES_CALLED == database_routes.MARKOV.all
    assert _MarkovStore.SEAM == 'database'


def test_a_subclass_without_a_group_keeps_the_empty_prefix():
    '''No GROUP means no derived prefix and no routes to demand of the peer.'''
    assert _UngroupedStore.ROUTE_PREFIX == ''
    assert not _UngroupedStore.ROUTES_CALLED


@pytest.mark.asyncio
async def test_trailing_slashes_are_stripped_from_the_base_url():
    '''The base url is normalised so route urls never carry a double slash.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    server.script(LIST_GUILD_CHANNELS, ok({'result': []}))
    async with serve(server) as (url, session):
        await _MarkovStore(url.rstrip('/') + '///', session=session).run('list_guild_channel_ids')
    assert server.calls_to(LIST_GUILD_CHANNELS)[0]['path'] == under('discord_db', '/database/markov/list_guild_channel_ids')


@pytest.mark.asyncio
async def test_call_posts_the_body_and_returns_the_result():
    '''A route call POSTs its body under the group prefix and unwraps the envelope result.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    server.script(ADD_CHANNEL, ok({'result': {'channel_id': 7}, 'error': None}))
    async with serve(server) as (url, session):
        result = await _MarkovStore(url, session=session).run('add_channel', {'channel_id': 7})
    assert result == {'channel_id': 7}
    call = server.calls_to(ADD_CHANNEL)[0]
    assert (call['method'], call['path'], call['body']) == ('POST', under('discord_db', '/database/markov/add_channel'), {'channel_id': 7})


@pytest.mark.asyncio
async def test_call_without_a_body_sends_an_empty_object():
    '''Routes that take no arguments still POST a JSON object, never null.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    server.script(LIST_GUILD_CHANNELS, ok({'result': [1, 2]}))
    async with serve(server) as (url, session):
        assert await _MarkovStore(url, session=session).run('list_guild_channel_ids') == [1, 2]
    assert server.calls_to(LIST_GUILD_CHANNELS)[0]['body'] == {}


@pytest.mark.asyncio
async def test_an_error_in_the_envelope_raises_without_retrying():
    '''An error inside a 200 is the pod's own exhausted failure: raised once, never re-run.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    server.script(LIST_GUILD_CHANNELS, ok({'error': {'detail': 'OperationalError: gone'}}))
    async with serve(server) as (url, session):
        with pytest.raises(DatabaseUnavailable, match='OperationalError: gone'):
            await _MarkovStore(url, session=session).run('list_guild_channel_ids')
    assert len(server.calls_to(LIST_GUILD_CHANNELS)) == 1


@pytest.mark.asyncio
async def test_an_unknown_route_name_fails_before_any_request():
    '''A route the group does not define is a KeyError at the call site, not a 404.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    async with serve(server) as (url, session):
        with pytest.raises(KeyError):
            await _MarkovStore(url, session=session).run('no_such_route')
    assert not server.calls


@pytest.mark.asyncio
async def test_a_malformed_envelope_names_the_sender():
    '''A body that is not an envelope surfaces as a seam error carrying the seam and prefix.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    server.script(LIST_GUILD_CHANNELS, ok({'error': {'unexpected': True}}))
    async with serve(server) as (url, session):
        with pytest.raises(SeamResponseInvalid) as caught:
            await _MarkovStore(url, session=session).run('list_guild_channel_ids')
    assert 'database' in str(caught.value)
    assert under('discord_db', '/database/markov') in str(caught.value)


@pytest.mark.asyncio
async def test_a_non_json_reply_is_no_envelope_at_all():
    '''A 200 that is not JSON parses as no payload, which the envelope check rejects.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    server.script(LIST_GUILD_CHANNELS, plain('hello'))
    async with serve(server) as (url, session):
        with pytest.raises(SeamResponseInvalid):
            await _MarkovStore(url, session=session).run('list_guild_channel_ids')


@pytest.mark.asyncio
async def test_a_client_error_status_propagates_on_the_first_attempt():
    '''A 4xx will not change on retry, so it surfaces immediately.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    server.script(LIST_GUILD_CHANNELS, ok({'detail': 'nope'}, status=422))
    async with serve(server) as (url, session):
        with pytest.raises(aiohttp.ClientResponseError) as caught:
            await _MarkovStore(url, session=session).run('list_guild_channel_ids')
    assert caught.value.status == 422
    assert len(server.calls_to(LIST_GUILD_CHANNELS)) == 1


@pytest.mark.asyncio
async def test_a_server_error_is_retried_then_succeeds(no_sleep):
    '''A 5xx from the pod itself is the one failure the client ladders on.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    server.script(LIST_GUILD_CHANNELS, ok(None, status=503), ok(None, status=503), ok({'result': ['ok']}))
    async with serve(server) as (url, session):
        assert await _MarkovStore(url, session=session).run('list_guild_channel_ids') == ['ok']
    assert len(server.calls_to(LIST_GUILD_CHANNELS)) == 3
    assert [step.args[0] for step in no_sleep.await_args_list] == [1, 2]


@pytest.mark.asyncio
async def test_a_persistent_server_error_gives_up_after_the_retry_budget(no_sleep):
    '''Three retries after the first attempt, then the 5xx is raised.'''
    server = ScriptedServer(database_routes.MARKOV.all)
    server.script(LIST_GUILD_CHANNELS, ok(None, status=500))
    async with serve(server) as (url, session):
        with pytest.raises(aiohttp.ClientResponseError) as caught:
            await _MarkovStore(url, session=session).run('list_guild_channel_ids')
    assert caught.value.status == 500
    assert len(server.calls_to(LIST_GUILD_CHANNELS)) == 4
    assert no_sleep.await_count == 3


@pytest.mark.asyncio
async def test_the_span_is_named_for_the_prefix_and_route(mocker):
    '''_span opens a client span called <SPAN_PREFIX>.<route> carrying the attributes.'''
    tracer, exporter = recording_tracer()
    mocker.patch('discord_core.utils.otel.TRACER', tracer)
    async with _MarkovStore('http://db').open_span('get_channel', {'discord.guild': 5}):
        pass
    (span,) = exporter.get_finished_spans()
    assert span.name == 'markov_store.get_channel'
    assert span.attributes['discord.guild'] == 5
    assert span.kind.name == 'CLIENT'


# Guilds whose shard is 0 and 1 of a two-shard db: the shard is (guild_id >> 22) % count.
GUILD_ON_SHARD_0 = 2 << 22
GUILD_ON_SHARD_1 = 3 << 22
SHARD_URLS = ['http://db-0:8085', 'http://db-1:8085/']


class _Sharded(HttpStoreBase):
    '''A markov store over several db pods, with one route that names no guild and is asked of every shard.'''
    GROUP = database_routes.MARKOV
    SPAN_PREFIX = 'markov_store'
    FAN_OUT = {'list_guild_channel_ids': merge_unique}

    async def run(self, route, body=None):
        '''Forward to the base class call.'''
        return await self._call(route, body)


@pytest.fixture(name='shard_calls')
def fixture_shard_calls(mocker):
    '''Replace the wire: record (route name, body, base_url) of each call and answer with the shard's own list.'''
    calls = []

    async def fake_call_route(_self, route, body=None, base_url=None, **_params):
        calls.append((route.template.rsplit('/', 1)[1], body, base_url))
        return {'result': [len(calls)]}

    mocker.patch.object(HttpStoreBase, '_call_route', new=fake_call_route)
    return calls


def test_one_url_is_still_a_string_and_a_list_of_urls_keeps_its_order():
    '''The first URL is shard 0 and stays `_base_url`, so a single-pod deployment reads as it always did.'''
    single = _Sharded('http://db:8085/')
    assert single._base_url == 'http://db:8085'  # pylint: disable=protected-access
    many = _Sharded(SHARD_URLS)
    assert many._base_urls == ['http://db-0:8085', 'http://db-1:8085']  # pylint: disable=protected-access
    assert many._base_url == 'http://db-0:8085'  # pylint: disable=protected-access
    with pytest.raises(ValueError, match='at least one'):
        _Sharded([])


@pytest.mark.asyncio
async def test_each_call_goes_to_the_shard_holding_its_guild(shard_calls):
    '''shard_of(guild, number of URLs) picks the URL, so the client and the dispatcher agree on where a guild is.'''
    store = _Sharded(SHARD_URLS)
    await store.run('get_channel', {'guild_id': GUILD_ON_SHARD_0, 'channel_id': 1})
    await store.run('get_channel', {'guild_id': GUILD_ON_SHARD_1, 'channel_id': 1})
    assert [call[2] for call in shard_calls] == ['http://db-0:8085', 'http://db-1:8085']


@pytest.mark.asyncio
async def test_with_one_url_every_call_goes_to_it_guild_or_not(shard_calls):
    '''No change for an unsharded db: a route that names no guild is not an error there.'''
    store = _Sharded('http://db:8085')
    await store.run('add_channel', {'guild_id': GUILD_ON_SHARD_1, 'channel_id': 1})
    await store.run('add_channel', {})
    await store.run('list_guild_channel_ids', {})
    assert [call[2] for call in shard_calls] == ['http://db:8085'] * 3


@pytest.mark.asyncio
async def test_a_route_with_no_guild_is_refused_across_shards_rather_than_sent_to_the_first(shard_calls):
    '''Sending it to shard 0 would work until the second shard held the row.'''
    store = _Sharded(SHARD_URLS)
    with pytest.raises(DiscordBotException, match='names no guild'):
        await store.run('get_channel', {'channel_id': 1})
    with pytest.raises(DiscordBotException, match='2 database shards'):
        await store.run('get_channel', {'guild_id': None, 'channel_id': 1})
    assert not shard_calls


@pytest.mark.asyncio
async def test_a_fan_out_route_asks_every_shard_and_merges_the_answers(shard_calls):
    '''The keys of every shard, each once, in shard order.'''
    store = _Sharded(SHARD_URLS)
    assert await store.run('list_guild_channel_ids', {}) == [1, 2]
    assert sorted(call[2] for call in shard_calls) == ['http://db-0:8085', 'http://db-1:8085']


def test_merge_unique_keeps_first_seen_order_and_drops_repeats():
    '''Two shards can both link one cache key; the caller wants it once.'''
    assert merge_unique([['a', 'b'], ['b', 'c'], []]) == ['a', 'b', 'c']


@pytest.mark.asyncio
async def test_a_wrong_shard_answer_raises_wrong_database_shard(mocker):
    '''The pod answered, so it is neither retried nor read as an outage.'''
    body = DatabaseErrorBody.for_wrong_shard(GUILD_ON_SHARD_1, 0, 2).model_dump(mode='json')
    mocker.patch.object(HttpStoreBase, '_call_route', new=AsyncMock(return_value={'error': body}))
    with pytest.raises(WrongDatabaseShard, match='shard 0 of 2'):
        await _Sharded(SHARD_URLS).run('get_channel', {'guild_id': GUILD_ON_SHARD_1, 'channel_id': 1})


def test_a_route_url_can_name_another_peer():
    '''`base_url` overrides the client's own, which is how one store reaches each of its shards.'''
    store = _Sharded('http://db:8085')
    route = database_routes.MARKOV.routes['get_channel']
    assert store._route_url(route, base_url='http://db-1:8085').startswith('http://db-1:8085/')  # pylint: disable=protected-access
    assert store._route_url(route).startswith('http://db:8085/')  # pylint: disable=protected-access
