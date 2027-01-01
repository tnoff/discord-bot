'''HttpVideoCacheStore, tested against the database contract and nothing else.

Served by a `ContractStub` built from `testing/contracts/database.py`: each call sends a body the contract accepts (a
violation fails the test) and every declared reply becomes what the broker expects. The db pod is not needed; the round
trip over a real catalog is tests/integration/broker_to_db/.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
import pytest

from discord_core.exceptions import DatabaseUnavailable
from discord_core.routes import database as database_routes

from discord_broker.clients.http_video_cache_store import HttpVideoCacheStore

from testing.contracts.stub import serving
from testing.db_client_support import answering, failing

ROUTES = database_routes.VIDEO_CACHE.routes


def _client(tc) -> HttpVideoCacheStore:
    return HttpVideoCacheStore(str(tc.make_url('')), session=tc.session)


@pytest.mark.asyncio
@pytest.mark.parametrize('size, expected', [
    (None, {'guild_id': 9, 'cache_key': 'cache/a/a.mp3', 'size_bytes': None}),
    (10, {'guild_id': 9, 'cache_key': 'cache/a/a.mp3', 'size_bytes': 10}),
])
async def test_a_link_is_a_guild_a_key_and_a_size_when_known(size, expected):
    '''The size crosses when the caller has it, and as null when it does not.'''
    stub = answering(ROUTES['touch_link'], True)
    async with serving(stub) as tc:
        assert await _client(tc).touch_link(9, 'cache/a/a.mp3', size_bytes=size) is True
    assert stub.calls_to(ROUTES['touch_link']) == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize('evict_all', [False, True])
async def test_evict_links_returns_the_keys_dropped(evict_all):
    '''`evict_all` always crosses; the answer is the keys whose links went.'''
    stub = answering(ROUTES['evict_links'], ['cache/a/a.mp3'])
    async with serving(stub) as tc:
        assert await _client(tc).evict_links(evict_all=evict_all) == ['cache/a/a.mp3']
    assert stub.calls_to(ROUTES['evict_links']) == [{'evict_all': evict_all}]


@pytest.mark.asyncio
async def test_links_exist_sends_the_whole_batch_and_returns_what_is_linked():
    '''One request for any number of keys; only the still-linked ones come back.'''
    stub = answering(ROUTES['links_exist'], ['cache/a/a.mp3'])
    async with serving(stub) as tc:
        assert await _client(tc).links_exist(['cache/a/a.mp3', 'cache/b/a.mp3']) == ['cache/a/a.mp3']
    assert stub.calls_to(ROUTES['links_exist']) == [{'cache_keys': ['cache/a/a.mp3', 'cache/b/a.mp3']}]


@pytest.mark.asyncio
async def test_remove_links_returns_how_many_were_dropped():
    '''The count of links dropped is the answer.'''
    stub = answering(ROUTES['remove_links'], 2)
    async with serving(stub) as tc:
        assert await _client(tc).remove_links(['cache/a/a.mp3']) == 2
    assert stub.calls_to(ROUTES['remove_links']) == [{'cache_keys': ['cache/a/a.mp3']}]


@pytest.mark.asyncio
async def test_a_failure_is_unavailable_and_asked_once():
    '''The pod's error body is re-raised as DatabaseUnavailable and, being a 200, is not retried.'''
    stub = failing(ROUTES['links_exist'])
    async with serving(stub) as tc:
        with pytest.raises(DatabaseUnavailable, match='OperationalError'):
            await _client(tc).links_exist(['cache/a/a.mp3'])
    assert len(stub.calls_to(ROUTES['links_exist'])) == 1


@pytest.mark.asyncio
async def test_the_key_routes_are_asked_of_every_shard_of_a_sharded_db(mocker):
    '''A cache key names no guild and any shard may link it: each is asked, and the answers are merged.'''
    calls = []

    async def answer(_self, route, _body=None, base_url=None, **_params):
        calls.append((route.template.rsplit('/', 1)[1], base_url))
        first = base_url.endswith('-0')
        return {'result': {'evict_links': ['k1', 'k2'] if first else ['k2', 'k3'],
                           'links_exist': ['k2'] if first else ['k2', 'k4'],
                           'remove_links': 3 if first else 2}[calls[-1][0]]}

    mocker.patch.object(HttpVideoCacheStore, '_call_route', new=answer)
    store = HttpVideoCacheStore(['http://db-0', 'http://db-1'])
    assert await store.evict_links() == ['k1', 'k2', 'k3']
    assert await store.links_exist(['k2', 'k4']) == ['k2', 'k4']
    assert await store.remove_links(['k1']) == 5
    assert sorted({base_url for _route, base_url in calls}) == ['http://db-0', 'http://db-1']
