'''The history worker's db clients, tested against the database contract and nothing else.

Served by a `ContractStub` built from `testing/contracts/database.py`, so each body is checked against the request
models the db pod reads. The round trip over a real store is tests/integration/broker_to_db/.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
import pytest

from discord_core.exceptions import DatabaseUnavailable
from discord_core.routes import database as database_routes
from discord_core.types.playlist import PlaylistItemWrite

from discord_broker.clients.http_history_stores import HttpHistoryPlaylistStore, HttpPlayAnalyticsStore

from testing.contracts.stub import serving
from testing.db_client_support import answering, failing

PLAYLIST_ROUTES = database_routes.PLAYLIST.routes
RECORD_PLAY = database_routes.GUILD_ANALYTICS.routes['record_play']
ITEM = PlaylistItemWrite(video_url='https://example.com/a', title='A')


@pytest.mark.asyncio
async def test_the_history_playlist_is_asked_for_by_guild():
    '''One request carrying the guild, answered with the playlist id.'''
    route = PLAYLIST_ROUTES['ensure_history_playlist']
    stub = answering(route, 3)
    async with serving(stub) as tc:
        assert await HttpHistoryPlaylistStore(str(tc.make_url('')), session=tc.session).ensure_history_playlist(5) == 3
    assert stub.calls_to(route) == [{'guild_id': 5}]


@pytest.mark.asyncio
@pytest.mark.parametrize('reply', [True, False])
async def test_a_played_track_crosses_with_its_ceiling(reply):
    '''The item and `max_size` ride together, and False (the playlist is gone) is passed back, not raised.'''
    route = PLAYLIST_ROUTES['record_history_item']
    stub = answering(route, reply)
    async with serving(stub) as tc:
        client = HttpHistoryPlaylistStore(str(tc.make_url('')), session=tc.session)
        assert await client.record_history_item(3, ITEM, 100, guild_id=9) is reply
    assert stub.calls_to(route) == [
        {'playlist_id': 3, 'item': ITEM.model_dump(mode='json'), 'max_size': 100, 'guild_id': 9}]


@pytest.mark.asyncio
async def test_the_guild_of_the_history_playlist_crosses_when_given():
    '''A sharded db finds the shard by guild, which the playlist id alone cannot say.'''
    route = PLAYLIST_ROUTES['record_history_item']
    stub = answering(route, True)
    async with serving(stub) as tc:
        client = HttpHistoryPlaylistStore(str(tc.make_url('')), session=tc.session)
        assert await client.record_history_item(3, ITEM, 100, guild_id=5) is True
    assert stub.calls_to(route)[0]['guild_id'] == 5


@pytest.mark.asyncio
@pytest.mark.parametrize('cache_hit', [True, False])
async def test_a_play_sends_guild_length_and_cache_flag(cache_hit):
    '''All three arguments cross as themselves; `cache_hit` stays a boolean either way.'''
    stub = answering(RECORD_PLAY, True)
    async with serving(stub) as tc:
        assert await HttpPlayAnalyticsStore(str(tc.make_url('')), session=tc.session).record_play(
            5, 120, cache_hit) is True
    assert stub.calls_to(RECORD_PLAY) == [{'guild_id': 5, 'duration_seconds': 120, 'cache_hit': cache_hit}]


@pytest.mark.asyncio
async def test_zero_is_a_value_not_an_absent_field():
    '''A zero-length track in guild 0 still crosses: the body is built from the model, which only rejects null.'''
    stub = answering(RECORD_PLAY, True)
    async with serving(stub) as tc:
        assert await HttpPlayAnalyticsStore(str(tc.make_url('')), session=tc.session).record_play(0, 0, False)
    assert stub.calls_to(RECORD_PLAY) == [{'guild_id': 0, 'duration_seconds': 0, 'cache_hit': False}]


@pytest.mark.asyncio
async def test_a_store_failure_is_unavailable_and_asked_once():
    '''The error body is re-raised typed and not retried: the worker owns the retry policy.'''
    stub = failing(RECORD_PLAY)
    async with serving(stub) as tc:
        with pytest.raises(DatabaseUnavailable, match='OperationalError'):
            await HttpPlayAnalyticsStore(str(tc.make_url('')), session=tc.session).record_play(1, 2, True)
    assert len(stub.calls_to(RECORD_PLAY)) == 1
