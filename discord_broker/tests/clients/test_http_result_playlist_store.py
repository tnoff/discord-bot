'''The download-result worker's playlist client, tested against the database contract and nothing else.'''
import pytest

from discord_core.routes import database as database_routes
from discord_core.types.playlist import PlaylistItemAddStatus, PlaylistItemWrite

from discord_broker.clients.http_result_playlist_store import HttpResultPlaylistStore

from testing.contracts.stub import serving
from testing.db_client_support import answer, answering

ROUTES = database_routes.PLAYLIST.routes
ITEM = PlaylistItemWrite(video_url='https://example.com/a', title='A')
PLAYLIST = {'id': 3, 'name': 'mine', 'server_id': 5, 'is_history': False}


@pytest.mark.asyncio
async def test_playlists_are_listed_by_guild_in_the_order_served():
    '''The guild crosses as itself and the array order, which is the public index, is kept.'''
    stub = answering(ROUTES['list_playlists'], [PLAYLIST, {**PLAYLIST, 'id': 4}])
    async with serving(stub) as tc:
        client = HttpResultPlaylistStore(str(tc.make_url('')), session=tc.session)
        assert [entry.id for entry in await client.list_playlists(5)] == [3, 4]
    assert stub.calls_to(ROUTES['list_playlists']) == [{'guild_id': 5}]


@pytest.mark.asyncio
@pytest.mark.parametrize('reply,expected', [(PLAYLIST, 3), (None, None)])
async def test_a_playlist_is_asked_for_by_id_and_may_be_missing(reply, expected):
    '''A miss is None, not an error.'''
    stub = answering(ROUTES['get_playlist'], reply)
    async with serving(stub) as tc:
        playlist = await HttpResultPlaylistStore(str(tc.make_url('')), session=tc.session).get_playlist(3, guild_id=9)
    assert (playlist.id if playlist else None) == expected
    assert stub.calls_to(ROUTES['get_playlist']) == [{'playlist_id': 3, 'guild_id': 9}]


@pytest.mark.asyncio
async def test_items_cross_with_their_ceiling_and_outcomes_come_back_typed():
    '''One request for the batch, and the outcome statuses are parsed.'''
    stub = answering(ROUTES['add_items'], [{'video_url': ITEM.video_url, 'status': 'added', 'item_id': 9}])
    async with serving(stub) as tc:
        outcomes = await HttpResultPlaylistStore(str(tc.make_url('')), session=tc.session).add_items(3, [ITEM], 64, guild_id=9)
    assert [outcome.status for outcome in outcomes] == [PlaylistItemAddStatus.ADDED]
    assert stub.calls_to(ROUTES['add_items']) == [
        {'playlist_id': 3, 'items': [ITEM.model_dump(mode='json')], 'max_size': 64, 'guild_id': 9}]


@pytest.mark.asyncio
@pytest.mark.parametrize('reply', [True, False])
async def test_an_item_is_deleted_by_row_id(reply):
    '''False (already gone) is passed back, not raised.'''
    stub = answering(ROUTES['delete_item'], reply)
    async with serving(stub) as tc:
        assert await HttpResultPlaylistStore(str(tc.make_url('')), session=tc.session).delete_item(8, guild_id=9) is reply
    assert stub.calls_to(ROUTES['delete_item']) == [{'item_id': 8, 'guild_id': 9}]


@pytest.mark.asyncio
async def test_the_guild_of_a_playlist_crosses_when_given():
    '''A sharded db finds the shard by guild: the three row-id calls send it beside the id.'''
    stub = answering(ROUTES['get_playlist'], None)
    answer(stub, ROUTES['add_items'], [])
    answer(stub, ROUTES['delete_item'], True)
    async with serving(stub) as tc:
        client = HttpResultPlaylistStore(str(tc.make_url('')), session=tc.session)
        await client.get_playlist(3, guild_id=5)
        await client.add_items(3, [ITEM], 64, guild_id=5)
        await client.delete_item(8, guild_id=5)
    assert stub.calls_to(ROUTES['get_playlist']) == [{'playlist_id': 3, 'guild_id': 5}]
    assert stub.calls_to(ROUTES['add_items'])[0]['guild_id'] == 5
    assert stub.calls_to(ROUTES['delete_item']) == [{'item_id': 8, 'guild_id': 5}]
