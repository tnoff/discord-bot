'''Two real db pods, one commands-side store: the playlist routes across database shards.

Each shard is a DatabaseHttpServer on its own SQLite database, told which shard of two it is. The store is given
both URLs in shard order. What is asserted is the end-to-end promise of sharding, not either half of it: a guild's
rows live on the shard `shard_of` names and nowhere else, and a row id (each shard counts from 1, so ids collide
across shards) only ever means the row of the guild that was named with it.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long (trufflehog's Lob detector).
from contextlib import asynccontextmanager
from functools import partial

import pytest
from aiohttp.test_utils import TestClient, TestServer

from discord_core.exceptions import WrongDatabaseShard

from discord_commands.clients.http_playlist_store import HttpPlaylistStore
from discord_db.clients.playlist_client import PlaylistClient
from discord_db.servers.database_server import DatabaseHttpServer

from testing.db_helpers import async_mock_session
from testing.db_helpers import fake_engine, second_fake_engine  #pylint:disable=unused-import

# (guild_id >> 22) % 2: shard 0 and shard 1 of two.
GUILD_0 = 2 << 22
GUILD_1 = 3 << 22


@asynccontextmanager
async def _two_shards(engines, url_order=(0, 1)):
    '''Serve one DatabaseHttpServer per engine; yield (store over the URLs in url_order, each shard's own client).'''
    clients = [PlaylistClient(partial(async_mock_session, engine)) for engine in engines]
    servers = [TestClient(TestServer(DatabaseHttpServer(
        playlist_store=clients[index], shard_index=index, shard_count=2).build_app())) for index in (0, 1)]
    async with servers[0], servers[1]:
        urls = [str(servers[index].make_url('')) for index in url_order]
        yield HttpPlaylistStore(urls, session=servers[0].session), clients


@pytest.mark.asyncio
async def test_a_guild_s_rows_land_on_its_own_shard_only(fake_engine, second_fake_engine):  #pylint:disable=redefined-outer-name
    '''Creating through the one store writes to the shard of the guild, and the other shard never sees it.'''
    async with _two_shards((fake_engine, second_fake_engine)) as (store, shards):
        await store.create_playlist(GUILD_0, 'zero')
        await store.create_playlist(GUILD_1, 'one')

        assert [p.name for p in await shards[0].list_playlists(GUILD_0)] == ['zero']
        assert await shards[0].list_playlists(GUILD_1) == []
        assert [p.name for p in await shards[1].list_playlists(GUILD_1)] == ['one']
        assert await shards[1].list_playlists(GUILD_0) == []
        assert [p.name for p in await store.list_playlists(GUILD_1)] == ['one']


@pytest.mark.asyncio
async def test_a_row_id_means_the_row_of_the_guild_named_with_it(fake_engine, second_fake_engine):  #pylint:disable=redefined-outer-name
    '''Both shards hand out id 1; renaming id 1 for one guild must leave the other guild's id 1 alone.'''
    async with _two_shards((fake_engine, second_fake_engine)) as (store, _):
        first = await store.create_playlist(GUILD_0, 'zero')
        second = await store.create_playlist(GUILD_1, 'one')
        assert first.id == second.id

        assert await store.rename_playlist(first.id, 'renamed', guild_id=GUILD_0) is True

        assert (await store.get_playlist(first.id, guild_id=GUILD_0)).name == 'renamed'
        assert (await store.get_playlist(second.id, guild_id=GUILD_1)).name == 'one'
        assert await store.delete_playlist(first.id, guild_id=GUILD_0) is True
        assert (await store.get_playlist(second.id, guild_id=GUILD_1)).name == 'one'


@pytest.mark.asyncio
async def test_urls_out_of_shard_order_are_refused_not_served(fake_engine, second_fake_engine):  #pylint:disable=redefined-outer-name
    '''A store whose URLs are swapped asks each pod for a guild of the other shard; the pod says so, nothing is written.'''
    async with _two_shards((fake_engine, second_fake_engine), url_order=(1, 0)) as (store, shards):
        with pytest.raises(WrongDatabaseShard):
            await store.create_playlist(GUILD_0, 'misrouted')
        assert await shards[0].list_playlists(GUILD_0) == []
        assert await shards[1].list_playlists(GUILD_0) == []
