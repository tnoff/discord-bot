from functools import partial

import pytest
from sqlalchemy import asc, select

from discord_db.cogs.music_helpers.video_cache_client import VideoCacheClient
from discord_db.database import VideoCacheLink

from testing.tracing_support import record_spans
from testing.db_helpers import async_mock_session
from testing.db_helpers import fake_engine  #pylint:disable=unused-import


def test_video_cache_client_satisfies_the_store_protocol():
    '''VideoCacheClient is the in-process VideoCacheStore: it has every link method the broker calls.

    Checked by name rather than by isinstance against the Protocol, which the core this pod is pinned to may still
    spell with the catalog methods this client no longer has.
    '''
    store = VideoCacheClient(10, partial(async_mock_session, None))
    assert all(callable(getattr(store, name)) for name in ('touch_link', 'evict_links', 'links_exist', 'remove_links'))


async def _links(fake_engine, guild_id=None):  #pylint:disable=redefined-outer-name
    '''(guild, key, size, count) of every link, oldest first.'''
    async with async_mock_session(fake_engine) as session:
        query = select(VideoCacheLink).order_by(asc(VideoCacheLink.id))
        if guild_id is not None:
            query = query.where(VideoCacheLink.guild_id == guild_id)
        return [(link.guild_id, link.cache_key, link.size_bytes, link.count)
                for link in (await session.execute(query)).scalars().all()]


@pytest.mark.asyncio
async def test_touch_link_creates_then_bumps(fake_engine):  #pylint:disable=redefined-outer-name
    '''A first use makes the link, a second counts on it, and a later size replaces the earlier one.'''
    x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
    assert await x.touch_link(1, 'cache/a/a.mp3', size_bytes=10) is True
    assert await x.touch_link(1, 'cache/a/a.mp3') is True
    assert await _links(fake_engine) == [(1, 'cache/a/a.mp3', 10, 2)]
    await x.touch_link(1, 'cache/a/a.mp3', size_bytes=20)
    assert await _links(fake_engine) == [(1, 'cache/a/a.mp3', 20, 3)]


@pytest.mark.asyncio
async def test_two_guilds_link_the_same_object_separately(fake_engine):  #pylint:disable=redefined-outer-name
    '''One object, one link per guild; each is charged to its own guild.'''
    x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
    await x.touch_link(1, 'cache/a/a.mp3', size_bytes=10)
    await x.touch_link(2, 'cache/a/a.mp3', size_bytes=10)
    assert len(await _links(fake_engine)) == 2


@pytest.mark.asyncio
async def test_evict_links_count_limit_is_per_guild(fake_engine):  #pylint:disable=redefined-outer-name
    '''A guild over its count drops its own oldest link; another guild's links are untouched.'''
    x = VideoCacheClient(2, partial(async_mock_session, fake_engine))
    for key in ('cache/1/a.mp3', 'cache/2/a.mp3', 'cache/3/a.mp3'):
        await x.touch_link(1, key, size_bytes=1)
    await x.touch_link(2, 'cache/9/a.mp3', size_bytes=1)
    assert await x.evict_links() == ['cache/1/a.mp3']
    assert [link[1] for link in await _links(fake_engine, 1)] == ['cache/2/a.mp3', 'cache/3/a.mp3']
    assert len(await _links(fake_engine, 2)) == 1
    assert not await x.evict_links()


@pytest.mark.asyncio
async def test_evict_links_size_limit_reads_the_size_off_the_link(fake_engine):  #pylint:disable=redefined-outer-name
    '''Two links of 200 bytes against a 300 byte limit: the oldest goes, with no listing of the bucket.'''
    x = VideoCacheClient(100, partial(async_mock_session, fake_engine), max_cache_size_bytes=300)
    await x.touch_link(1, 'cache/1/a.mp3', size_bytes=200)
    await x.touch_link(1, 'cache/2/a.mp3', size_bytes=200)
    assert await x.evict_links() == ['cache/1/a.mp3']


@pytest.mark.asyncio
async def test_evict_links_reports_a_key_once_when_two_guilds_drop_it(fake_engine):  #pylint:disable=redefined-outer-name
    '''The caller deletes an object once, so a key two guilds both let go comes back once.'''
    x = VideoCacheClient(1, partial(async_mock_session, fake_engine))
    for guild in (1, 2):
        await x.touch_link(guild, 'cache/old/a.mp3', size_bytes=1)
        await x.touch_link(guild, 'cache/new/a.mp3', size_bytes=1)
    assert await x.evict_links() == ['cache/old/a.mp3']


@pytest.mark.asyncio
async def test_evict_links_all_drops_every_link(fake_engine):  #pylint:disable=redefined-outer-name
    '''evict_all ignores the limits and names every key once.'''
    x = VideoCacheClient(100, partial(async_mock_session, fake_engine))
    await x.touch_link(1, 'cache/a/a.mp3')
    await x.touch_link(2, 'cache/a/a.mp3')
    await x.touch_link(2, 'cache/b/a.mp3')
    assert sorted(await x.evict_links(evict_all=True)) == ['cache/a/a.mp3', 'cache/b/a.mp3']
    assert not await _links(fake_engine)


@pytest.mark.asyncio
async def test_links_exist_names_the_keys_still_linked(fake_engine):  #pylint:disable=redefined-outer-name
    '''Whichever guild holds the link; a key no link names, and an empty ask, answer nothing.'''
    x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
    await x.touch_link(1, 'cache/a/a.mp3')
    await x.touch_link(2, 'cache/a/a.mp3')
    assert await x.links_exist(['cache/a/a.mp3', 'cache/b/a.mp3']) == ['cache/a/a.mp3']
    assert await x.links_exist([]) == []


@pytest.mark.asyncio
async def test_remove_links_drops_every_guilds_link_to_the_keys(fake_engine):  #pylint:disable=redefined-outer-name
    '''For an object found corrupt: every link to it goes, the count says how many, others stay.'''
    x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
    await x.touch_link(1, 'cache/a/a.mp3')
    await x.touch_link(2, 'cache/a/a.mp3')
    await x.touch_link(1, 'cache/b/a.mp3')
    assert await x.remove_links(['cache/a/a.mp3']) == 2
    assert [link[1] for link in await _links(fake_engine)] == ['cache/b/a.mp3']
    assert await x.remove_links([]) == 0


@pytest.mark.asyncio
async def test_the_link_methods_each_open_a_span(fake_engine, mocker):  #pylint:disable=redefined-outer-name
    '''The pod's telemetry manifest lists these spans, so each store call has to open its own.'''
    exporter = record_spans(mocker)
    x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
    await x.touch_link(1, 'cache/a/a.mp3')
    await x.evict_links()
    await x.evict_links(evict_all=True)
    await x.remove_links(['cache/a/a.mp3'])
    names = {span.name for span in exporter.get_finished_spans()}
    assert {'db.video_cache.touch_link', 'db.video_cache.evict_links', 'db.video_cache.remove_links'} <= names
