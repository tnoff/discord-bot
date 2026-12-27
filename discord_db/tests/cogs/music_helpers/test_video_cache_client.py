import asyncio
from functools import partial
from tempfile import TemporaryDirectory

import pytest
from sqlalchemy import asc, select
from sqlalchemy.sql.functions import count as sql_count

from discord_core.interfaces.database_protocols import VideoCacheStore
from discord_core.types.video_cache import VideoCacheEntry

from discord_db.cogs.music_helpers.video_cache_client import VideoCacheClient
from discord_db.database import VideoCache, VideoCacheGuild, VideoCacheLink

from testing.tracing_support import record_spans
from testing.helpers import fake_source_dict, fake_media_download, generate_fake_context
from testing.db_helpers import async_mock_session
from testing.db_helpers import fake_engine  #pylint:disable=unused-import


@pytest.mark.asyncio
async def test_iterate_file_new_and_iterate(fake_engine):  #pylint:disable=redefined-outer-name
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
        with fake_media_download(tmp_dir, fake_context=fake_context) as s:
            await x.iterate_file(s)
            await x.iterate_file(s)
            async with async_mock_session(fake_engine) as session:
                assert (await session.execute(select(sql_count()).select_from(VideoCache))).scalar() == 1
                query = (await session.execute(select(VideoCache))).scalars().first()
                assert query.count == 2

@pytest.mark.asyncio
async def test_webpage_get_source(fake_engine):  #pylint:disable=redefined-outer-name
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
        with fake_media_download(tmp_dir, fake_context=fake_context, is_direct_search=True) as s:
            await x.iterate_file(s)
            result = await x.get_webpage_url_item(s.media_request)
            assert result.file_path
            assert result.webpage_url == s.media_request.search_result.resolved_search_string

@pytest.mark.asyncio
async def test_webpage_get_source_non_existing(fake_engine):  #pylint:disable=redefined-outer-name
    fake_context = generate_fake_context()
    x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
    sd = fake_source_dict(fake_context, is_direct_search=True)
    result = await x.get_webpage_url_item(sd)
    assert result is None

@pytest.mark.asyncio
async def test_iterate_file_stores_file_size(fake_engine):  #pylint:disable=redefined-outer-name
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
        with fake_media_download(tmp_dir, fake_context=fake_context) as s:
            s.file_size_bytes = 12345
            await x.iterate_file(s)
            async with async_mock_session(fake_engine) as session:
                query = (await session.execute(select(VideoCache))).scalars().first()
                assert query.file_size_bytes == 12345

@pytest.mark.asyncio
async def test_cache_hit_propagates_file_size(fake_engine):  #pylint:disable=redefined-outer-name
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
        with fake_media_download(tmp_dir, fake_context=fake_context, is_direct_search=True) as s:
            s.file_size_bytes = 99999
            await x.iterate_file(s)
            result = await x.get_webpage_url_item(s.media_request)
            assert result.file_size_bytes == 99999

@pytest.mark.asyncio
async def test_ready_remove_size_limit(fake_engine):  #pylint:disable=redefined-outer-name
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        # size limit: 300 bytes; two files at 200 bytes each => oldest must be evicted
        x = VideoCacheClient(100, partial(async_mock_session, fake_engine), max_cache_size_bytes=300)
        with fake_media_download(tmp_dir, fake_context=fake_context) as s:
            with fake_media_download(tmp_dir, fake_context=fake_context) as t:
                s.file_size_bytes = 200
                t.file_size_bytes = 200
                await x.iterate_file(s)
                await x.iterate_file(t)
                await x.ready_remove()
                async with async_mock_session(fake_engine) as session:
                    flagged = (await session.execute(select(sql_count()).select_from(VideoCache).where(VideoCache.ready_for_deletion.is_(True)))).scalar()
                    assert flagged == 1

@pytest.mark.asyncio
async def test_ready_remove_count_and_size_combined(fake_engine):  #pylint:disable=redefined-outer-name
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        # count limit 2, size limit 500 bytes; three files at 200 bytes each
        # count eviction removes 1 (oldest) → 1 flagged
        # size eviction: excludes already-flagged entry; sees 2 unflagged at 200 bytes = 400 <= 500 → no extra flags
        # Without the exclusion, total would be 600 > 500 and size would flag a second entry
        x = VideoCacheClient(2, partial(async_mock_session, fake_engine), max_cache_size_bytes=500)
        with fake_media_download(tmp_dir, fake_context=fake_context) as a:
            with fake_media_download(tmp_dir, fake_context=fake_context) as b:
                with fake_media_download(tmp_dir, fake_context=fake_context) as c:
                    a.file_size_bytes = 200
                    b.file_size_bytes = 200
                    c.file_size_bytes = 200
                    await x.iterate_file(a)
                    await x.iterate_file(b)
                    await x.iterate_file(c)
                    await x.ready_remove()
                    async with async_mock_session(fake_engine) as session:
                        flagged = (await session.execute(select(sql_count()).select_from(VideoCache).where(VideoCache.ready_for_deletion.is_(True)))).scalar()
                        assert flagged == 1

@pytest.mark.asyncio
async def test_ready_remove_evict_all_flags_every_entry(fake_engine):  #pylint:disable=redefined-outer-name
    '''evict_all flags every row even when the count and size limits are not exceeded.'''
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(100, partial(async_mock_session, fake_engine), max_cache_size_bytes=10_000)
        with fake_media_download(tmp_dir, fake_context=fake_context) as a:
            with fake_media_download(tmp_dir, fake_context=fake_context) as b:
                await x.iterate_file(a)
                await x.iterate_file(b)
                await x.ready_remove()
                assert not await x.get_deletable_entries()
                assert await x.ready_remove(evict_all=True) is True
                assert len(await x.get_deletable_entries()) == 2

@pytest.mark.asyncio
async def test_storage_type_mismatch_iterate_updates_path(fake_engine):  #pylint:disable=redefined-outer-name
    '''iterate_file with a different storage_type updates base_path and storage_type in-place.'''
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        mr = fake_source_dict(fake_context, is_direct_search=True)
        # Insert with 'local' storage type
        x_local = VideoCacheClient(10, partial(async_mock_session, fake_engine), storage_type='local')
        with fake_media_download(tmp_dir, media_request=mr) as s:
            await x_local.iterate_file(s)
            async with async_mock_session(fake_engine) as session:
                entry = (await session.execute(select(VideoCache))).scalars().first()
                assert entry.storage_type == 'local'
                old_path = entry.base_path

            # Re-iterate the same URL with 's3' storage type and a new file path
            x_s3 = VideoCacheClient(10, partial(async_mock_session, fake_engine), storage_type='s3')
            with fake_media_download(tmp_dir, media_request=mr) as t:
                await x_s3.iterate_file(t)
                async with async_mock_session(fake_engine) as session:
                    assert (await session.execute(select(sql_count()).select_from(VideoCache))).scalar() == 1
                    entry = (await session.execute(select(VideoCache))).scalars().first()
                    assert entry.storage_type == 's3'
                    assert entry.base_path == str(t.file_path)
                    assert entry.base_path != old_path
                    assert entry.ready_for_deletion is False


@pytest.mark.asyncio
async def test_storage_type_mismatch_get_returns_none(fake_engine):  #pylint:disable=redefined-outer-name
    '''get_webpage_url_item returns None and flags entry when storage_type doesn't match.'''
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x_local = VideoCacheClient(10, partial(async_mock_session, fake_engine), storage_type='local')
        with fake_media_download(tmp_dir, fake_context=fake_context, is_direct_search=True) as s:
            await x_local.iterate_file(s)
            # Now query as if we switched to s3 mode
            x_s3 = VideoCacheClient(10, partial(async_mock_session, fake_engine), storage_type='s3')
            result = await x_s3.get_webpage_url_item(s.media_request)
            assert result is None
            async with async_mock_session(fake_engine) as session:
                entry = (await session.execute(select(VideoCache))).scalars().first()
                assert entry.ready_for_deletion is True


@pytest.mark.asyncio
async def test_remove(fake_engine):  #pylint:disable=redefined-outer-name
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(1, partial(async_mock_session, fake_engine))
        with fake_media_download(tmp_dir, fake_context=fake_context) as s:
            with fake_media_download(tmp_dir, fake_context=fake_context) as t2:
                await x.iterate_file(s)
                await x.iterate_file(t2)
                await x.ready_remove()

                async with async_mock_session(fake_engine) as session:
                    assert (await session.execute(select(sql_count()).select_from(VideoCache))).scalar() == 2
                    query = (await session.execute(
                        select(VideoCache).order_by(asc(VideoCache.last_iterated_at))
                    )).scalars().first()
                    assert query.ready_for_deletion is True

                    await x.remove_video_cache([query.id])
                    assert (await session.execute(select(sql_count()).select_from(VideoCache))).scalar() == 1


@pytest.mark.asyncio
async def test_remove_by_object_key(fake_engine):  #pylint:disable=redefined-outer-name
    '''A caller that knows only a bad object's key drops that row and no other.'''
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(1, partial(async_mock_session, fake_engine))
        with fake_media_download(tmp_dir, fake_context=fake_context) as s:
            with fake_media_download(tmp_dir, fake_context=fake_context) as t2:
                await x.iterate_file(s)
                await x.iterate_file(t2)

                async with async_mock_session(fake_engine) as session:
                    assert (await session.execute(select(sql_count()).select_from(VideoCache))).scalar() == 2
                    assert await x.remove_video_cache([], base_paths=[str(s.file_path), 'cache/not-there.pcm']) is True
                    remaining = (await session.execute(select(VideoCache))).scalars().all()
                    assert [row.base_path for row in remaining] == [str(t2.file_path)]


@pytest.mark.asyncio
async def test_get_cache_count(fake_engine):  #pylint:disable=redefined-outer-name
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
        assert await x.get_cache_count() == 0
        with fake_media_download(tmp_dir, fake_context=fake_context) as s:
            await x.iterate_file(s)
            assert await x.get_cache_count() == 1


@pytest.mark.asyncio
async def test_get_deletable_entries_returns_detached_entries(fake_engine):  #pylint:disable=redefined-outer-name
    '''The entries outlive the session that loaded them.

    Reading base_path after the session generator closes is what cache_cleanup
    does -- it holds the list across a delete_file loop.  On live ORM rows that
    is a DetachedInstanceError waiting on lazy-load timing; the assertion here
    is that the values are already materialized.
    '''
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(1, partial(async_mock_session, fake_engine))
        with fake_media_download(tmp_dir, fake_context=fake_context) as s:
            s.file_size_bytes = 4096
            await x.iterate_file(s)
        async with async_mock_session(fake_engine) as session:
            row = (await session.execute(select(VideoCache))).scalars().first()
            row.ready_for_deletion = True
            await session.commit()
            row_id = row.id

        entries = await x.get_deletable_entries()

        assert [e.id for e in entries] == [row_id]
        entry = entries[0]
        assert isinstance(entry, VideoCacheEntry)
        assert entry.video_url == s.webpage_url
        assert entry.base_path
        assert entry.file_size_bytes == 4096
        assert entry.ready_for_deletion is True
        # Round-trips as JSON, which the ORM row it replaced does not.
        assert VideoCacheEntry.model_validate(entry.model_dump(mode='json')) == entry


@pytest.mark.asyncio
async def test_get_deletable_entries_empty_when_nothing_flagged(fake_engine):  #pylint:disable=redefined-outer-name
    '''Nothing flagged is an empty list, not an error.'''
    x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
    assert await x.get_deletable_entries() == []


def test_video_cache_client_satisfies_the_store_protocol():
    '''VideoCacheClient is the in-memory VideoCacheStore.

    runtime_checkable only checks method names, so this catches a rename or a
    dropped method -- the failure mode when the Protocol and its only
    implementation drift while the HTTP sibling does not exist yet to notice.
    '''
    assert isinstance(VideoCacheClient(10, partial(async_mock_session, None)), VideoCacheStore)


def _for_guild(download, guild_id):
    '''The same download, requested from another guild.'''
    download.media_request = download.media_request.model_copy(update={'guild_id': guild_id})
    return download


@pytest.mark.asyncio
async def test_iterate_file_links_each_guild_to_one_shared_row(fake_engine):  #pylint:disable=redefined-outer-name
    '''Two guilds playing the same video share the row and each get their own link.'''
    with TemporaryDirectory() as tmp_dir:
        x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
        with fake_media_download(tmp_dir, fake_context=generate_fake_context(), is_direct_search=True) as s:
            await x.iterate_file(_for_guild(s, 1))
            await x.iterate_file(_for_guild(s, 2))
            await x.iterate_file(_for_guild(s, 2))
            async with async_mock_session(fake_engine) as session:
                assert (await session.execute(select(sql_count()).select_from(VideoCache))).scalar() == 1
                links = (await session.execute(select(VideoCacheGuild).order_by(VideoCacheGuild.guild_id))).scalars().all()
                assert [(link.guild_id, link.count) for link in links] == [(1, 1), (2, 2)]


@pytest.mark.asyncio
async def test_ready_remove_busy_guild_does_not_evict_another_guilds_entries(fake_engine):  #pylint:disable=redefined-outer-name
    '''The point of per-guild limits: a guild playing past the limit only pushes out its own entries.'''
    with TemporaryDirectory() as tmp_dir:
        x = VideoCacheClient(2, partial(async_mock_session, fake_engine))
        context = generate_fake_context()
        with fake_media_download(tmp_dir, fake_context=context) as quiet:
            await x.iterate_file(_for_guild(quiet, 2))
            for _ in range(4):
                with fake_media_download(tmp_dir, fake_context=context) as busy:
                    await x.iterate_file(_for_guild(busy, 1))
            await x.ready_remove()
            flagged = {entry.video_url for entry in await x.get_deletable_entries()}
            assert len(flagged) == 2
            assert quiet.webpage_url not in flagged


@pytest.mark.asyncio
async def test_ready_remove_keeps_a_row_another_guild_still_uses(fake_engine):  #pylint:disable=redefined-outer-name
    '''A guild evicting a shared video drops its link, not the object the other guild still has.'''
    with TemporaryDirectory() as tmp_dir:
        x = VideoCacheClient(1, partial(async_mock_session, fake_engine))
        context = generate_fake_context()
        with fake_media_download(tmp_dir, fake_context=context) as shared:
            with fake_media_download(tmp_dir, fake_context=context) as newer:
                await x.iterate_file(_for_guild(shared, 1))
                await x.iterate_file(_for_guild(shared, 2))
                await x.iterate_file(_for_guild(newer, 1))
                await x.ready_remove()
                assert await x.get_deletable_entries() == []
                async with async_mock_session(fake_engine) as session:
                    guilds = (await session.execute(select(VideoCacheGuild.guild_id))).scalars().all()
                    assert sorted(guilds) == [1, 2]


@pytest.mark.asyncio
async def test_remove_video_cache_drops_the_links(fake_engine):  #pylint:disable=redefined-outer-name
    '''Removing rows by id or by object key leaves no orphaned links behind.'''
    with TemporaryDirectory() as tmp_dir:
        x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
        context = generate_fake_context()
        with fake_media_download(tmp_dir, fake_context=context) as a:
            with fake_media_download(tmp_dir, fake_context=context) as b:
                await x.iterate_file(a)
                await x.iterate_file(b)
                await x.remove_video_cache([], base_paths=[str(a.file_path)])
                async with async_mock_session(fake_engine) as session:
                    row = (await session.execute(select(VideoCache))).scalars().first()
                    await x.remove_video_cache([row.id])
                    assert not (await session.execute(select(VideoCacheGuild))).scalars().all()


@pytest.mark.asyncio
async def test_ready_remove_span_says_what_the_pass_did(fake_engine, mocker):  #pylint:disable=redefined-outer-name
    '''One guild over its limit shows as one guild over, with the links it dropped and the rows that freed.'''
    exporter = record_spans(mocker)
    with TemporaryDirectory() as tmp_dir:
        x = VideoCacheClient(1, partial(async_mock_session, fake_engine))
        context = generate_fake_context()
        with fake_media_download(tmp_dir, fake_context=context) as quiet:
            await x.iterate_file(_for_guild(quiet, 2))
            for _ in range(3):
                with fake_media_download(tmp_dir, fake_context=context) as busy:
                    await x.iterate_file(_for_guild(busy, 1))
            await x.ready_remove()
    span = next(s for s in exporter.get_finished_spans() if s.name == 'db.video_cache.ready_remove')
    assert span.attributes['db.video_cache.guilds'] == 2
    assert span.attributes['db.video_cache.guilds_over_limit'] == 1
    assert span.attributes['db.video_cache.links_dropped'] == 2
    assert span.attributes['db.video_cache.rows_flagged'] == 2
    assert span.attributes['db.video_cache.legacy_rows_flagged'] == 0
    assert span.attributes['db.video_cache.evict_all'] is False


@pytest.mark.asyncio
async def test_the_same_file_iterated_at_once_is_one_row_and_every_use_is_counted(fake_engine):  #pylint:disable=redefined-outer-name
    '''Ten downloads of one video finishing together make one cache row, counted ten times, linked to its guild once.'''
    with TemporaryDirectory() as tmp_dir:
        fake_context = generate_fake_context()
        x = VideoCacheClient(10, partial(async_mock_session, fake_engine))
        with fake_media_download(tmp_dir, fake_context=fake_context) as s:
            await asyncio.gather(*(x.iterate_file(s) for _ in range(10)))
        async with async_mock_session(fake_engine) as session:
            (row,) = (await session.execute(select(VideoCache))).scalars().all()
            links = (await session.execute(select(VideoCacheGuild))).scalars().all()
        assert row.count == 10
        assert [link.count for link in links] == [10]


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
