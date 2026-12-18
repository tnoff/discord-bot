from datetime import datetime, timezone, timedelta

import pytest
from sqlalchemy import select

from discord_db.cogs.music_helpers.database_functions import (
    video_cache_evict_guild,
    video_cache_mark_legacy_deletion,
    video_cache_mark_unlinked,
    delete_video_cache,
)
from discord_db.database import VideoCache, VideoCacheGuild, Playlist, PlaylistItem

from testing.db_helpers import fake_engine, async_mock_session  #pylint:disable=unused-import


async def _make_cache_entry(session, file_size_bytes, offset_seconds=0):
    now = datetime.now(timezone.utc)
    entry = VideoCache(
        video_id='vid',
        video_url=f'https://example.com/{offset_seconds}',
        title='t',
        uploader='u',
        duration=120,
        extractor='youtube',
        last_iterated_at=datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=offset_seconds),
        created_at=now,
        base_path='/tmp/x',
        count=1,
        ready_for_deletion=False,
        file_size_bytes=file_size_bytes,
    )
    session.add(entry)
    await session.commit()
    return entry


async def _link(session, entry, guild_id, offset_seconds=0):
    session.add(VideoCacheGuild(video_cache_id=entry.id, guild_id=guild_id, count=1,
                                created_at=entry.created_at,
                                last_iterated_at=datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=offset_seconds)))
    await session.commit()


@pytest.mark.asyncio
async def test_video_cache_evict_guild_for_size(fake_engine):  #pylint:disable=redefined-outer-name
    '''A guild over its size budget loses its oldest links until it fits'''
    async with async_mock_session(fake_engine) as session:
        for offset, size in enumerate((200, 300, 400)):
            await _link(session, await _make_cache_entry(session, size, offset_seconds=offset), 1, offset)

        # 900 bytes against a 400 budget: drop 200 -> 700, drop 300 -> 400, stop
        dropped = await video_cache_evict_guild(session, 1, 100, 400)

        assert len(dropped) == 2
        kept = (await session.execute(select(VideoCacheGuild))).scalars().all()
        assert len(kept) == 1


@pytest.mark.asyncio
async def test_video_cache_evict_guild_leaves_other_guilds_alone(fake_engine):  #pylint:disable=redefined-outer-name
    '''One guild going over its limit never costs another guild a link'''
    async with async_mock_session(fake_engine) as session:
        busy = [await _make_cache_entry(session, 10, offset_seconds=i) for i in range(3)]
        quiet = await _make_cache_entry(session, 10, offset_seconds=99)
        for i, entry in enumerate(busy):
            await _link(session, entry, 1, i)
        await _link(session, quiet, 2, 99)

        await video_cache_evict_guild(session, 1, 1, None)

        guild_two = (await session.execute(select(VideoCacheGuild).where(VideoCacheGuild.guild_id == 2))).scalars().all()
        guild_one = (await session.execute(select(VideoCacheGuild).where(VideoCacheGuild.guild_id == 1))).scalars().all()
        assert len(guild_two) == 1
        assert len(guild_one) == 1


@pytest.mark.asyncio
async def test_video_cache_mark_unlinked_flags_only_rows_nobody_links(fake_engine):  #pylint:disable=redefined-outer-name
    '''A row another guild still links to is kept; one with no link left is flagged'''
    async with async_mock_session(fake_engine) as session:
        shared = await _make_cache_entry(session, 10, offset_seconds=0)
        solo = await _make_cache_entry(session, 10, offset_seconds=1)
        await _link(session, shared, 2)
        shared_id, solo_id = shared.id, solo.id

        assert await video_cache_mark_unlinked(session, [shared_id, solo_id]) == 1
        assert await video_cache_mark_unlinked(session, []) == 0

        flagged = (await session.execute(select(VideoCache.id).where(VideoCache.ready_for_deletion.is_(True)))).scalars().all()
        assert flagged == [solo_id]


@pytest.mark.asyncio
async def test_video_cache_mark_legacy_deletion_ignores_linked_rows(fake_engine):  #pylint:disable=redefined-outer-name
    '''Rows from before links existed age out by the old global limits; linked rows are not touched'''
    async with async_mock_session(fake_engine) as session:
        old = await _make_cache_entry(session, 200, offset_seconds=0)
        await _make_cache_entry(session, 200, offset_seconds=1)
        linked = await _make_cache_entry(session, 200, offset_seconds=2)
        await _link(session, linked, 1)
        old_id = old.id

        assert await video_cache_mark_legacy_deletion(session, 1, None) == 1
        flagged = (await session.execute(select(VideoCache.id).where(VideoCache.ready_for_deletion.is_(True)))).scalars().all()
        assert flagged == [old_id]

        await video_cache_mark_legacy_deletion(session, 10, 100)
        flagged = (await session.execute(select(VideoCache.id).where(VideoCache.ready_for_deletion.is_(True)))).scalars().all()
        assert len(flagged) == 2


async def _make_video_cache(session, url='https://example.com/video', ready_for_deletion=False,
                      file_size_bytes=1000):
    now = datetime.now(timezone.utc)
    item = VideoCache(
        video_id='abc', video_url=url, title='Test', uploader='uploader',
        duration=60, extractor='youtube', last_iterated_at=now, created_at=now,
        count=1, ready_for_deletion=ready_for_deletion, file_size_bytes=file_size_bytes,
        base_path='/tmp/test.mp4',
    )
    session.add(item)
    await session.commit()
    return item


# ---------------------------------------------------------------------------
# VideoCache functions
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_delete_video_cache_returns_false_when_not_found(fake_engine):  #pylint:disable=redefined-outer-name
    '''delete_video_cache returns False when the id does not exist'''
    async with async_mock_session(fake_engine) as session:
        result = await delete_video_cache(session, 99999)

    assert result is False


# ---------------------------------------------------------------------------
# Playlist functions
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_playlist_rows_get_a_created_at_without_being_given_one(fake_engine):  #pylint:disable=redefined-outer-name
    '''Inserting a Playlist or PlaylistItem stamps created_at.

    No construction site ever passed it and the column carried no default, so
    every row in both tables had NULL here -- which is what made every
    `ORDER BY created_at` over them return heap order.
    '''
    async with async_mock_session(fake_engine) as session:
        playlist = Playlist(name='stamped', server_id=1, is_history=False)
        session.add(playlist)
        await session.commit()
        item = PlaylistItem(title='t', video_url='u', uploader='up', playlist_id=playlist.id)
        session.add(item)
        await session.commit()

    async with async_mock_session(fake_engine) as session:
        stored_playlist = (await session.execute(select(Playlist))).scalars().first()
        stored_item = (await session.execute(select(PlaylistItem))).scalars().first()
    assert stored_playlist.created_at is not None
    assert stored_item.created_at is not None


@pytest.mark.asyncio
async def test_delete_video_cache_drops_its_guild_links(fake_engine):  #pylint:disable=redefined-outer-name
    '''Deleting a row takes its links with it, SQLite or not'''
    async with async_mock_session(fake_engine) as session:
        entry = await _make_video_cache(session)
        await _link(session, entry, 1)
        assert await delete_video_cache(session, entry.id) is True
        assert not (await session.execute(select(VideoCacheGuild))).scalars().all()
