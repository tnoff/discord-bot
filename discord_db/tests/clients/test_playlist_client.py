import asyncio
from datetime import datetime, timedelta, timezone
from functools import partial

import pytest
from sqlalchemy import select
from sqlalchemy.sql.functions import count as sql_count

from discord_core.interfaces.database_protocols import DbPlaylistStore
from discord_core.types.playlist import (
    PlaylistEntry,
    PlaylistItemAddStatus,
    PlaylistItemEntry,
    PlaylistItemWrite,
)

from discord_db.clients.playlist_client import PlaylistClient
from discord_db.database import Playlist, PlaylistItem

from testing.db_helpers import fake_engine  #pylint:disable=unused-import
from testing.db_helpers import async_mock_session

GUILD_ID = 555
MAX_SIZE = 4


def build_store(fake_engine) -> PlaylistClient:  #pylint:disable=redefined-outer-name
    '''
    Build a PlaylistClient over the test engine.

    fake_engine : Async engine fixture, schema created and truncated
    '''
    return PlaylistClient(partial(async_mock_session, fake_engine))


def writes(*urls):
    '''
    Build item writes for a list of urls.

    urls : Video urls, used as the title too
    '''
    return [PlaylistItemWrite(video_url=url, title=url.upper(), uploader='up') for url in urls]


@pytest.mark.asyncio
async def test_playlist_client_satisfies_the_store_protocol(fake_engine):  #pylint:disable=redefined-outer-name
    '''PlaylistClient is a structural DbPlaylistStore'''
    assert isinstance(build_store(fake_engine), DbPlaylistStore)


@pytest.mark.asyncio
async def test_create_and_get_playlist_round_trip(fake_engine):  #pylint:disable=redefined-outer-name
    '''A created playlist is findable by id and by name, and survives serialisation'''
    store = build_store(fake_engine)
    created = await store.create_playlist(GUILD_ID, 'mixtape')

    assert isinstance(created, PlaylistEntry)
    assert created.name == 'mixtape'
    assert created.is_history is False
    assert created.created_at is not None, 'created_at should be stamped by the model default'

    assert await store.get_playlist(created.id, guild_id=GUILD_ID) == created
    assert await store.get_playlist_by_name(GUILD_ID, 'mixtape') == created
    assert PlaylistEntry.model_validate(created.model_dump(mode='json')) == created


@pytest.mark.asyncio
async def test_missing_playlists_are_none_not_errors(fake_engine):  #pylint:disable=redefined-outer-name
    '''No such playlist is an answer'''
    store = build_store(fake_engine)
    assert await store.get_playlist(9999, guild_id=GUILD_ID) is None
    assert await store.get_playlist_by_name(GUILD_ID, 'nope') is None
    assert await store.get_history_playlist(GUILD_ID) is None
    assert await store.count_playlists(GUILD_ID) == 0


@pytest.mark.asyncio
async def test_list_playlists_is_newest_first_and_excludes_history(fake_engine):  #pylint:disable=redefined-outer-name
    '''List order is the public index users type, and history is not in it.

    Newest first is what servers have always seen. Unlike `playlist_item`,
    whose `created_at` really was NULL on every row, every production
    `playlist` row already carried a distinct timestamp -- so this DESC has
    been in effect the whole time. Shipping `asc` on the assumption that the
    two tables matched reversed the numbering for every guild with more than
    one playlist. The order is a promise, and this is where it is written down.
    '''
    store = build_store(fake_engine)
    for name in ('first', 'second', 'third'):
        await store.create_playlist(GUILD_ID, name)
    await store.ensure_history_playlist(GUILD_ID)

    listed = await store.list_playlists(GUILD_ID)

    assert [entry.name for entry in listed] == ['third', 'second', 'first']
    assert await store.count_playlists(GUILD_ID) == 3


@pytest.mark.asyncio
async def test_list_playlists_is_deterministic_when_created_at_ties(fake_engine):  #pylint:disable=redefined-outer-name
    '''Rows sharing a timestamp still come back in a defined order.

    Without the id tiebreak a tie is heap order, and heap order moves as rows
    are deleted and reinserted.
    '''
    shared = datetime(2024, 6, 1, tzinfo=timezone.utc)
    async with async_mock_session(fake_engine) as session:
        for name in ('alpha', 'beta', 'gamma'):
            session.add(Playlist(name=name, server_id=GUILD_ID, is_history=False, created_at=shared))
        await session.commit()

    listed = await build_store(fake_engine).list_playlists(GUILD_ID)
    assert [entry.name for entry in listed] == ['gamma', 'beta', 'alpha']


@pytest.mark.asyncio
async def test_ensure_history_playlist_is_idempotent(fake_engine):  #pylint:disable=redefined-outer-name
    '''Calling it twice returns the same row rather than creating a second.

    Get-or-create is one call precisely so two players starting at once cannot
    both decide to create, which the table's unique constraint would turn into
    an error on a path with nowhere to report one.
    '''
    store = build_store(fake_engine)
    first = await store.ensure_history_playlist(GUILD_ID)
    second = await store.ensure_history_playlist(GUILD_ID)

    assert first == second
    async with async_mock_session(fake_engine) as session:
        count = (await session.execute(
            select(sql_count()).select_from(Playlist)
            .where(Playlist.is_history == True))).scalar()  # noqa: E712  pylint:disable=singleton-comparison
    assert count == 1
    history = await store.get_history_playlist(GUILD_ID)
    assert history.id == first


@pytest.mark.asyncio
async def test_add_items_reports_added_duplicate_and_full_in_order(fake_engine):  #pylint:disable=redefined-outer-name
    '''One outcome per item attempted, with the reason.

    The three loops that add items each say something different for each
    outcome, and one of them stops the merge from deleting its source. A
    boolean per item could not carry that.
    '''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'mixtape')

    first = await store.add_items(playlist.id, writes('a', 'b'), MAX_SIZE, guild_id=GUILD_ID)
    assert [outcome.status for outcome in first] == [
        PlaylistItemAddStatus.ADDED, PlaylistItemAddStatus.ADDED]
    assert all(outcome.item_id is not None for outcome in first)

    second = await store.add_items(playlist.id, writes('a', 'c'), MAX_SIZE, guild_id=GUILD_ID)
    assert [outcome.status for outcome in second] == [
        PlaylistItemAddStatus.DUPLICATE, PlaylistItemAddStatus.ADDED]
    assert second[0].item_id is None


@pytest.mark.asyncio
async def test_add_items_stops_at_the_ceiling_and_reports_nothing_after(fake_engine):  #pylint:disable=redefined-outer-name
    '''A full playlist ends the batch, and later items are not attempted.

    Matching the loops this replaced: they broke or returned at the first
    PlaylistMaxLength and said nothing about the rest.
    '''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'small')

    outcomes = await store.add_items(playlist.id, writes('a', 'b', 'c', 'd'), 2, guild_id=GUILD_ID)

    assert [outcome.status for outcome in outcomes] == [
        PlaylistItemAddStatus.ADDED, PlaylistItemAddStatus.ADDED,
        PlaylistItemAddStatus.PLAYLIST_FULL]
    assert len(outcomes) == 3, 'items after the ceiling should not be attempted'
    assert await store.get_playlist_size(playlist.id, guild_id=GUILD_ID) == 2


@pytest.mark.asyncio
async def test_add_items_truncates_to_the_column_width(fake_engine):  #pylint:disable=redefined-outer-name
    '''Over-long strings are shortened rather than rejected, as before the move'''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'long')

    await store.add_items(playlist.id, [PlaylistItemWrite(
        video_url='https://ex.com/' + 'u' * 400,
        title='t' * 400,
        uploader='p' * 400)], MAX_SIZE, guild_id=GUILD_ID)

    items = await store.list_items(playlist.id, guild_id=GUILD_ID)
    assert len(items[0].title) <= 256
    assert len(items[0].video_url) <= 256
    assert len(items[0].uploader) <= 256


@pytest.mark.asyncio
async def test_list_items_returns_entries_in_position_order(fake_engine):  #pylint:disable=redefined-outer-name
    '''Items come back detached, in the order the shown position means'''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'ordered')
    await store.add_items(playlist.id, writes('a', 'b', 'c'), MAX_SIZE, guild_id=GUILD_ID)

    items = await store.list_items(playlist.id, guild_id=GUILD_ID)

    assert [item.video_url for item in items] == ['a', 'b', 'c']
    assert all(isinstance(item, PlaylistItemEntry) for item in items)


@pytest.mark.asyncio
async def test_delete_item_by_index_returns_what_it_deleted(fake_engine):  #pylint:disable=redefined-outer-name
    '''The caller names the deleted item in its message, after the row is gone.

    The entry is built before the delete for that reason; a live row would be
    detached by the time the message is formatted.
    '''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'removable')
    await store.add_items(playlist.id, writes('a', 'b', 'c'), MAX_SIZE, guild_id=GUILD_ID)

    removed = await store.delete_item_by_index(playlist.id, 1, guild_id=GUILD_ID)

    assert removed.video_url == 'b'
    assert removed.title == 'B'
    assert [item.video_url for item in await store.list_items(playlist.id, guild_id=GUILD_ID)] == ['a', 'c']


@pytest.mark.asyncio
async def test_delete_item_by_index_out_of_range_is_none(fake_engine):  #pylint:disable=redefined-outer-name
    '''An index past the end is an answer, and deletes nothing'''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'short')
    await store.add_items(playlist.id, writes('a'), MAX_SIZE, guild_id=GUILD_ID)

    assert await store.delete_item_by_index(playlist.id, 5, guild_id=GUILD_ID) is None
    assert await store.delete_item_by_index(playlist.id, -1, guild_id=GUILD_ID) is None
    assert await store.get_playlist_size(playlist.id, guild_id=GUILD_ID) == 1


@pytest.mark.asyncio
async def test_delete_item_reports_whether_it_was_there(fake_engine):  #pylint:disable=redefined-outer-name
    '''Deleting a row that is already gone is False, not an error'''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'orphans')
    outcomes = await store.add_items(playlist.id, writes('a'), MAX_SIZE, guild_id=GUILD_ID)
    item_id = outcomes[0].item_id

    assert await store.delete_item(item_id, guild_id=GUILD_ID) is True
    assert await store.delete_item(item_id, guild_id=GUILD_ID) is False


@pytest.mark.asyncio
async def test_delete_playlist_takes_its_items(fake_engine):  #pylint:disable=redefined-outer-name
    '''Deleting a playlist leaves no orphaned items'''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'doomed')
    await store.add_items(playlist.id, writes('a', 'b'), MAX_SIZE, guild_id=GUILD_ID)

    assert await store.delete_playlist(playlist.id, guild_id=GUILD_ID) is True

    async with async_mock_session(fake_engine) as session:
        playlists = (await session.execute(select(sql_count()).select_from(Playlist))).scalar()
        items = (await session.execute(select(sql_count()).select_from(PlaylistItem))).scalar()
    assert playlists == 0
    assert items == 0


@pytest.mark.asyncio
async def test_rename_playlist_reports_a_missing_row(fake_engine):  #pylint:disable=redefined-outer-name
    '''Renaming works, and renaming nothing is False'''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'before')

    assert await store.rename_playlist(playlist.id, 'after', guild_id=GUILD_ID) is True
    assert (await store.get_playlist(playlist.id, guild_id=GUILD_ID)).name == 'after'
    assert await store.rename_playlist(9999, 'ghost', guild_id=GUILD_ID) is False


@pytest.mark.asyncio
async def test_mark_queued_persists_last_queued(fake_engine):  #pylint:disable=redefined-outer-name
    '''The queue time lands in the column `!playlist list` reads back.

    Its predecessor assigned an attribute that was not a column, so the commit
    emitted no UPDATE and this stayed NULL for the life of the feature.
    '''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'queued')

    assert await store.mark_queued(playlist.id, guild_id=GUILD_ID) is True

    stored = await store.get_playlist(playlist.id, guild_id=GUILD_ID)
    assert stored.last_queued is not None
    assert await store.mark_queued(9999, guild_id=GUILD_ID) is False


@pytest.mark.asyncio
async def test_record_history_item_evicts_the_oldest_to_make_room(fake_engine):  #pylint:disable=redefined-outer-name
    '''History stays at its ceiling by dropping the oldest, not the newest.

    Which items get dropped is what `list_items`' order decides, and until
    created_at was populated it decided nothing.
    '''
    store = build_store(fake_engine)
    playlist_id = await store.ensure_history_playlist(GUILD_ID)
    base = datetime(2024, 6, 1, tzinfo=timezone.utc)
    async with async_mock_session(fake_engine) as session:
        for offset, url in enumerate(('oldest', 'middle', 'newest')):
            session.add(PlaylistItem(title=url, video_url=url, uploader='up',
                                     playlist_id=playlist_id,
                                     created_at=base + timedelta(hours=offset)))
        await session.commit()

    assert await store.record_history_item(
        playlist_id, PlaylistItemWrite(video_url='fresh', title='Fresh'), 3, guild_id=GUILD_ID) is True

    assert [item.video_url for item in await store.list_items(playlist_id, guild_id=GUILD_ID)] == [
        'middle', 'newest', 'fresh']


@pytest.mark.asyncio
async def test_record_history_item_moves_a_repeat_to_the_end(fake_engine):  #pylint:disable=redefined-outer-name
    '''Playing a track again re-records it rather than duplicating or skipping it'''
    store = build_store(fake_engine)
    playlist_id = await store.ensure_history_playlist(GUILD_ID)
    for url in ('a', 'b'):
        await store.record_history_item(playlist_id, PlaylistItemWrite(video_url=url, title=url), 8, guild_id=GUILD_ID)

    await store.record_history_item(playlist_id, PlaylistItemWrite(video_url='a', title='a'), 8, guild_id=GUILD_ID)

    items = await store.list_items(playlist_id, guild_id=GUILD_ID)
    assert [item.video_url for item in items] == ['b', 'a']
    assert len(items) == 2, 'a repeat should not leave two rows for the same url'


@pytest.mark.asyncio
async def test_record_history_item_reports_a_missing_playlist(fake_engine):  #pylint:disable=redefined-outer-name
    '''A history playlist that no longer exists is False, not a crash.

    Reachable: the post-play queue holds an id, and the playlist can be deleted
    between the play and the write.
    '''
    store = build_store(fake_engine)
    assert await store.record_history_item(
        9999, PlaylistItemWrite(video_url='a', title='a'), 8, guild_id=GUILD_ID) is False


@pytest.mark.asyncio
async def test_adds_at_once_never_pass_the_ceiling(fake_engine):  #pylint:disable=redefined-outer-name
    '''Twenty players saving to one playlist cap at its size: the check and the insert are one turn.'''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'busy')
    outcomes = await asyncio.gather(*(store.add_items(playlist.id, writes(f'u{number}'), MAX_SIZE, guild_id=GUILD_ID)
                                      for number in range(20)))
    statuses = [outcome[0].status for outcome in outcomes]
    assert statuses.count(PlaylistItemAddStatus.ADDED) == MAX_SIZE
    assert statuses.count(PlaylistItemAddStatus.PLAYLIST_FULL) == 20 - MAX_SIZE
    assert await store.get_playlist_size(playlist.id, guild_id=GUILD_ID) == MAX_SIZE


@pytest.mark.asyncio
async def test_the_same_track_added_at_once_is_one_item_and_the_rest_are_duplicates(fake_engine):  #pylint:disable=redefined-outer-name
    '''Duplicates are reported as duplicates, not raised as a constraint error.'''
    store = build_store(fake_engine)
    playlist = await store.create_playlist(GUILD_ID, 'same')
    outcomes = await asyncio.gather(*(store.add_items(playlist.id, writes('same-url'), 50, guild_id=GUILD_ID) for _ in range(20)))
    statuses = [outcome[0].status for outcome in outcomes]
    assert statuses.count(PlaylistItemAddStatus.ADDED) == 1
    assert statuses.count(PlaylistItemAddStatus.DUPLICATE) == 19


@pytest.mark.asyncio
async def test_the_history_playlist_asked_for_at_once_is_made_once(fake_engine):  #pylint:disable=redefined-outer-name
    '''Twenty first plays in a guild share one history playlist.'''
    store = build_store(fake_engine)
    ids = await asyncio.gather(*(store.ensure_history_playlist(GUILD_ID) for _ in range(20)))
    assert len(set(ids)) == 1
    async with async_mock_session(fake_engine) as session:
        rows = (await session.execute(select(Playlist).where(Playlist.is_history == True))).scalars().all()  # noqa: E712  pylint:disable=singleton-comparison
    assert len(rows) == 1


# A row of another guild is "not there" to a call that names its own guild (the keys are by row id; a sharded db
# routes by guild). Left unnamed the call is as ever.
OTHER_GUILD = 777


async def _playlist_with_items(store, *urls):
    '''A playlist of GUILD_ID holding the urls; returns its entry and its items.'''
    playlist = await store.create_playlist(GUILD_ID, 'mixtape')
    await store.add_items(playlist.id, writes(*urls), MAX_SIZE, guild_id=GUILD_ID)
    return playlist, await store.list_items(playlist.id, guild_id=GUILD_ID)


@pytest.mark.asyncio
async def test_a_row_is_found_by_the_guild_it_belongs_to(fake_engine):  #pylint:disable=redefined-outer-name
    '''Naming the right guild changes nothing.'''
    store = build_store(fake_engine)
    playlist, items = await _playlist_with_items(store, 'a', 'b')
    assert (await store.get_playlist(playlist.id, guild_id=GUILD_ID)).id == playlist.id
    assert await store.get_playlist_size(playlist.id, guild_id=GUILD_ID) == 2
    assert [i.video_url for i in await store.list_items(playlist.id, guild_id=GUILD_ID)] == ['a', 'b']
    assert await store.rename_playlist(playlist.id, 'renamed', guild_id=GUILD_ID) is True
    assert await store.mark_queued(playlist.id, guild_id=GUILD_ID) is True
    assert await store.delete_item(items[0].id, guild_id=GUILD_ID) is True
    assert (await store.delete_item_by_index(playlist.id, 0, guild_id=GUILD_ID)).video_url == 'b'


@pytest.mark.asyncio
async def test_another_guilds_playlist_reads_as_not_there(fake_engine):  #pylint:disable=redefined-outer-name
    '''Reads of a row that belongs to another guild answer as an id that does not exist.'''
    store = build_store(fake_engine)
    playlist, _ = await _playlist_with_items(store, 'a', 'b')
    assert await store.get_playlist(playlist.id, guild_id=OTHER_GUILD) is None
    assert await store.get_playlist_size(playlist.id, guild_id=OTHER_GUILD) == 0
    assert await store.list_items(playlist.id, guild_id=OTHER_GUILD) == []
    # ...and nothing was touched: the owner still sees it all.
    assert await store.get_playlist_size(playlist.id, guild_id=GUILD_ID) == 2


@pytest.mark.asyncio
async def test_another_guilds_playlist_is_not_written(fake_engine):  #pylint:disable=redefined-outer-name
    '''Writes aimed at another guild's row do nothing and report what they report for a missing row.'''
    store = build_store(fake_engine)
    playlist, items = await _playlist_with_items(store, 'a', 'b')
    assert await store.rename_playlist(playlist.id, 'stolen', guild_id=OTHER_GUILD) is False
    assert await store.mark_queued(playlist.id, guild_id=OTHER_GUILD) is False
    assert await store.add_items(playlist.id, writes('c'), MAX_SIZE, guild_id=OTHER_GUILD) == []
    assert await store.record_history_item(playlist.id, writes('h')[0], MAX_SIZE, guild_id=OTHER_GUILD) is False
    assert await store.delete_item(items[0].id, guild_id=OTHER_GUILD) is False
    assert await store.delete_item_by_index(playlist.id, 0, guild_id=OTHER_GUILD) is None
    assert await store.delete_playlist(playlist.id, guild_id=OTHER_GUILD) is True
    kept = await store.get_playlist(playlist.id, guild_id=GUILD_ID)
    assert kept.name == 'mixtape' and kept.last_queued is None
    assert [i.video_url for i in await store.list_items(playlist.id, guild_id=GUILD_ID)] == ['a', 'b']


@pytest.mark.asyncio
async def test_the_owning_guild_can_delete_its_playlist_and_items(fake_engine):  #pylint:disable=redefined-outer-name
    '''delete_playlist with the right guild still removes the playlist and its items.'''
    store = build_store(fake_engine)
    playlist, _ = await _playlist_with_items(store, 'a')
    assert await store.delete_playlist(playlist.id, guild_id=GUILD_ID) is True
    assert await store.get_playlist(playlist.id, guild_id=GUILD_ID) is None
    assert await store.list_items(playlist.id, guild_id=GUILD_ID) == []
