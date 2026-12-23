import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from functools import partial

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from discord_core.interfaces.database_protocols import DbGuildAnalyticsStore
from discord_core.types.guild_analytics import GuildAnalyticsEntry

from discord_db.clients.guild_analytics_client import GuildAnalyticsClient
from discord_db.database import Guild, GuildVideoAnalytics

from testing.tracing_support import record_spans
from testing.db_helpers import fake_engine  #pylint:disable=unused-import
from testing.db_helpers import async_mock_session

GUILD_ID = 909
SECONDS_PER_DAY = 60 * 60 * 24


def build_store(fake_engine) -> GuildAnalyticsClient:  #pylint:disable=redefined-outer-name
    '''
    Build a GuildAnalyticsClient over the test engine.

    fake_engine : Async engine fixture, schema created and truncated
    '''
    return GuildAnalyticsClient(partial(async_mock_session, fake_engine))


@pytest.mark.asyncio
async def test_guild_analytics_client_satisfies_the_store_protocol(fake_engine):  #pylint:disable=redefined-outer-name
    '''GuildAnalyticsClient is a structural DbGuildAnalyticsStore'''
    assert isinstance(build_store(fake_engine), DbGuildAnalyticsStore)


@pytest.mark.asyncio
async def test_get_analytics_creates_rows_and_returns_zeroes(fake_engine):  #pylint:disable=redefined-outer-name
    '''A guild with no plays reads as zeroes, not as a missing row'''
    store = build_store(fake_engine)

    entry = await store.get_analytics(GUILD_ID)

    assert isinstance(entry, GuildAnalyticsEntry)
    assert entry.total_plays == 0
    assert entry.cached_plays == 0
    assert entry.total_duration_days == 0
    assert entry.total_duration_seconds == 0
    assert entry.created_at is not None

    async with async_mock_session(fake_engine) as db_session:
        guilds = (await db_session.execute(select(Guild))).scalars().all()
        rows = (await db_session.execute(select(GuildVideoAnalytics))).scalars().all()
    assert [guild.server_id for guild in guilds] == [GUILD_ID]
    assert len(rows) == 1


@pytest.mark.asyncio
async def test_get_analytics_is_idempotent(fake_engine):  #pylint:disable=redefined-outer-name
    '''Calling twice does not mint a second guild or a second analytics row'''
    store = build_store(fake_engine)

    first = await store.get_analytics(GUILD_ID)
    second = await store.get_analytics(GUILD_ID)

    assert first.created_at == second.created_at
    async with async_mock_session(fake_engine) as db_session:
        assert len((await db_session.execute(select(Guild))).scalars().all()) == 1
        assert len((await db_session.execute(select(GuildVideoAnalytics))).scalars().all()) == 1


@pytest.mark.asyncio
async def test_record_play_on_a_guild_that_has_never_played(fake_engine):  #pylint:disable=redefined-outer-name
    '''The first play creates the rows itself rather than needing an ensure call first'''
    store = build_store(fake_engine)

    assert await store.record_play(GUILD_ID, 30, False) is True

    entry = await store.get_analytics(GUILD_ID)
    assert entry.total_plays == 1
    assert entry.cached_plays == 0
    assert entry.total_duration_seconds == 30


@pytest.mark.asyncio
async def test_record_play_counts_cache_hits_separately(fake_engine):  #pylint:disable=redefined-outer-name
    '''cached_plays counts only the plays served from cache, total_plays counts both'''
    store = build_store(fake_engine)

    await store.record_play(GUILD_ID, 10, True)
    await store.record_play(GUILD_ID, 10, False)
    await store.record_play(GUILD_ID, 10, True)

    entry = await store.get_analytics(GUILD_ID)
    assert entry.total_plays == 3
    assert entry.cached_plays == 2
    assert entry.total_duration_seconds == 30


@pytest.mark.asyncio
async def test_record_play_carries_whole_days_out_of_seconds(fake_engine):  #pylint:disable=redefined-outer-name
    '''Seconds roll into days rather than accumulating past a day's worth.

    The seconds column is a 32-bit integer and a busy guild passes a day of
    playback in a week, so the carry is what keeps it in range.
    '''
    store = build_store(fake_engine)

    await store.record_play(GUILD_ID, SECONDS_PER_DAY - 5, False)
    entry = await store.get_analytics(GUILD_ID)
    assert entry.total_duration_days == 0
    assert entry.total_duration_seconds == SECONDS_PER_DAY - 5

    await store.record_play(GUILD_ID, 10, False)
    entry = await store.get_analytics(GUILD_ID)
    assert entry.total_duration_days == 1
    assert entry.total_duration_seconds == 5


@pytest.mark.asyncio
async def test_record_play_carries_multiple_days_from_one_play(fake_engine):  #pylint:disable=redefined-outer-name
    '''A single long duration adds every whole day it contains, not one'''
    store = build_store(fake_engine)

    await store.record_play(GUILD_ID, (SECONDS_PER_DAY * 3) + 7, False)

    entry = await store.get_analytics(GUILD_ID)
    assert entry.total_duration_days == 3
    assert entry.total_duration_seconds == 7


@pytest.mark.asyncio
async def test_record_play_bumps_updated_at(fake_engine):  #pylint:disable=redefined-outer-name
    '''updated_at moves with the play; created_at does not'''
    store = build_store(fake_engine)
    created = await store.get_analytics(GUILD_ID)

    async with async_mock_session(fake_engine) as db_session:
        row = (await db_session.execute(select(GuildVideoAnalytics))).scalars().first()
        before = row.updated_at

    await store.record_play(GUILD_ID, 5, False)

    async with async_mock_session(fake_engine) as db_session:
        row = (await db_session.execute(select(GuildVideoAnalytics))).scalars().first()
        assert row.updated_at >= before
        assert row.created_at == created.created_at


@pytest.mark.asyncio
async def test_guilds_are_tracked_separately(fake_engine):  #pylint:disable=redefined-outer-name
    '''One guild's plays never land on another's totals'''
    store = build_store(fake_engine)

    await store.record_play(GUILD_ID, 60, True)
    await store.record_play(GUILD_ID + 1, 30, False)
    await store.record_play(GUILD_ID + 1, 30, False)

    first = await store.get_analytics(GUILD_ID)
    second = await store.get_analytics(GUILD_ID + 1)
    assert (first.total_plays, first.cached_plays, first.total_duration_seconds) == (1, 1, 60)
    assert (second.total_plays, second.cached_plays, second.total_duration_seconds) == (2, 0, 60)


@pytest.mark.asyncio
async def test_get_analytics_reads_survive_the_session_closing(fake_engine):  #pylint:disable=redefined-outer-name
    '''Every field is readable after the loading session is gone.

    This is the property the whole slice exists for. `!music-stats` formats
    `created_at` and does arithmetic on three counters, and the code it replaced
    did all of that inside the session block. A live row here raises
    DetachedInstanceError on the first attribute; an entry does not.
    '''
    store = build_store(fake_engine)
    await store.record_play(GUILD_ID, 90, True)

    entry = await store.get_analytics(GUILD_ID)

    assert entry.created_at.strftime('%Y-%m-%d') <= datetime.now(timezone.utc).strftime('%Y-%m-%d')
    assert entry.total_duration_seconds // 3600 == 0
    assert entry.model_dump_json()


@pytest.mark.asyncio
async def test_concurrent_plays_are_not_lost(fake_engine):  #pylint:disable=redefined-outer-name
    '''Two writers landing at once both count.

    A read-modify-write under postgres' default READ COMMITTED lets two
    transactions read the same totals and write back the same increment, and
    shortening the transaction narrows that window without closing it. The row
    lock closes it. Nothing writes concurrently today -- the bot is a singleton
    and one loop does all of it -- but a db pod exists so that more than one
    caller can, and this is the test that says what happens then.
    '''
    store = build_store(fake_engine)
    await store.get_analytics(GUILD_ID)

    await asyncio.gather(*[store.record_play(GUILD_ID, 60, False) for _ in range(8)])

    entry = await store.get_analytics(GUILD_ID)
    assert entry.total_plays == 8, 'an increment was lost; the row lock is not being taken'
    assert entry.total_duration_seconds == 480


@pytest.mark.asyncio
async def test_record_play_span_carries_cache_hit(fake_engine, mocker):  #pylint:disable=redefined-outer-name
    '''cache_hit rides the span, which is what the cache hit rate panel splits plays by.'''
    exporter = record_spans(mocker)
    store = build_store(fake_engine)
    await store.record_play(GUILD_ID, 30, True)
    await store.record_play(GUILD_ID, 30, False)
    plays = [s for s in exporter.get_finished_spans() if s.name.endswith('.record_play')]
    assert [s.attributes['cache_hit'] for s in plays] == [True, False]


async def count_rows(engine, model):
    '''How many rows a table holds.'''
    async with async_mock_session(engine) as session:
        return len((await session.execute(select(model))).scalars().all())


@pytest.mark.asyncio
async def test_first_touches_of_a_guild_at_once_make_one_row_between_them(fake_engine):  #pylint:disable=redefined-outer-name
    '''Twenty requests for a guild nobody has asked about leave one guild row and one analytics row.'''
    store = build_store(fake_engine)
    entries = await asyncio.gather(*(store.get_analytics(GUILD_ID) for _ in range(20)))
    assert {entry.total_plays for entry in entries} == {0}
    assert await count_rows(fake_engine, Guild) == 1
    assert await count_rows(fake_engine, GuildVideoAnalytics) == 1


@pytest.mark.asyncio
async def test_plays_recorded_at_once_for_a_new_guild_are_all_counted(fake_engine):  #pylint:disable=redefined-outer-name
    '''A hundred plays on a guild's first moment add up to a hundred, not to what one of several rows caught.'''
    store = build_store(fake_engine)
    await asyncio.gather(*(store.record_play(GUILD_ID, 10, cache_hit=True) for _ in range(100)))
    entry = await store.get_analytics(GUILD_ID)
    assert (entry.total_plays, entry.cached_plays) == (100, 100)
    assert await count_rows(fake_engine, Guild) == 1


@pytest.mark.asyncio
async def test_a_second_row_for_a_guild_is_refused(fake_engine):  #pylint:disable=redefined-outer-name
    '''The index is what makes a lost race detectable: a duplicate guild or analytics row does not go in.'''
    await build_store(fake_engine).get_analytics(GUILD_ID)
    async with async_mock_session(fake_engine) as session:
        session.add(Guild(server_id=GUILD_ID))
        with pytest.raises(IntegrityError):
            await session.commit()
        await session.rollback()
        guild = (await session.execute(select(Guild))).scalars().one()
        session.add(GuildVideoAnalytics(guild_id=guild.id))
        with pytest.raises(IntegrityError):
            await session.commit()


@pytest.mark.asyncio
async def test_a_create_that_lost_the_race_uses_the_row_that_won(fake_engine):  #pylint:disable=redefined-outer-name
    '''Another request makes the guild row between this one's look and its create: this one uses it.'''
    raced = {'done': False}

    @asynccontextmanager
    async def racing_session():
        async with async_mock_session(fake_engine) as session:
            real_execute = session.execute

            async def execute(*args, **kwargs):
                result = await real_execute(*args, **kwargs)
                if not raced['done']:
                    raced['done'] = True
                    async with async_mock_session(fake_engine) as rival:
                        rival.add(Guild(server_id=GUILD_ID))
                        await rival.commit()
                return result

            session.execute = execute
            yield session

    entry = await GuildAnalyticsClient(racing_session).get_analytics(GUILD_ID)
    assert entry.total_plays == 0
    assert await count_rows(fake_engine, Guild) == 1
    assert await count_rows(fake_engine, GuildVideoAnalytics) == 1
