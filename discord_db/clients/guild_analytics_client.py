'''
In-process DbGuildAnalyticsStore: the guild analytics tables, over the local engine.

Satisfies interfaces.database_protocols.DbGuildAnalyticsStore, which the db pod's
routes are typed against (the gateway's cog needs only the narrower GuildAnalyticsStore). Same shape as the three clients before it -- a session
generator handed in by the caller.

The whole group is two rows deep, but it is where the read-modify-write lived.
`update_video_guild_analytics` loaded the analytics row, incremented four fields
in python and committed, and the post-play loop called it with a session it was
holding open across a Discord dispatch. The store opens the session, does the
work and closes it, so the connection is held for the query rather than for
however long the caller had other things to do.

`record_play` increments in a single UPDATE rather than reading the totals,
adding in python and writing them back. Today that changes nothing -- the bot is
a singleton and one loop does all the writing, so there is no second writer to
lose an update to. It matters at the other end of this project: the point of a
db pod is that more than one caller can talk to it, and read-modify-write under
postgres' default READ COMMITTED lets two of them read the same totals and write
back the same increment. A shorter transaction narrows that window; it does not
close it. This used to be `SELECT ... FOR UPDATE`, which closes it on postgres
and is silently dropped on SQLite, where the same race lost seven of eight
increments in test. The arithmetic done by the database is correct on both.

`get_analytics` and `record_play` both create the rows when they are missing,
which is what `ensure_guild` / `ensure_guild_video_analytics` did -- except that
those ran as separate calls in the caller's session, so a first play in a new
guild was two ensures plus an update rather than one call.
'''
from datetime import datetime, timezone

from opentelemetry.trace import SpanKind
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from discord_core.utils.discord_context import DiscordContextNaming
from discord_core.utils.otel import async_otel_span_wrapper

from discord_core.types.guild_analytics import GuildAnalyticsEntry

from discord_db.clients.session_store import SessionStoreBase
from discord_db.database import Guild, GuildVideoAnalytics
from discord_db.utils.sql_retry import async_retry_database_commands
from discord_db.utils.write_gate import serialized

OTEL_SPAN_PREFIX = 'db.guild_analytics_store'

# 1 day, in seconds. Durations are carried into `total_duration_days` rather
# than left to overflow a 32-bit seconds column.
_SECONDS_PER_DAY = 60 * 60 * 24


class GuildAnalyticsClient(SessionStoreBase):
    '''
    DbGuildAnalyticsStore backed by a session generator over the local engine.

    session_generator : Callable returning an async context manager yielding an
                        AsyncSession
    '''

    async def __ensure_rows(self, db_session, guild_id: int) -> GuildVideoAnalytics:
        '''
        Return the analytics row for a guild, creating it and the guild row.

        Each row is committed as it is made, and a create that lost a race to another
        request (the unique index says so) is dropped for the row that won. Two first
        touches of a guild used to make a row each, and its totals split across them.

        db_session : Open session to run against
        guild_id : Discord guild id
        '''
        guild = await self.__find_or_create(
            db_session,
            select(Guild).where(Guild.server_id == guild_id),
            lambda: Guild(server_id=guild_id))
        now_timestamp = datetime.now(timezone.utc)
        return await self.__find_or_create(
            db_session,
            select(GuildVideoAnalytics).where(GuildVideoAnalytics.guild_id == guild.id),
            lambda: GuildVideoAnalytics(
                guild_id=guild.id,
                total_plays=0,
                cached_plays=0,
                total_duration_days=0,
                total_duration_seconds=0,
                created_at=now_timestamp,
                updated_at=now_timestamp,
            ))

    @staticmethod
    async def __find_or_create(db_session, find, build):
        '''
        Return the row `find` selects, making it with `build` if there is none.

        A create that fails the unique index was beaten by another request, so the row it made
        is the one to use.

        db_session : Open session to run against
        find : Select for the row
        build : Callable making the row if absent
        '''
        row = (await db_session.execute(find)).scalars().first()
        if row:
            return row
        row = build()
        db_session.add(row)
        try:
            await db_session.commit()
        except IntegrityError:
            await db_session.rollback()
            row = (await db_session.execute(find)).scalars().first()
        return row

    async def get_analytics(self, guild_id: int) -> GuildAnalyticsEntry:
        '''
        Return a guild's play totals, creating the rows on first call.

        guild_id : Discord guild id
        '''
        attributes = {DiscordContextNaming.GUILD.value: guild_id}
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.get_analytics',
                                           kind=SpanKind.INTERNAL, attributes=attributes):
            async with self.session_generator() as db_session:
                async def read_totals():
                    row = await self.__ensure_rows(db_session, guild_id)
                    entry = GuildAnalyticsEntry.from_row(row)
                    await db_session.commit()
                    return entry

                return await async_retry_database_commands(db_session, read_totals)

    @serialized
    async def record_play(self, guild_id: int, duration_seconds: int,
                          cache_hit: bool) -> bool:
        '''
        Add one play to a guild's totals.

        guild_id : Discord guild id
        duration_seconds : Length of the track that just played
        cache_hit : True when the download was served from cache
        '''
        # cache_hit is a span-metrics dimension (docker-apps collector config), which is what the
        # cache hit rate panel reads: plays served from cache over all plays.
        attributes = {DiscordContextNaming.GUILD.value: guild_id, 'cache_hit': cache_hit}
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.record_play',
                                           kind=SpanKind.INTERNAL, attributes=attributes):
            async with self.session_generator() as db_session:
                async def apply_play():
                    row = await self.__ensure_rows(db_session, guild_id)
                    # Every right-hand side reads the pre-update row, so the
                    # carry into days uses the old seconds on both backends.
                    total_seconds = GuildVideoAnalytics.total_duration_seconds + duration_seconds
                    values = {
                        'total_plays': GuildVideoAnalytics.total_plays + 1,
                        'total_duration_days': (GuildVideoAnalytics.total_duration_days
                                                + total_seconds // _SECONDS_PER_DAY),
                        'total_duration_seconds': total_seconds % _SECONDS_PER_DAY,
                        'updated_at': datetime.now(timezone.utc),
                    }
                    if cache_hit:
                        values['cached_plays'] = GuildVideoAnalytics.cached_plays + 1
                    await db_session.execute(
                        update(GuildVideoAnalytics)
                        .where(GuildVideoAnalytics.id == row.id)
                        .values(**values)
                        .execution_options(synchronize_session=False))
                    await db_session.commit()
                    return True

                return await async_retry_database_commands(db_session, apply_play)
