from datetime import datetime, timezone
from typing import Callable, List

from opentelemetry.trace import SpanKind

from discord_core.utils.otel import async_otel_span_wrapper


from discord_db.cogs.music_helpers import database_functions
from discord_db.utils.sql_retry import async_retry_database_commands
from discord_db.utils.write_gate import WriteGate, serialized

OTEL_SPAN_PREFIX = 'db.video_cache'


class VideoCacheClient():
    '''
    The per-guild cache links -- the in-process VideoCacheStore (#1571).

    Stores and evicts each guild's links to cached objects, named by the object's key. All file operations are
    handled by the broker.

    Satisfies interfaces.database_protocols.VideoCacheStore, which is what
    MediaBrokerBase annotates against. The name stays `VideoCacheClient` until
    an HTTP sibling exists to be distinguished from -- renaming it to
    InMemoryVideoCacheStore now would touch three repos and change nothing.
    '''
    def __init__(self, max_cache_files: int, session_generator: Callable,
                 max_cache_size_bytes: int | None = None, storage_type: str = 'local',
                 write_gate: WriteGate | None = None):
        self.write_gate: WriteGate = write_gate or WriteGate()
        self.max_cache_files: int = max_cache_files
        self.session_generator: Callable = session_generator
        self.max_cache_size_bytes: int | None = max_cache_size_bytes
        self.storage_type: str = storage_type

    @serialized
    async def touch_link(self, guild_id: int, cache_key: str, size_bytes: int | None = None) -> bool:
        '''
        Record that a guild used a cached object: create its link, or bump the one it has.

        guild_id : The guild using the object
        cache_key : The object's key (the audio's)
        size_bytes : The object's size, kept so eviction needs no listing of the bucket
        '''
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.touch_link', kind=SpanKind.INTERNAL):
            now = datetime.now(timezone.utc)
            async with self.session_generator() as db_session:
                await async_retry_database_commands(db_session, lambda: database_functions.touch_cache_link(db_session, guild_id, cache_key, size_bytes, now))
            return True

    @serialized
    async def evict_links(self, evict_all: bool = False) -> List[str]:
        '''
        Drop each guild's oldest links until it is within the limits, and return the keys dropped.

        Only links go; the caller deletes an object once no shard links it any more.

        evict_all : Drop every link, ignoring the limits
        '''
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.evict_links', kind=SpanKind.INTERNAL) as span:
            span.set_attribute('db.video_cache.evict_all', evict_all)
            if evict_all:
                async with self.session_generator() as db_session:
                    return await async_retry_database_commands(db_session, lambda: database_functions.drop_all_cache_links(db_session))
            async with self.session_generator() as db_session:
                guild_ids = await async_retry_database_commands(db_session, lambda: database_functions.list_cache_link_guild_ids(db_session))
            dropped: List[str] = []
            guilds_over_limit = 0
            for guild_id in guild_ids:
                async with self.session_generator() as db_session:
                    guild_dropped = await async_retry_database_commands(db_session, lambda g=guild_id: database_functions.evict_cache_links_guild(db_session, g, self.max_cache_files, self.max_cache_size_bytes))
                guilds_over_limit += bool(guild_dropped)
                dropped.extend(guild_dropped)
            span.set_attributes({
                'db.video_cache.guilds': len(guild_ids),
                'db.video_cache.guilds_over_limit': guilds_over_limit,
                'db.video_cache.links_dropped': len(dropped),
            })
            return sorted(set(dropped))

    async def links_exist(self, cache_keys: List[str]) -> List[str]:
        '''Return the keys, of those given, that this store still holds a link to.'''
        async with self.session_generator() as db_session:
            return await async_retry_database_commands(db_session, lambda: database_functions.linked_cache_keys(db_session, cache_keys))

    @serialized
    async def remove_links(self, cache_keys: List[str]) -> int:
        '''Drop every link to the given objects, whichever guild holds it, and return how many were dropped.'''
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.remove_links', kind=SpanKind.INTERNAL):
            async with self.session_generator() as db_session:
                return await async_retry_database_commands(db_session, lambda: database_functions.remove_cache_links(db_session, cache_keys))
