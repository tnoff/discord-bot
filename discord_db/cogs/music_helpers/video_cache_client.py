from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, List

from opentelemetry.trace import SpanKind

from discord_core.types.media_download import MediaDownload, media_download_attributes
from discord_core.types.media_request import MediaRequest, media_request_attributes
from discord_core.utils.otel import async_otel_span_wrapper

from discord_core.types.video_cache import VideoCacheEntry

from discord_db.cogs.music_helpers import database_functions
from discord_db.database import VideoCache
from discord_db.utils.sql_retry import async_retry_database_commands
from discord_db.utils.write_gate import WriteGate, serialized

OTEL_SPAN_PREFIX = 'db.video_cache'


class VideoCacheClient():
    '''
    DB catalog for the video cache -- the in-process VideoCacheStore.

    Stores and queries VideoCache records (metadata, play counts, eviction
    policy). VideoCache.base_path holds either a local file path or an S3
    object key depending on storage_type. All file operations are handled
    by MediaBroker.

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
    async def iterate_file(self, media_download: MediaDownload) -> bool:
        '''
        Insert or update the VideoCache record for a downloaded file.
        '''
        attributes = media_download_attributes(media_download)
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.iterate_file', kind=SpanKind.INTERNAL, attributes=attributes):
            now = datetime.now(timezone.utc)
            async with self.session_generator() as db_session:
                video_cache = await async_retry_database_commands(db_session, lambda: database_functions.get_video_cache_by_url(db_session, media_download.webpage_url))
                guild_id = media_download.media_request.guild_id
                if video_cache:
                    if video_cache.storage_type != self.storage_type:
                        # Storage type changed (or entry pre-dates this column): update
                        # base_path and storage_type to match the freshly downloaded file.
                        video_cache.base_path = str(media_download.file_path)
                        video_cache.storage_type = self.storage_type
                    video_cache.count += 1
                    video_cache.last_iterated_at = now
                    video_cache.ready_for_deletion = False
                    await async_retry_database_commands(db_session, lambda: database_functions.touch_video_cache_guild(db_session, video_cache.id, guild_id, now))
                    await async_retry_database_commands(db_session, db_session.commit)
                    return True
                cache_item = VideoCache(
                    video_id=media_download.id,
                    video_url=media_download.webpage_url,
                    title=media_download.title,
                    uploader=media_download.uploader,
                    duration=media_download.duration,
                    extractor=media_download.extractor,
                    last_iterated_at=now,
                    created_at=now,
                    base_path=str(media_download.file_path),
                    storage_type=self.storage_type,
                    count=1,
                    ready_for_deletion=False,
                    file_size_bytes=media_download.file_size_bytes,
                )
                db_session.add(cache_item)
                # The row and the guild's link commit together, so a sweep never sees the row unlinked
                await async_retry_database_commands(db_session, db_session.flush)
                await async_retry_database_commands(db_session, lambda: database_functions.touch_video_cache_guild(db_session, cache_item.id, guild_id, now))
                await async_retry_database_commands(db_session, db_session.commit)
                return True

    def __generate_source_download(self, video_cache: VideoCache, media_request: MediaRequest):
        ytdlp_data = {
            'id': video_cache.video_id,
            'title': video_cache.title,
            'uploader': video_cache.uploader,
            'duration': video_cache.duration,
            'extractor': video_cache.extractor,
            'webpage_url': video_cache.video_url,
        }
        md = MediaDownload(Path(str(video_cache.base_path)), ytdlp_data, media_request, cache_hit=True)
        md.file_size_bytes = video_cache.file_size_bytes
        return md

    async def get_webpage_url_item(self, media_request: MediaRequest) -> MediaDownload:
        '''
        Look up a VideoCache record by URL and return a MediaDownload.
        Returns None if not found or if the entry was stored under a different
        storage type (stale entry is marked for deletion so it will be evicted).
        '''
        attributes = media_request_attributes(media_request)
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.get_webpage_url', kind=SpanKind.INTERNAL, attributes=attributes):
            async with self.session_generator() as db_session:
                video_cache = await async_retry_database_commands(db_session, lambda: database_functions.get_video_cache_by_url(db_session, media_request.search_result.resolved_search_string))
                if not video_cache:
                    return None
                if video_cache.storage_type is not None and video_cache.storage_type != self.storage_type:
                    video_cache.ready_for_deletion = True
                    await async_retry_database_commands(db_session, db_session.commit)
                    return None
                return self.__generate_source_download(video_cache, media_request)

    @serialized
    async def remove_video_cache(self, video_cache_ids: List[int], base_paths: List[str] | None = None) -> bool:
        '''
        Delete VideoCache DB records for the given IDs, and for the given object keys.

        S3 object deletion must be performed by the caller (MediaBroker)
        before invoking this method.

        video_cache_ids : Row ids to delete
        base_paths : Object keys whose rows to delete, for a caller that knows the key of a
            bad object but not its row id
        '''
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.remove_video', kind=SpanKind.INTERNAL):
            async with self.session_generator() as db_session:
                for video_cache_id in video_cache_ids:
                    await async_retry_database_commands(db_session, lambda vid=video_cache_id: database_functions.delete_video_cache(db_session, vid))
                for base_path in base_paths or []:
                    await async_retry_database_commands(db_session, lambda path=base_path: database_functions.delete_video_cache_by_path(db_session, path))
            return True

    @serialized
    async def ready_remove(self, evict_all: bool = False) -> bool:
        '''
        Apply the eviction policy, flagging rows ready_for_deletion.

        The limits are per guild: each guild keeps its own most recently used max_cache_files
        entries (and max_cache_size_bytes of them), so a guild that plays a lot only pushes out
        its own. The objects themselves are shared, so a row is flagged only once no guild links
        to it any more.

        evict_all : Mark every entry instead, ignoring the count and size limits.
            Only marks: the broker still skips entries a queue or a player is using.
        '''
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.ready_remove', kind=SpanKind.INTERNAL) as span:
            span.set_attribute('db.video_cache.evict_all', evict_all)
            if evict_all:
                async with self.session_generator() as db_session:
                    await async_retry_database_commands(db_session, lambda: database_functions.video_cache_mark_all_deletion(db_session))
                return True
            async with self.session_generator() as db_session:
                legacy_flagged = await async_retry_database_commands(db_session, lambda: database_functions.video_cache_mark_legacy_deletion(db_session, self.max_cache_files, self.max_cache_size_bytes))
                guild_ids = await async_retry_database_commands(db_session, lambda: database_functions.list_video_cache_guild_ids(db_session))
            dropped: list[int] = []
            guilds_over_limit = 0
            for guild_id in guild_ids:
                async with self.session_generator() as db_session:
                    guild_dropped = await async_retry_database_commands(db_session, lambda g=guild_id: database_functions.video_cache_evict_guild(db_session, g, self.max_cache_files, self.max_cache_size_bytes))
                guilds_over_limit += bool(guild_dropped)
                dropped.extend(guild_dropped)
            async with self.session_generator() as db_session:
                unlinked_flagged = await async_retry_database_commands(db_session, lambda: database_functions.video_cache_mark_unlinked(db_session, sorted(set(dropped))))
            # What one pass did, so a busy guild shows up as one guild dropping many links
            # rather than as an undifferentiated total
            span.set_attributes({
                'db.video_cache.guilds': len(guild_ids),
                'db.video_cache.guilds_over_limit': guilds_over_limit,
                'db.video_cache.links_dropped': len(dropped),
                'db.video_cache.rows_flagged': unlinked_flagged + legacy_flagged,
                'db.video_cache.legacy_rows_flagged': legacy_flagged,
            })
            return True

    async def get_deletable_entries(self) -> List[VideoCacheEntry]:
        '''
        Return VideoCache entries marked ready_for_deletion.

        Converted to VideoCacheEntry inside the session block. The caller reads
        base_path and id after this returns, by which point the session has
        closed and the ORM rows are detached -- and once this store is remote
        there are no rows to hand back at all.
        '''
        async with self.session_generator() as db_session:
            rows = await async_retry_database_commands(db_session, lambda: database_functions.list_video_cache_where_delete_ready(db_session))
            return [VideoCacheEntry.from_row(row) for row in rows]

    async def get_cache_count(self) -> int:
        '''Return the current number of VideoCache records.'''
        async with self.session_generator() as db_session:
            return await async_retry_database_commands(db_session, lambda: database_functions.count_video_cache(db_session))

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
