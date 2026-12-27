'''
Bot-side VideoCacheStore that forwards to the db pod.

The mirror of servers/database_server.py's video-cache routes, and the fourth
and last HTTP implementation of a persistence Protocol. Satisfies the same
interfaces.database_protocols.VideoCacheStore that VideoCacheClient does, so the
broker -- which annotates against the Protocol -- selects one or the other with
a constructor change and nothing else.

**Its own module**, for the reason the three stores before it established: the
in-process client imports SQLAlchemy models at module scope, so co-locating them
would pull SQLAlchemy into whichever process imported this one.

**MediaDownload was the open question, and the answer was already written.**
This group is the only one whose Protocol names a domain object rather than a
view type, which looked like it would need a new wire type or a Protocol change.
It needs neither. MediaDownload stores no raw yt-dlp dict -- `ytdl_data` is an
InitVar consumed in __post_init__ into six scalars -- and
clients/http_broker_client.py had been sending exactly that shape over HTTP
since the broker split. Those two helpers now live beside the type as
media_download_to_dict / media_download_from_dict and are used by both.

**The caller's own MediaRequest is reattached on the way back.** The response
carries the request it was queried with, but a rebuilt copy would be a distinct
object with a fresh `uuid`, and the cog tracks a download by the uuid of the
request it submitted. media_download_from_dict takes the caller's instance for
that reason.

**Config stays on the far side.** `ready_remove` sends no ceiling and
`get_webpage_url_item` sends no storage type, unlike PlaylistStore's
`add_items`, which sends `max_size`. The difference is whose number it is: a
playlist's size limit belongs to the guild making the request, while
`max_cache_files` and `storage_type` describe the cache the persistence tier
owns. Sending them would let two callers disagree about one catalog's policy.
'''
import logging
from typing import List

from discord_core.types.database_requests import (CacheKeysRequest, EvictLinksRequest, GetWebpageUrlItemRequest,
                                                  IterateFileRequest, MediaDownloadPayload, ReadyRemoveRequest,
                                                  RemoveVideoCacheRequest, TouchLinkRequest)
from discord_core.types.media_download import (MediaDownload, media_download_from_dict,
                                              media_download_to_dict)
from discord_core.types.media_request import MediaRequest
from discord_core.utils.otel import MusicMediaDownloadNaming

from discord_core.clients.http_store_base import HttpStoreBase
from discord_core.routes import database as database_routes
from discord_core.types.video_cache import VideoCacheEntry

logger = logging.getLogger(__name__)


class HttpVideoCacheStore(HttpStoreBase):
    '''Forwards the video-cache catalog's calls, and the per-guild cache link calls, to a remote db pod.'''

    SPAN_PREFIX = 'video_cache_store'
    GROUP = database_routes.VIDEO_CACHE

    async def iterate_file(self, media_download: MediaDownload) -> bool:
        '''
        Record a completed download: insert a row, or bump an existing one.

        media_download : The finished download to catalog
        '''
        async with self._span('iterate_file',
                              {MusicMediaDownloadNaming.VIDEO_URL.value: media_download.webpage_url}):
            request = IterateFileRequest(media_download=MediaDownloadPayload(**media_download_to_dict(media_download)))
            return await self._call('iterate_file', request.model_dump(mode='json'))

    async def get_webpage_url_item(self, media_request: MediaRequest) -> MediaDownload | None:
        '''
        Return a cache hit for the request's resolved URL, or None.

        None is the miss answer and covers both "no such row" and "the row was
        written under a different storage_type" -- the far side flags the latter
        for eviction. Neither is an error, so neither raises: a null result is a
        200 with a null body, not a 404, because 404 is what an unconfigured
        route group answers.

        media_request : The request whose resolved search string to look up
        '''
        async with self._span('get_webpage_url_item',
                              {MusicMediaDownloadNaming.VIDEO_URL.value:
                               media_request.search_result.resolved_search_string}):
            result = await self._call(
                'get_webpage_url_item', GetWebpageUrlItemRequest(media_request=media_request).model_dump(mode='json'))
            if result is None:
                return None
            return media_download_from_dict(result, media_request)

    async def remove_video_cache(self, video_cache_ids: List[int], base_paths: List[str] | None = None) -> bool:
        '''
        Delete catalog rows by id, and by object key.

        The whole list is one request: the caller has already deleted the S3
        objects and is reconciling the catalog to match, so a per-id round trip
        would be one request per evicted file on a path that evicts in batches.

        video_cache_ids : Row ids to delete
        base_paths : Object keys whose rows to delete (a bad object's key, without its row id)
        '''
        request = RemoveVideoCacheRequest(video_cache_ids=video_cache_ids, base_paths=base_paths or [])
        async with self._span('remove_video_cache',
                              {'video_cache.count': len(video_cache_ids) + len(base_paths or [])}):
            return await self._call('remove_video_cache', request.model_dump(mode='json'))

    async def ready_remove(self, evict_all: bool = False) -> bool:
        '''
        Apply the eviction policy, flagging excess rows `ready_for_deletion`.

        evict_all : Flag every row instead of applying the policy. This is a request
            for an action, not a policy value, so it does not break the rule below.

        Marks only. The count-then-mark this runs is two queries against one
        catalog and stays one request, because split across the wire another
        pod's insert could land between them and the mark would be computed from
        a count that is already wrong.
        '''
        async with self._span('ready_remove'):
            return await self._call('ready_remove', ReadyRemoveRequest(evict_all=evict_all).model_dump(mode='json'))

    async def get_deletable_entries(self) -> List[VideoCacheEntry]:
        '''Return the rows currently flagged `ready_for_deletion`.'''
        async with self._span('get_deletable_entries'):
            result = await self._call('get_deletable_entries')
            return [self._validate(VideoCacheEntry, entry) for entry in result]

    async def get_cache_count(self) -> int:
        '''Return the number of rows in the catalog.'''
        async with self._span('get_cache_count'):
            return await self._call('get_cache_count')

    async def touch_link(self, guild_id: int, cache_key: str, size_bytes: int | None = None) -> bool:
        '''
        Record that a guild used a cached object: create its link, or bump the one it has.

        guild_id : The guild using the object
        cache_key : The object's key (the audio's)
        size_bytes : The object's size, kept on the link so eviction needs no listing of the bucket
        '''
        request = TouchLinkRequest(guild_id=guild_id, cache_key=cache_key, size_bytes=size_bytes)
        async with self._span('touch_link'):
            return await self._call('touch_link', request.model_dump(mode='json'))

    async def evict_links(self, evict_all: bool = False) -> List[str]:
        '''
        Drop each guild's oldest links until it is within its limits, and return the keys dropped.

        evict_all : Drop every link instead of applying the limits
        '''
        async with self._span('evict_links'):
            return await self._call('evict_links', EvictLinksRequest(evict_all=evict_all).model_dump(mode='json'))

    async def links_exist(self, cache_keys: List[str]) -> List[str]:
        '''
        Return the keys, of those given, that this store still holds a link to.

        cache_keys : Object keys to ask about
        '''
        async with self._span('links_exist', {'video_cache.count': len(cache_keys)}):
            return await self._call('links_exist', CacheKeysRequest(cache_keys=cache_keys).model_dump(mode='json'))

    async def remove_links(self, cache_keys: List[str]) -> int:
        '''
        Drop every link to the given objects, whichever guild holds it, and return how many were dropped.

        cache_keys : Object keys whose links to drop
        '''
        async with self._span('remove_links', {'video_cache.count': len(cache_keys)}):
            return await self._call('remove_links', CacheKeysRequest(cache_keys=cache_keys).model_dump(mode='json'))
