'''
Bot-side VideoCacheStore that forwards to the db pod.

The mirror of servers/database_server.py's video-cache routes, and the fourth and last HTTP implementation of a
persistence Protocol. Satisfies the same interfaces.database_protocols.VideoCacheStore that VideoCacheClient does,
so the broker -- which annotates against the Protocol -- selects one or the other with a constructor change and
nothing else.

**Its own module**, for the reason the three stores before it established: the in-process client imports
SQLAlchemy models at module scope, so co-locating them would pull SQLAlchemy into whichever process imported
this one.

**Links only.** A cached song is found by its manifest in the cache bucket (#1571), so the db holds nothing but
each guild's links to the objects. Config stays on the far side: the per-guild limits describe the cache the
persistence tier owns, and sending them would let two callers disagree about one policy.
'''
import logging
from typing import List

from discord_core.types.database_requests import CacheKeysRequest, EvictLinksRequest, TouchLinkRequest

from discord_core.clients.http_store_base import HttpStoreBase, merge_unique
from discord_core.routes import database as database_routes

logger = logging.getLogger(__name__)


class HttpVideoCacheStore(HttpStoreBase):
    '''Forwards the per-guild cache link calls to a remote db pod.'''

    SPAN_PREFIX = 'video_cache_store'
    GROUP = database_routes.VIDEO_CACHE
    # These name a cache key, not a guild, and a link to it may sit on any shard of a sharded db: ask them all.
    FAN_OUT = {'evict_links': merge_unique, 'links_exist': merge_unique, 'remove_links': sum}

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
