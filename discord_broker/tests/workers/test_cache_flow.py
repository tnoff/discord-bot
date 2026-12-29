'''
A song through the manifest cache end to end, over a stub object store: promoted when played, found by its URL,
raced by a second promotion, evicted, and swept.

Every other test here patches the storage calls, which cannot catch the broker and the s3 client disagreeing about
what a missing object or a lost conditional write looks like. This runs the real client against a stub object store
(testing/fakes/object_store.py), so those seams are exercised for real, and so are the spans the library opens around
each call, which the broker's manifest declares from here.
'''
import hashlib
from datetime import datetime, timedelta, timezone
from pathlib import Path

import fakeredis.aioredis
import pytest
import pytest_asyncio

from discord_core.clients.redis_client import RedisManager
from discord_core.types.media_download import MediaDownload

from discord_broker.workers.broker_registry import RedisBrokerRegistry
from discord_broker.workers.cache_eviction import SWEEP_GRACE, sweep_cache
from discord_broker.workers.cache_manifest import CacheManifest, manifest_key
from discord_broker.workers.redis_broker import RedisBroker

from testing.fakes.object_store import StubObjectStore
from testing.fakes.worker_requests import direct_request

URL = 'https://example.com/video'


class Links:
    '''The db's link store, as far as the broker can tell.'''

    def __init__(self):
        self.links: dict[tuple[int, str], int] = {}

    async def touch_link(self, guild_id, cache_key, size_bytes=None):
        self.links[(guild_id, cache_key)] = size_bytes or 0
        return True

    async def evict_links(self, evict_all=False):
        dropped = sorted({key for _, key in self.links}) if evict_all else []
        self.links = {} if evict_all else self.links
        return dropped

    async def links_exist(self, cache_keys):
        return sorted({key for _, key in self.links if key in cache_keys})

    async def remove_links(self, cache_keys):
        before = len(self.links)
        self.links = {link: size for link, size in self.links.items() if link[1] not in cache_keys}
        return before - len(self.links)


@pytest_asyncio.fixture(name='world')
async def world_fixture(monkeypatch):
    '''A broker over a stub object store, reached through the real s3_client, and an in-memory link store.'''
    links = Links()
    broker = RedisBroker(RedisBrokerRegistry(RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))),
                         video_cache=links, bucket_name='discord_data_queue', cache_bucket_name='discord_data_cache')
    async with StubObjectStore() as store:
        store.configure(monkeypatch)
        yield store, links, broker


def _download(audio: bytes, url=URL) -> MediaDownload:
    digest = hashlib.sha256(audio).hexdigest()[:8]
    download = MediaDownload(Path(f'queue/youtube.song.sha256-{digest}.mp3'), {
        'id': 'song', 'title': 'A song', 'webpage_url': url, 'uploader': 'someone', 'duration': 90,
        'extractor': 'youtube'}, direct_request(guild_id=5))
    download.file_size_bytes = len(audio)
    return download


async def _promote(world, audio: bytes, url=URL) -> MediaDownload:
    store, _, broker = world
    download = _download(audio, url)
    store.objects[('discord_data_queue', str(download.file_path))] = audio
    store.modified[('discord_data_queue', str(download.file_path))] = datetime.now(timezone.utc)
    await broker.retire_download(download, played=True)
    return download


@pytest.mark.asyncio
async def test_a_played_song_is_found_by_its_url_and_evicted(world):
    '''Promote, hit, evict: the three steps over real bucket semantics.'''
    store, links, broker = world
    download = await _promote(world, b'audio')
    assert ('discord_data_queue', str(download.file_path)) not in store.objects
    manifest = CacheManifest.model_validate_json(store.objects[('discord_data_cache', manifest_key(URL))])
    assert ('discord_data_cache', manifest.audio_key) in store.objects
    assert links.links == {(5, manifest.audio_key): 5}

    request = direct_request(guild_id=9)
    assert request.search_result.resolved_search_string == URL
    hit = await broker.check_cache(request)
    assert (hit.title, hit.file_path, hit.cache_hit) == ('A song', Path(manifest.audio_key), True)
    assert (9, manifest.audio_key) in links.links
    assert await broker.get_cache_count() == 1

    assert await broker.evict_cache(evict_all=True) == 1
    assert [key for (_, key) in store.objects] == []
    assert await broker.check_cache(request) is None


@pytest.mark.asyncio
async def test_a_second_promotion_of_the_url_keeps_the_first_and_links_it(world):
    '''Different bytes are a different audio key; the loser deletes its own and links the winner's.'''
    store, links, _ = world
    first = await _promote(world, b'first')
    await _promote(world, b'second')
    manifest = CacheManifest.model_validate_json(store.objects[('discord_data_cache', manifest_key(URL))])
    assert str(first.file_path).split('sha256-')[1] in manifest.audio_key
    audio_keys = [key for (_, key) in store.objects if not key.endswith('manifest.json') and key.startswith('cache/')]
    assert audio_keys == [manifest.audio_key]
    assert set(links.links) == {(5, manifest.audio_key)}


@pytest.mark.asyncio
async def test_the_sweep_collects_a_crashed_promotion_but_not_a_live_entry(world):
    '''Audio with no manifest is an unfinished promotion: it goes once it is old; a linked entry stays.'''
    store, _, broker = world
    await _promote(world, b'audio')
    store.objects[('discord_data_cache', 'cache/0000000000000000/youtube.crashed.mp3')] = b'x'
    store.modified[('discord_data_cache', 'cache/0000000000000000/youtube.crashed.mp3')] = datetime.now(timezone.utc)
    later = datetime.now(timezone.utc) + SWEEP_GRACE + timedelta(minutes=1)
    assert await sweep_cache(broker, later) == 1
    assert [key for (_, key) in store.objects if key.startswith('cache/0000')] == []
    assert await broker.get_cache_count() == 1
