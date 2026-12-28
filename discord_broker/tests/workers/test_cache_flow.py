'''
A song through the manifest cache end to end, over an in-memory bucket: promoted when played, found by its URL,
raced by a second promotion, evicted, and swept.

Every other test here patches the storage calls, which cannot catch the broker and the s3 client disagreeing about
what a missing object or a lost conditional write looks like. This stands in for the bucket with the same
exceptions the client raises, so those seams are exercised for real.
'''
import hashlib
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import fakeredis.aioredis
import pytest
from s3_client import ObjectStorageException, PreconditionFailed

from discord_core.clients.redis_client import RedisManager
from discord_core.types.media_download import MediaDownload

from discord_broker.workers.broker_registry import RedisBrokerRegistry
from discord_broker.workers.cache_eviction import SWEEP_GRACE, sweep_cache
from discord_broker.workers.cache_manifest import CacheManifest, manifest_key
from discord_broker.workers.redis_broker import RedisBroker

from testing.fakes.worker_requests import direct_request

URL = 'https://example.com/video'


class Bucket:
    '''Objects by (bucket, key), raising what s3_client raises.'''

    def __init__(self):
        self.objects: dict[tuple[str, str], tuple[bytes, datetime]] = {}
        self.now = datetime(2026, 12, 27, tzinfo=timezone.utc)

    async def get_bytes(self, bucket, key, **_):
        if (bucket, key) not in self.objects:
            raise ObjectStorageException('missing', status=404)
        return self.objects[(bucket, key)][0]

    async def put_bytes(self, bucket, key, data, *, if_none_match=None, **_):
        if if_none_match == '*' and (bucket, key) in self.objects:
            raise PreconditionFailed('exists', status=412)
        self.objects[(bucket, key)] = (data, self.now)
        return True

    async def get_file(self, bucket, key, path):
        Path(path).write_bytes(self.objects[(bucket, key)][0])
        return True

    async def upload_file(self, bucket, path, key):
        self.objects[(bucket, key)] = (Path(path).read_bytes(), self.now)
        return True

    async def delete(self, bucket, key):
        self.objects.pop((bucket, key), None)
        return True

    async def list(self, bucket, prefix):
        return [{'key': key, 'last_modified': modified, 'size': len(data), 'etag': 'e'}
                for (name, key), (data, modified) in self.objects.items() if name == bucket and key.startswith(prefix)]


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


@pytest.fixture(name='world')
def world_fixture():
    '''A broker over an in-memory bucket and link store, with the storage calls patched to the bucket.'''
    bucket, links = Bucket(), Links()
    broker = RedisBroker(RedisBrokerRegistry(RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))),
                         video_cache=links, bucket_name='queue', cache_bucket_name='cache')
    modules = {
        'cache_manifest': {'get_bytes_async': bucket.get_bytes, 'put_bytes_async': bucket.put_bytes,
                           'delete_file_async': bucket.delete},
        'cache_eviction': {'list_objects_async': bucket.list, 'delete_file_async': bucket.delete},
        'redis_broker': {'get_file_async': bucket.get_file, 'upload_file_async': bucket.upload_file,
                         'delete_file_async': bucket.delete},
    }
    with ExitStack() as stack:
        for module, names in modules.items():
            for name, target in names.items():
                stack.enter_context(patch(f'discord_broker.workers.{module}.{name}', side_effect=target))
        yield bucket, links, broker


def _download(audio: bytes, url=URL) -> MediaDownload:
    digest = hashlib.sha256(audio).hexdigest()[:8]
    download = MediaDownload(Path(f'queue/youtube.song.sha256-{digest}.mp3'), {
        'id': 'song', 'title': 'A song', 'webpage_url': url, 'uploader': 'someone', 'duration': 90,
        'extractor': 'youtube'}, direct_request(guild_id=5))
    download.file_size_bytes = len(audio)
    return download


async def _promote(world, audio: bytes, url=URL) -> MediaDownload:
    bucket, _, broker = world
    download = _download(audio, url)
    bucket.objects[('queue', str(download.file_path))] = (audio, bucket.now)
    await broker.retire_download(download, played=True)
    return download


@pytest.mark.asyncio
async def test_a_played_song_is_found_by_its_url_and_evicted(world):
    '''Promote, hit, evict: the three steps over real bucket semantics.'''
    bucket, links, broker = world
    download = await _promote(world, b'audio')
    assert ('queue', str(download.file_path)) not in bucket.objects
    manifest = CacheManifest.model_validate_json(bucket.objects[('cache', manifest_key(URL))][0])
    assert ('cache', manifest.audio_key) in bucket.objects
    assert links.links == {(5, manifest.audio_key): 5}

    request = direct_request(guild_id=9)
    assert request.search_result.resolved_search_string == URL
    hit = await broker.check_cache(request)
    assert (hit.title, hit.file_path, hit.cache_hit) == ('A song', Path(manifest.audio_key), True)
    assert (9, manifest.audio_key) in links.links
    assert await broker.get_cache_count() == 1

    assert await broker.evict_cache(evict_all=True) == 1
    assert [key for (_, key) in bucket.objects] == []
    assert await broker.check_cache(request) is None


@pytest.mark.asyncio
async def test_a_second_promotion_of_the_url_keeps_the_first_and_links_it(world):
    '''Different bytes are a different audio key; the loser deletes its own and links the winner's.'''
    bucket, links, _ = world
    first = await _promote(world, b'first')
    await _promote(world, b'second')
    manifest = CacheManifest.model_validate_json(bucket.objects[('cache', manifest_key(URL))][0])
    assert str(first.file_path).split('sha256-')[1] in manifest.audio_key
    audio_keys = [key for (_, key) in bucket.objects if not key.endswith('manifest.json') and key.startswith('cache/')]
    assert audio_keys == [manifest.audio_key]
    assert set(links.links) == {(5, manifest.audio_key)}


@pytest.mark.asyncio
async def test_the_sweep_collects_a_crashed_promotion_but_not_a_live_entry(world):
    '''Audio with no manifest is an unfinished promotion: it goes once it is old; a linked entry stays.'''
    bucket, _, broker = world
    await _promote(world, b'audio')
    bucket.objects[('cache', 'cache/0000000000000000/youtube.crashed.mp3')] = (b'x', bucket.now)
    later = bucket.now + SWEEP_GRACE + timedelta(minutes=1)
    assert await sweep_cache(broker, later) == 1
    assert [key for (_, key) in bucket.objects if key.startswith('cache/0000')] == []
    assert await broker.get_cache_count() == 1
