'''Evicting a cached object a player found does not match the digest in its key.'''
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
from s3_client import ObjectDigestMismatch, ObjectStorageException

from discord_core.clients.redis_client import RedisManager

from discord_broker.workers.broker_registry import RedisBrokerRegistry
from discord_broker.workers.cache_manifest import CacheManifest
from discord_broker.workers.corrupt_object import evict_corrupt_object
from discord_broker.workers.redis_broker import RedisBroker



def _make_broker(video_cache=None, bucket_name=None, cache_bucket_name=None) -> RedisBroker:
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    return RedisBroker(RedisBrokerRegistry(RedisManager.from_client(client)), video_cache=video_cache,
                       bucket_name=bucket_name, cache_bucket_name=cache_bucket_name)



BAD_KEY = 'cache/0123456789abcdef/youtube.abc.sha256-0123456789abcdef0123456789abcdef.pcm'
CORRUPT = 'discord_broker.workers.corrupt_object'


def _manifest(audio_key: str) -> CacheManifest:
    return CacheManifest(url='https://example.com/abc', audio_key=audio_key)


def _store() -> MagicMock:
    video_cache = MagicMock()
    video_cache.remove_links = AsyncMock(return_value=1)
    return video_cache


def _broker(video_cache) -> RedisBroker:
    return _make_broker(video_cache=video_cache, bucket_name='queue-bucket', cache_bucket_name='cache-bucket')


@pytest.mark.asyncio
async def test_a_corrupt_object_is_evicted_when_the_broker_reads_it_wrong_too():
    """The entry's objects go (manifest first), then every guild's links, in the bucket the key lives in."""
    video_cache = _store()
    broker = _broker(video_cache)
    order = []
    video_cache.remove_links.side_effect = lambda keys: order.append(('links', keys))
    with patch(f'{CORRUPT}.read_manifest_at', return_value=_manifest(BAD_KEY)) as read, \
            patch(f'{CORRUPT}.get_file_async', side_effect=ObjectDigestMismatch('bad')) as get_file, \
            patch(f'{CORRUPT}.delete_entry_objects', side_effect=lambda b, k: order.append(('objects', b, k))):
        assert await evict_corrupt_object(broker, BAD_KEY) is True
    assert read.call_args.args == ('cache-bucket', 'cache/0123456789abcdef/manifest.json')
    assert get_file.call_args.args[:2] == ('cache-bucket', BAD_KEY)
    assert order == [('objects', 'cache-bucket', BAD_KEY), ('links', [BAD_KEY])]


@pytest.mark.asyncio
async def test_a_healthy_object_is_kept_when_the_broker_reads_it_fine():
    """One read cut short in transit must not cost a good song."""
    video_cache = _store()
    broker = _broker(video_cache)
    with patch(f'{CORRUPT}.read_manifest_at', return_value=_manifest(BAD_KEY)), \
            patch(f'{CORRUPT}.get_file_async', return_value=True), \
            patch(f'{CORRUPT}.delete_entry_objects') as delete_objects:
        assert await evict_corrupt_object(broker, BAD_KEY) is False
    delete_objects.assert_not_called()
    video_cache.remove_links.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_object_the_broker_cannot_read_is_left_alone():
    """A failed read says nothing about the bytes, so it is not grounds to delete."""
    video_cache = _store()
    broker = _broker(video_cache)
    with patch(f'{CORRUPT}.read_manifest_at', return_value=_manifest(BAD_KEY)), \
            patch(f'{CORRUPT}.get_file_async', side_effect=ObjectStorageException('timeout')), \
            patch(f'{CORRUPT}.delete_entry_objects') as delete_objects:
        assert await evict_corrupt_object(broker, BAD_KEY) is False
    delete_objects.assert_not_called()
    video_cache.remove_links.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [None, _manifest('cache/0123456789abcdef/youtube.abc.sha256-ffffffffffffffffffffffffffffffff.pcm')])
async def test_a_report_for_an_object_no_manifest_names_is_ignored(held):
    """Already evicted, or replaced by another copy of the video: nothing to do, and no read."""
    video_cache = _store()
    broker = _broker(video_cache)
    with patch(f'{CORRUPT}.read_manifest_at', return_value=held), \
            patch(f'{CORRUPT}.get_file_async') as get_file, patch(f'{CORRUPT}.delete_entry_objects') as delete_objects:
        assert await evict_corrupt_object(broker, BAD_KEY) is False
    get_file.assert_not_called()
    delete_objects.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['cache/0123456789abcdef/youtube.abc.pcm', 'cache/youtube.abc.sha256-0123456789abcdef0123456789abcdef.pcm'])
async def test_a_key_without_a_digest_or_an_entry_prefix_cannot_be_reported_corrupt(key):
    """Old keys carry no digest, and a flat key has no manifest beside it, so there is nothing to have failed."""
    video_cache = _store()
    with patch(f'{CORRUPT}.read_manifest_at') as read:
        assert await evict_corrupt_object(_broker(video_cache), key) is False
    read.assert_not_called()


@pytest.mark.asyncio
async def test_a_report_without_a_catalog_is_ignored():
    assert await evict_corrupt_object(_make_broker(), BAD_KEY) is False
