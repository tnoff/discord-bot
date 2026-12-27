'''The sweep that collects what no eviction will: audio with no manifest, and entries nothing links.'''
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from s3_client import ObjectStorageException

from discord_broker.workers.cache_eviction import SWEEP_GRACE, sweep_cache
from discord_broker.workers.cache_manifest import CacheManifest

MODULE = 'discord_broker.workers.cache_eviction'
NOW = datetime(2026, 12, 27, 12, tzinfo=timezone.utc)
OLD = NOW - SWEEP_GRACE - timedelta(minutes=1)
NEW = NOW - SWEEP_GRACE + timedelta(minutes=1)


def _object(key: str, modified=OLD) -> dict:
    return {'key': key, 'last_modified': modified, 'size': 1, 'etag': 'e'}


def _broker(linked=(), can_evict=True) -> MagicMock:
    broker = MagicMock(cache_bucket_name='cache-bucket')
    broker.video_cache.links_exist = AsyncMock(return_value=list(linked))
    broker.can_evict_base = AsyncMock(return_value=can_evict)
    return broker


async def _sweep(broker, objects, manifest=None):
    with patch(f'{MODULE}.list_objects_async', return_value=objects), \
            patch(f'{MODULE}.read_manifest_at', return_value=manifest), \
            patch(f'{MODULE}.delete_entry_objects') as delete_entry, patch(f'{MODULE}.delete_file_async') as delete_file:
        removed = await sweep_cache(broker, NOW)
    return removed, [call.args for call in delete_entry.call_args_list], [call.args for call in delete_file.call_args_list]


@pytest.mark.asyncio
async def test_audio_with_no_manifest_goes_once_it_is_old():
    '''A crash between the audio upload and the manifest leaves this behind.'''
    objects = [_object('cache/aaaaaaaaaaaaaaaa/a.mp3'), _object('cache/aaaaaaaaaaaaaaaa/b.mp3')]
    removed, entries, files = await _sweep(_broker(), objects)
    assert (removed, entries) == (1, [])
    assert files == [('cache-bucket', 'cache/aaaaaaaaaaaaaaaa/a.mp3'), ('cache-bucket', 'cache/aaaaaaaaaaaaaaaa/b.mp3')]


@pytest.mark.asyncio
async def test_nothing_young_is_touched():
    '''A promotion's audio, manifest and link are written over a few seconds; the grace covers them.'''
    objects = [_object('cache/aaaaaaaaaaaaaaaa/a.mp3', NEW), _object('cache/aaaaaaaaaaaaaaaa/manifest.json', OLD)]
    assert await _sweep(_broker(), objects) == (0, [], [])


@pytest.mark.asyncio
async def test_a_linked_entry_is_left_alone():
    objects = [_object('cache/aaaaaaaaaaaaaaaa/a.mp3'), _object('cache/aaaaaaaaaaaaaaaa/manifest.json')]
    assert await _sweep(_broker(linked=['cache/aaaaaaaaaaaaaaaa/a.mp3']), objects) == (0, [], [])


@pytest.mark.asyncio
async def test_an_old_entry_nothing_links_is_deleted_unless_a_player_holds_it():
    '''The leftovers of an eviction that skipped a held song, or of a failed link.'''
    objects = [_object('cache/aaaaaaaaaaaaaaaa/a.mp3'), _object('cache/aaaaaaaaaaaaaaaa/manifest.json')]
    manifest = CacheManifest(url='https://example.com/a', audio_key='cache/aaaaaaaaaaaaaaaa/a.mp3')
    assert await _sweep(_broker(), objects, manifest) == (1, [('cache-bucket', 'cache/aaaaaaaaaaaaaaaa/a.mp3')], [])
    assert await _sweep(_broker(can_evict=False), objects, manifest) == (0, [], [])


@pytest.mark.asyncio
async def test_a_manifest_with_no_audio_is_deleted():
    objects = [_object('cache/aaaaaaaaaaaaaaaa/manifest.json')]
    assert await _sweep(_broker(), objects) == (1, [], [('cache-bucket', 'cache/aaaaaaaaaaaaaaaa/manifest.json')])


@pytest.mark.asyncio
async def test_keys_outside_an_entry_prefix_are_not_judged():
    '''Flat keys from before the manifest, and anything else under cache/, are not this sweep's.'''
    objects = [_object('cache/flat.mp3'), _object('cache/a/b/c.mp3')]
    broker = _broker()
    assert await _sweep(broker, objects) == (0, [], [])
    broker.video_cache.links_exist.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_listing_with_no_time_is_treated_as_new_and_a_naive_time_as_utc():
    objects = [{'key': 'cache/aaaaaaaaaaaaaaaa/a.mp3'},
               _object('cache/bbbbbbbbbbbbbbbb/a.mp3', OLD.replace(tzinfo=None))]
    removed, _, files = await _sweep(_broker(), objects)
    assert (removed, files) == (1, [('cache-bucket', 'cache/bbbbbbbbbbbbbbbb/a.mp3')])


@pytest.mark.asyncio
async def test_an_orphan_that_cannot_be_deleted_is_logged_and_left_for_the_next_sweep(caplog):
    with patch(f'{MODULE}.list_objects_async', return_value=[_object('cache/aaaaaaaaaaaaaaaa/a.mp3')]), \
            patch(f'{MODULE}.delete_file_async', side_effect=ObjectStorageException('down')):
        await sweep_cache(_broker(), NOW)
    assert 'Could not delete the orphaned cache object' in caplog.text


@pytest.mark.asyncio
async def test_an_empty_cache_sweeps_nothing_and_asks_the_db_nothing():
    broker = _broker()
    assert await _sweep(broker, []) == (0, [], [])
    broker.video_cache.links_exist.assert_not_awaited()
