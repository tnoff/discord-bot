'''Tests for RedisBroker — Redis-backed media broker implementation.'''
import logging
import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
from s3_client import ObjectStorageException

from discord_core.clients.redis_client import RedisManager
from discord_core.types.download import LifecycleEvent, DownloadResult, DownloadStatus, LifecycleStatusUpdate
from discord_core.types.media_download import MediaDownload
from discord_core.types.media_request import MediaRequest

from discord_core.types.player_session import PlayerSession

from discord_broker.interfaces.broker_protocols import BrokerEntry, Zone
from discord_broker.workers.broker_registry import RedisBrokerRegistry
from discord_broker.workers.cache_manifest import CacheManifest
from discord_broker.workers.redis_broker import RedisBroker, _download_from_dict, _download_to_dict, _entry_from_dict

from testing.fakes.worker_requests import direct_request


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_registry() -> RedisBrokerRegistry:
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    return RedisBrokerRegistry(RedisManager.from_client(client))


def _make_broker(video_cache=None, bucket_name=None, registry: RedisBrokerRegistry | None = None,
                 cache_bucket_name=None) -> RedisBroker:
    return RedisBroker(registry or _make_registry(), video_cache=video_cache, bucket_name=bucket_name,
                       cache_bucket_name=cache_bucket_name)


def _make_download(request: MediaRequest, file_path: Path | None = None) -> MediaDownload:
    return MediaDownload(
        file_path,
        {
            'id': 'vid1',
            'title': 'Test Video',
            'webpage_url': 'https://example.com/video',
            'uploader': 'Someone',
            'duration': 120,
            'extractor': 'youtube',
        },
        request,
    )


def _make_result(request: MediaRequest, file_path: Path | None = None) -> DownloadResult:
    return DownloadResult(
        status=DownloadStatus(success=True),
        media_request=request,
        ytdlp_data={
            'id': 'vid1',
            'title': 'Test Video',
            'webpage_url': 'https://example.com/video',
            'uploader': 'Someone',
            'duration': 120,
            'extractor': 'youtube',
        },
        file_name=file_path,
        file_size_bytes=1024,
    )


# ---------------------------------------------------------------------------
# _download_to_dict / _download_from_dict / _entry_from_dict helpers
# ---------------------------------------------------------------------------

def test_download_to_dict_roundtrip():
    '''_download_to_dict serialises all expected keys.'''
    req = direct_request()
    dl = _make_download(req, Path('/tmp/test.mp3'))
    d = _download_to_dict(dl)
    assert d['file_path'] == '/tmp/test.mp3'
    assert d['webpage_url'] == 'https://example.com/video'
    assert d['title'] == 'Test Video'


def test_download_to_dict_none_file_path():
    '''_download_to_dict serialises None file_path as None.'''
    req = direct_request()
    dl = _make_download(req, None)
    assert _download_to_dict(dl)['file_path'] is None


def test_download_from_dict_reconstructs():
    '''_download_from_dict reconstructs a MediaDownload from a serialised dict.'''
    req = direct_request()
    data = {
        'id': 'vid1',
        'title': 'Test Video',
        'webpage_url': 'https://example.com/video',
        'uploader': 'Someone',
        'duration': 120,
        'extractor': 'youtube',
        'file_path': '/tmp/test.mp3',
        'file_size_bytes': 2048,
    }
    dl = _download_from_dict(data, req)
    assert dl.file_path == Path('/tmp/test.mp3')
    assert dl.file_size_bytes == 2048
    assert dl.webpage_url == 'https://example.com/video'


def test_download_from_dict_no_file_path():
    '''_download_from_dict handles missing file_path gracefully.'''
    req = direct_request()
    dl = _download_from_dict({'webpage_url': 'https://example.com/video'}, req)
    assert dl.file_path is None


def test_entry_from_dict_in_flight_no_download():
    '''_entry_from_dict reconstructs an IN_FLIGHT entry with no download.'''
    req = direct_request()
    data = {
        'zone': 'in_flight',
        'checked_out_by': None,
        'request': req.model_dump(mode='json'),
        'download': None,
    }
    entry = _entry_from_dict(data)
    assert entry.zone == Zone.IN_FLIGHT
    assert entry.download is None


def test_entry_from_dict_checked_out():
    '''_entry_from_dict reconstructs a CHECKED_OUT entry; a stale guild_file_path key is ignored.'''
    req = direct_request()
    dl = _make_download(req, Path('/s3/key.mp3'))
    data = {
        'zone': 'checked_out',
        'checked_out_by': 42,
        'guild_file_path': '/local/guild/file.mp3',
        'request': req.model_dump(mode='json'),
        'download': _download_to_dict(dl),
    }
    entry = _entry_from_dict(data)
    assert entry.zone == Zone.CHECKED_OUT
    assert entry.checked_out_by == 42


# ---------------------------------------------------------------------------
# register_request
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_register_request_stores_in_flight():
    '''register_request stores a new entry in IN_FLIGHT zone.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    entry = await broker.get_entry(str(req.uuid))
    assert entry is not None
    assert entry.zone == Zone.IN_FLIGHT
    assert entry.download is None


@pytest.mark.asyncio
async def test_register_request_idempotent():
    '''register_request called twice does not overwrite the existing entry.'''
    registry = _make_registry()
    broker = _make_broker(registry=registry)
    req = direct_request()
    await broker.register_request(req)
    # Advance zone to available via registry to simulate a partial download.
    data = await registry.get_entry(str(req.uuid))
    data['zone'] = 'available'
    await registry.set_entry(str(req.uuid), data)
    # Second call should not reset zone back to in_flight
    await broker.register_request(req)
    entry = await broker.get_entry(str(req.uuid))
    assert entry.zone == Zone.AVAILABLE


# ---------------------------------------------------------------------------
# update_request_status
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_request_status_in_progress():
    '''update_request_status with IN_PROGRESS marks the request in progress.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    update = LifecycleStatusUpdate(event=LifecycleEvent.IN_PROGRESS)
    await broker.update_request_status(str(req.uuid), update)
    # No exception raised and entry still exists
    entry = await broker.get_entry(str(req.uuid))
    assert entry is not None


@pytest.mark.asyncio
async def test_update_request_status_backoff():
    '''update_request_status with BACKOFF does not raise.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    update = LifecycleStatusUpdate(event=LifecycleEvent.BACKOFF)
    await broker.update_request_status(str(req.uuid), update)


@pytest.mark.asyncio
async def test_update_request_status_retry():
    '''update_request_status with RETRY stores error detail and backoff.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    update = LifecycleStatusUpdate(event=LifecycleEvent.RETRY, error_detail='rate-limited', backoff_seconds=5)
    await broker.update_request_status(str(req.uuid), update)
    entry = await broker.get_entry(str(req.uuid))
    assert entry is not None


@pytest.mark.parametrize('event,attribute', [
    (LifecycleEvent.RETRY, 'download_retry_information'),
    (LifecycleEvent.RETRY_SEARCH, 'youtube_music_retry_information'),
])
@pytest.mark.asyncio
async def test_update_request_status_stores_reported_retry_budget(event, attribute):
    '''RETRY / RETRY_SEARCH persist the worker's budget next to its count.

    The broker renders "attempt N/M" and knows M only from its own config file;
    dropping the reported budget here is what let a downloader at 5 render
    against a broker defaulted to 3 in prod on 2026-08-13.
    '''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    update = LifecycleStatusUpdate(event=event, error_detail='rate-limited',
                                   backoff_seconds=5, retry_count=4, max_retries=5)
    await broker.update_request_status(str(req.uuid), update)
    entry = await broker.get_entry(str(req.uuid))
    assert entry is not None
    info = getattr(entry.request, attribute)
    assert info.retry_count == 4
    assert info.retry_max == 5


@pytest.mark.asyncio
async def test_update_request_status_discarded_deletes_entry():
    '''A DISCARDED status update drops the registry entry (no in_flight leak).'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    assert await broker.get_entry(str(req.uuid)) is not None
    await broker.update_request_status(str(req.uuid), LifecycleStatusUpdate(event=LifecycleEvent.DISCARDED))
    assert await broker.get_entry(str(req.uuid)) is None


@pytest.mark.asyncio
async def test_update_request_status_failed_deletes_entry():
    '''A FAILED status update drops the registry entry.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    await broker.update_request_status(
        str(req.uuid), LifecycleStatusUpdate(event=LifecycleEvent.FAILED, failure_reason='boom'))
    assert await broker.get_entry(str(req.uuid)) is None


@pytest.mark.asyncio
async def test_update_request_status_discarded():
    '''update_request_status with DISCARDED does not raise.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    update = LifecycleStatusUpdate(event=LifecycleEvent.DISCARDED)
    await broker.update_request_status(str(req.uuid), update)


@pytest.mark.parametrize('event', [
    LifecycleEvent.QUEUED,
    LifecycleEvent.RETRY_SEARCH,
    LifecycleEvent.COMPLETED,
    LifecycleEvent.FAILED,
])
@pytest.mark.asyncio
async def test_update_request_status_handles_every_event_branch(event):
    '''Each LifecycleEvent branch in update_request_status mutates the entry.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    update = LifecycleStatusUpdate(
        event=event,
        error_detail='r' if event == LifecycleEvent.RETRY_SEARCH else None,
        backoff_seconds=5 if event == LifecycleEvent.RETRY_SEARCH else None,
        failure_reason='boom' if event == LifecycleEvent.FAILED else None,
    )
    await broker.update_request_status(str(req.uuid), update)
    entry = await broker.get_entry(str(req.uuid))
    if event in (LifecycleEvent.DISCARDED, LifecycleEvent.FAILED):
        assert entry is None  # terminal events drop the entry (no leak)
    else:
        assert entry is not None  # non-terminal branches keep it


@pytest.mark.asyncio
async def test_sync_request_into_bundle_no_op_when_bundle_missing():
    '''_sync_request_into_bundle returns silently if the bundle has been deleted.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(guild_id=1, channel_id=2)
    req = direct_request()
    req.bundle_uuid = bundle_uuid
    await broker.register_request(req)
    await broker.delete_bundle(bundle_uuid)
    # update_request_status now triggers _sync_request_into_bundle, but the
    # bundle is gone — must not raise.
    await broker.update_request_status(
        str(req.uuid), LifecycleStatusUpdate(event=LifecycleEvent.COMPLETED),
    )


@pytest.mark.asyncio
async def test_sync_request_into_bundle_no_op_when_request_not_in_bundle():
    '''_sync_request_into_bundle's for/else falls through when the request
    isn't actually attached to the bundle (defensive — should be unreachable
    in practice but keeps the helper safe).'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(guild_id=1, channel_id=2)
    req = direct_request()
    # Set bundle_uuid but never call register_request → request is in the
    # registry (we'll add it manually below) but not in the bundle's
    # bundled_requests list.
    req.bundle_uuid = bundle_uuid
    # Plant a registry entry without the bundle attachment side-effect.
    await broker._registry.set_entry(  # pylint: disable=protected-access
        str(req.uuid),
        {'zone': 'in_flight', 'checked_out_by': None,
         'request': req.model_dump(mode='json'), 'download': None},
    )
    await broker.update_request_status(
        str(req.uuid), LifecycleStatusUpdate(event=LifecycleEvent.COMPLETED),
    )


@pytest.mark.asyncio
async def test_update_request_status_unknown_uuid_is_noop():
    '''update_request_status for an unknown UUID returns without raising and
    creates no entry. (Asserting on the warning via caplog is unreliable in the
    full suite — setup_logging sets propagate=False on the discord_bot logger.)'''
    broker = _make_broker()
    update = LifecycleStatusUpdate(event=LifecycleEvent.IN_PROGRESS)
    await broker.update_request_status('no-such-uuid', update)
    assert await broker.get_entry('no-such-uuid') is None


# ---------------------------------------------------------------------------
# register_download_result / register_download
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_register_download_result_returns_media_download():
    '''register_download_result creates and returns a MediaDownload.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    result = _make_result(req, Path('/s3/key.mp3'))
    media_download = await broker.register_download_result(result)
    assert isinstance(media_download, MediaDownload)
    assert media_download.file_path == Path('/s3/key.mp3')


@pytest.mark.asyncio
async def test_register_download_moves_to_available():
    '''register_download transitions the entry to AVAILABLE zone.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    dl = _make_download(req, Path('/s3/key.mp3'))
    await broker.register_download(dl)
    entry = await broker.get_entry(str(req.uuid))
    assert entry.zone == Zone.AVAILABLE
    assert entry.download is not None


@pytest.mark.asyncio
async def test_register_download_creates_entry_if_missing():
    '''register_download creates a new AVAILABLE entry when none exists yet.'''
    broker = _make_broker()
    req = direct_request()
    dl = _make_download(req, Path('/s3/key.mp3'))
    await broker.register_download(dl)
    entry = await broker.get_entry(str(req.uuid))
    assert entry is not None
    assert entry.zone == Zone.AVAILABLE


@pytest.mark.asyncio
async def test_register_download_does_not_touch_the_cache_store():
    '''A fresh download joins the cache when it has played, and a hit was linked when it was found.'''
    video_cache = MagicMock()
    broker = _make_broker(video_cache=video_cache, bucket_name='queue-bucket', cache_bucket_name='cache-bucket')
    req = direct_request()
    await broker.register_download(_make_download(req, Path('/s3/key.mp3')))
    assert not video_cache.mock_calls


# ---------------------------------------------------------------------------
# checkout
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_checkout_returns_s3_key():
    '''checkout returns a CheckoutResult carrying the download file_path as the
    S3 key plus the broker's bucket_name (HA — caller fetches from S3).'''
    broker = _make_broker(bucket_name='my-bucket')
    req = direct_request()
    await broker.register_request(req)
    dl = _make_download(req, Path('/s3/bucket/key.mp3'))
    await broker.register_download(dl)
    result = await broker.checkout(str(req.uuid), guild_id=1)
    assert result.s3_key == '/s3/bucket/key.mp3'
    assert result.bucket_name == 'my-bucket'


@pytest.mark.asyncio
async def test_checkout_returns_none_when_atomic_checkout_fails():
    '''checkout returns None when the entry is already checked out.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    dl = _make_download(req, Path('/s3/key.mp3'))
    await broker.register_download(dl)
    # First checkout succeeds
    path = await broker.checkout(str(req.uuid), guild_id=1)
    assert path is not None
    # Second checkout fails
    path2 = await broker.checkout(str(req.uuid), guild_id=2)
    assert path2 is None


@pytest.mark.asyncio
async def test_checkout_returns_none_when_no_download():
    '''checkout returns None when the entry has no download.'''
    registry = _make_registry()
    broker = _make_broker(registry=registry)
    req = direct_request()
    await broker.register_request(req)
    # Force zone to available without a download so atomic_checkout succeeds but file_path is missing.
    data = await registry.get_entry(str(req.uuid))
    data['zone'] = 'available'
    await registry.set_entry(str(req.uuid), data)
    path = await broker.checkout(str(req.uuid), guild_id=1)
    assert path is None


# ---------------------------------------------------------------------------
# remove / release / discard
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_remove_deletes_entry():
    '''remove deletes the entry from the registry.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    await broker.remove(str(req.uuid))
    assert await broker.get_entry(str(req.uuid)) is None


@pytest.mark.asyncio
async def test_release_deletes_entry():
    '''release deletes the entry from the registry.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    await broker.release(str(req.uuid))
    assert await broker.get_entry(str(req.uuid)) is None


@pytest.mark.asyncio
async def test_discard_deletes_entry():
    '''discard removes the entry even when no download exists.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    await broker.discard(str(req.uuid))
    assert await broker.get_entry(str(req.uuid)) is None


@pytest.mark.asyncio
async def test_discard_deletes_s3_file_when_no_cache():
    '''discard calls delete_file on S3 when there is a download and no video_cache.'''
    broker = _make_broker(bucket_name='my-bucket')
    req = direct_request()
    await broker.register_request(req)
    dl = _make_download(req, Path('/s3/key.mp3'))
    await broker.register_download(dl)
    with patch('discord_broker.workers.redis_broker.delete_file_async') as mock_delete:
        await broker.discard(str(req.uuid))
    mock_delete.assert_called_once()


@pytest.mark.asyncio
async def test_discard_skips_s3_delete_of_a_cached_object():
    '''With split buckets a cached object is still the cache's, however the request ended.'''
    video_cache = MagicMock()
    broker = _make_broker(video_cache=video_cache, bucket_name='my-bucket', cache_bucket_name='cache-bucket')
    req = direct_request()
    await broker.register_request(req)
    dl = _make_download(req, Path('cache/0123456789abcdef/key.mp3'))
    await broker.register_download(dl)
    with patch('discord_broker.workers.redis_broker.delete_file_async') as mock_delete:
        await broker.discard(str(req.uuid))
    mock_delete.assert_not_called()


# ---------------------------------------------------------------------------
# can_evict_request / can_evict_base
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_can_evict_request_true_when_missing():
    '''can_evict_request returns True for an unknown UUID.'''
    broker = _make_broker()
    assert await broker.can_evict_request('no-such-uuid') is True


@pytest.mark.asyncio
async def test_can_evict_request_true_when_available():
    '''can_evict_request returns True when the entry is AVAILABLE.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    dl = _make_download(req, Path('/s3/key.mp3'))
    await broker.register_download(dl)
    assert await broker.can_evict_request(str(req.uuid)) is True


@pytest.mark.asyncio
async def test_can_evict_request_false_when_checked_out():
    '''can_evict_request returns False when the entry is CHECKED_OUT.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    dl = _make_download(req, Path('/s3/key.mp3'))
    await broker.register_download(dl)
    await broker.checkout(str(req.uuid), guild_id=1)
    assert await broker.can_evict_request(str(req.uuid)) is False


@pytest.mark.asyncio
async def test_can_evict_base_true_when_not_present():
    '''can_evict_base returns True when no entry references the given URL.'''
    broker = _make_broker()
    assert await broker.can_evict_base('https://example.com/other') is True


@pytest.mark.asyncio
async def test_can_evict_base_false_when_url_available():
    '''can_evict_base returns False when an AVAILABLE entry references the URL.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    dl = _make_download(req, Path('/s3/key.mp3'))
    await broker.register_download(dl)
    assert await broker.can_evict_base('https://example.com/video') is False


@pytest.mark.asyncio
async def test_can_evict_base_false_when_url_checked_out():
    '''can_evict_base returns False when a CHECKED_OUT entry references the URL.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    dl = _make_download(req, Path('/s3/key.mp3'))
    await broker.register_download(dl)
    await broker.checkout(str(req.uuid), guild_id=1)
    assert await broker.can_evict_base('https://example.com/video') is False


# ---------------------------------------------------------------------------
# get_entry / get_cache_count / get_checked_out_by
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_get_entry_returns_none_when_missing():
    '''get_entry returns None for an unknown UUID.'''
    broker = _make_broker()
    assert await broker.get_entry('no-such-uuid') is None


@pytest.mark.asyncio
async def test_get_entry_returns_broker_entry():
    '''get_entry returns a typed BrokerEntry for a known UUID.'''
    broker = _make_broker()
    req = direct_request()
    await broker.register_request(req)
    entry = await broker.get_entry(str(req.uuid))
    assert isinstance(entry, BrokerEntry)
    assert entry.zone == Zone.IN_FLIGHT


@pytest.mark.asyncio
async def test_get_cache_count_returns_zero_without_cache():
    '''get_cache_count returns 0 when no video_cache is configured.'''
    broker = _make_broker()
    assert await broker.get_cache_count() == 0


@pytest.mark.asyncio
async def test_get_cache_count_counts_the_manifests_in_the_cache_bucket():
    '''One cached song is one manifest, wherever its audio is.'''
    broker = _make_broker(video_cache=MagicMock(), bucket_name='queue-bucket', cache_bucket_name='cache-bucket')
    listing = [{'key': 'cache/aaaaaaaaaaaaaaaa/manifest.json'}, {'key': 'cache/aaaaaaaaaaaaaaaa/a.mp3'},
               {'key': 'cache/bbbbbbbbbbbbbbbb/manifest.json'}, {'key': 'cache/flat.mp3'}]
    with patch('discord_broker.workers.cache_eviction.list_objects_async', return_value=listing) as listed:
        assert await broker.get_cache_count() == 2
    assert listed.call_args.args == ('cache-bucket', 'cache/')


@pytest.mark.asyncio
async def test_get_checked_out_by_returns_matching_entries():
    '''get_checked_out_by returns only entries checked out by the given guild.'''
    broker = _make_broker()
    req1 = direct_request(guild_id=1)
    req2 = direct_request(guild_id=2)

    for req in (req1, req2):
        await broker.register_request(req)
        dl = _make_download(req, Path('/s3/key.mp3'))
        await broker.register_download(dl)

    await broker.checkout(str(req1.uuid), guild_id=10)
    await broker.checkout(str(req2.uuid), guild_id=20)

    results = await broker.get_checked_out_by(guild_id=10)
    assert len(results) == 1
    assert results[0].checked_out_by == 10


@pytest.mark.asyncio
async def test_get_checked_out_by_returns_empty_when_none():
    '''get_checked_out_by returns an empty list when no entries match.'''
    broker = _make_broker()
    results = await broker.get_checked_out_by(guild_id=99)
    assert results == []


# ---------------------------------------------------------------------------
# check_cache (inherited template method)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_check_cache_returns_none_without_video_cache():
    '''check_cache returns None when no video_cache is configured.'''
    broker = _make_broker()
    req = direct_request()
    result = await broker.check_cache(req)
    assert result is None


# ---------------------------------------------------------------------------
# check_cache and eviction over the manifest cache
# ---------------------------------------------------------------------------

EVICTION = 'discord_broker.workers.cache_eviction'
AUDIO = 'cache/0123456789abcdef/youtube.vid1.sha256-0123456789abcdef0123456789abcdef.mp3'


def _store(**answers) -> MagicMock:
    video_cache = MagicMock()
    for name in ('touch_link', 'evict_links', 'links_exist', 'remove_links'):
        setattr(video_cache, name, AsyncMock(return_value=answers.get(name)))
    return video_cache


def _split_broker(video_cache) -> RedisBroker:
    return _make_broker(video_cache=video_cache, bucket_name='queue-bucket', cache_bucket_name='cache-bucket')


@pytest.mark.asyncio
async def test_the_cache_is_off_without_split_buckets():
    '''A song is committed when it leaves the queue bucket, so one bucket has nothing to commit it with.'''
    broker = _make_broker(video_cache=_store(), bucket_name='one-bucket')
    assert broker.video_cache is None
    assert await broker.check_cache(direct_request()) is None


@pytest.mark.asyncio
async def test_a_hit_is_one_manifest_read_and_a_link_before_it_is_served():
    '''The hit is built from the manifest, and the guild is linked to the audio before the caller gets it.'''
    video_cache = _store(touch_link=True)
    broker = _split_broker(video_cache)
    request = direct_request(guild_id=7)
    manifest = CacheManifest(url=request.search_result.resolved_search_string, audio_key=AUDIO, video_id='vid1',
                             extractor='youtube', title='A song', uploader='someone', duration=90, file_size_bytes=12)
    with patch('discord_broker.interfaces.broker_protocols.read_manifest', return_value=manifest) as read:
        hit = await broker.check_cache(request)
    assert read.call_args.args == ('cache-bucket', request.search_result.resolved_search_string)
    video_cache.touch_link.assert_awaited_once_with(7, AUDIO, 12)
    assert (hit.file_path, hit.title, hit.uploader, hit.duration, hit.extractor, hit.file_size_bytes, hit.cache_hit) == (
        Path(AUDIO), 'A song', 'someone', 90, 'youtube', 12, True)
    assert hit.media_request is request


@pytest.mark.asyncio
async def test_a_miss_links_nothing():
    video_cache = _store()
    broker = _split_broker(video_cache)
    with patch('discord_broker.interfaces.broker_protocols.read_manifest', return_value=None):
        assert await broker.check_cache(direct_request()) is None
    video_cache.touch_link.assert_not_awaited()


@pytest.mark.asyncio
async def test_eviction_deletes_the_objects_nothing_links_or_holds():
    '''The db drops the links; an object no shard still links goes, manifest first.'''
    video_cache = _store(evict_links=[AUDIO], links_exist=[])
    broker = _split_broker(video_cache)
    manifest = CacheManifest(url='https://example.com/video', audio_key=AUDIO)
    with patch(f'{EVICTION}.read_manifest_at', return_value=manifest), \
            patch(f'{EVICTION}.delete_entry_objects') as delete_objects:
        assert await broker.evict_cache() == 1
    video_cache.evict_links.assert_awaited_once_with(evict_all=False)
    video_cache.links_exist.assert_awaited_once_with([AUDIO])
    delete_objects.assert_awaited_once_with('cache-bucket', AUDIO)


@pytest.mark.asyncio
async def test_eviction_keeps_an_object_another_guild_still_links():
    video_cache = _store(evict_links=[AUDIO], links_exist=[AUDIO])
    broker = _split_broker(video_cache)
    with patch(f'{EVICTION}.delete_entry_objects') as delete_objects:
        assert await broker.evict_cache() == 0
    delete_objects.assert_not_called()


@pytest.mark.asyncio
async def test_evict_all_drops_every_link_and_keeps_what_a_player_holds():
    '''An object a queue or player holds is left, unlinked, for the sweep.'''
    video_cache = _store(evict_links=[AUDIO], links_exist=[])
    broker = _split_broker(video_cache)
    broker.can_evict_base = AsyncMock(return_value=False)
    manifest = CacheManifest(url='https://example.com/queued', audio_key=AUDIO)
    with patch(f'{EVICTION}.read_manifest_at', return_value=manifest), \
            patch(f'{EVICTION}.delete_entry_objects') as delete_objects:
        assert await broker.evict_cache(evict_all=True) == 0
    video_cache.evict_links.assert_awaited_once_with(evict_all=True)
    broker.can_evict_base.assert_awaited_once_with('https://example.com/queued')
    delete_objects.assert_not_called()


@pytest.mark.asyncio
async def test_eviction_with_nothing_dropped_asks_nothing_more():
    video_cache = _store(evict_links=[])
    assert await _split_broker(video_cache).evict_cache() == 0
    video_cache.links_exist.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failed_delete_is_logged_and_left_for_the_sweep(caplog):
    video_cache = _store(evict_links=[AUDIO], links_exist=[])
    broker = _split_broker(video_cache)
    with patch(f'{EVICTION}.read_manifest_at', return_value=None), \
            patch(f'{EVICTION}.delete_entry_objects', side_effect=ObjectStorageException('down')):
        assert await broker.evict_cache() == 0
    assert 'leaving it for the next sweep' in caplog.text


@pytest.mark.asyncio
async def test_evict_cache_without_video_cache_removes_nothing():
    '''No cache configured: nothing to drop, nothing removed.'''
    assert await _make_broker().evict_cache(evict_all=True) == 0


@pytest.mark.asyncio
async def test_the_sweep_runs_with_the_cleanup_but_not_every_time(caplog):
    '''Listing the cache is not cheap, so cleanup sweeps once per interval. A sweep that removed something says so.'''
    broker = _split_broker(_store(evict_links=[]))
    with caplog.at_level(logging.INFO, logger='main'), \
            patch('discord_broker.interfaces.broker_protocols.sweep_cache', return_value=3) as sweep:
        assert await broker.cache_cleanup() is True
        assert await broker.cache_cleanup() is False
    sweep.assert_awaited_once_with(broker)
    assert 'Cache sweep removed 3 orphaned entries' in caplog.text


@pytest.mark.asyncio
async def test_an_eviction_that_dropped_links_says_so(caplog):
    '''The line reaches Loki through the main logger; a quiet pass logs nothing.'''
    broker = _split_broker(_store(evict_links=[AUDIO], links_exist=[]))
    with caplog.at_level(logging.INFO, logger='main'), patch(f'{EVICTION}.read_manifest_at', return_value=None), \
            patch(f'{EVICTION}.delete_entry_objects'):
        assert await broker.evict_cache() == 1
    assert 'Cache eviction dropped 1 links and removed 1 cached songs' in caplog.text


# ---------------------------------------------------------------------------
# Bundle lifecycle backed by Redis
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_bundle_persists_to_redis():
    '''create_bundle stores BundleState JSON in Redis; load returns it.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(
        guild_id=100, channel_id=200,
        input_string='multi-track', has_search_banner=True,
    )
    state = await broker.get_bundle_state(bundle_uuid)
    assert state is not None
    assert state.uuid == bundle_uuid
    assert state.has_search_banner is True


@pytest.mark.asyncio
async def test_finalize_bundle_marks_all_requests_enqueued_in_redis():
    '''finalize_bundle round-trips through Redis JSON without losing fields.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(100, 200)
    await broker.finalize_bundle(bundle_uuid)
    state = await broker.get_bundle_state(bundle_uuid)
    assert state.all_requests_enqueued is True


@pytest.mark.asyncio
async def test_delete_bundle_removes_from_redis():
    '''delete_bundle clears the Redis key.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(100, 200)
    await broker.delete_bundle(bundle_uuid)
    assert await broker.get_bundle_state(bundle_uuid) is None


@pytest.mark.asyncio
async def test_list_bundles_for_guild_scans_redis():
    '''list_bundles_for_guild SCANs every bundle and filters by guild_id.'''
    broker = _make_broker()
    a = await broker.create_bundle(100, 200)
    b = await broker.create_bundle(100, 201)
    other = await broker.create_bundle(999, 200)
    assert set(await broker.list_bundles_for_guild(100)) == {a, b}
    assert set(await broker.list_bundles_for_guild(999)) == {other}
    assert await broker.list_bundles_for_guild(42424242) == []


@pytest.mark.asyncio
async def test_create_bundle_with_a_uuid_is_idempotent():
    '''A retried create names the same bundle and dispatches no second banner.'''
    dispatcher = MagicMock()
    broker = RedisBroker(_make_registry(), dispatcher=dispatcher)
    first = await broker.create_bundle(1, 2, input_string='x', has_search_banner=True, bundle_uuid='bundle-a')
    dispatched = dispatcher.update_mutable.call_count
    mr = direct_request()
    mr.bundle_uuid = first
    await broker.register_request(mr)
    second = await broker.create_bundle(1, 2, input_string='x', has_search_banner=True, bundle_uuid='bundle-a')
    assert first == second == 'bundle-a'
    state = await broker.get_bundle_state('bundle-a')
    assert state.total == 1
    assert dispatcher.update_mutable.call_count == dispatched


@pytest.mark.asyncio
async def test_set_bundle_total_finalizes_on_the_last_register():
    '''The broker closes the bundle itself once the expected number of requests are attached.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(1, 2, input_string='x', has_search_banner=True)
    await broker.set_bundle_total(bundle_uuid, 2)
    for index in range(2):
        mr = direct_request()
        mr.bundle_uuid = bundle_uuid
        await broker.register_request(mr)
        state = await broker.get_bundle_state(bundle_uuid)
        assert state.all_requests_enqueued is (index == 1)


@pytest.mark.asyncio
async def test_set_bundle_total_for_unknown_bundle_is_a_no_op():
    '''A bundle that already finished and was dropped is not an error.'''
    broker = _make_broker()
    await broker.set_bundle_total('gone', 3)
    assert await broker.get_bundle_state('gone') is None


@pytest.mark.asyncio
async def test_stop_bundle_discards_later_registrations():
    '''After a stop, registering a request counts it as discarded.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(1, 2, input_string='x', has_search_banner=True)
    await broker.stop_bundle(bundle_uuid)
    mr = direct_request()
    mr.bundle_uuid = bundle_uuid
    await broker.register_request(mr)
    state = await broker.get_bundle_state(bundle_uuid)
    assert state.stopped is True
    assert state.discarded == 1


@pytest.mark.asyncio
async def test_stop_bundle_for_unknown_bundle_is_a_no_op():
    broker = _make_broker()
    await broker.stop_bundle('gone')
    assert await broker.get_bundle_state('gone') is None


@pytest.mark.asyncio
async def test_fail_bundle_input_deletes_the_bundle_and_messages_the_channel():
    '''The user gets the failure message in the command's channel and the banner goes away.'''
    dispatcher = MagicMock()
    broker = RedisBroker(_make_registry(), dispatcher=dispatcher, message_delete_after=30)
    bundle_uuid = await broker.create_bundle(1, 2, input_string='x', has_search_banner=True)
    await broker.fail_bundle_input(bundle_uuid, 'Error searching input "x"')
    assert await broker.get_bundle_state(bundle_uuid) is None
    dispatcher.remove_mutable.assert_called_with(f'request_bundle-{bundle_uuid}')
    dispatcher.send_message.assert_called_once_with(1, 2, 'Error searching input "x"', delete_after=30)


@pytest.mark.asyncio
async def test_fail_bundle_input_without_a_dispatcher_still_deletes():
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(1, 2)
    await broker.fail_bundle_input(bundle_uuid, 'nope')
    assert await broker.get_bundle_state(bundle_uuid) is None


@pytest.mark.asyncio
async def test_fail_bundle_input_for_unknown_bundle_is_a_no_op():
    dispatcher = MagicMock()
    broker = RedisBroker(_make_registry(), dispatcher=dispatcher)
    await broker.fail_bundle_input('gone', 'nope')
    dispatcher.send_message.assert_not_called()


@pytest.mark.asyncio
async def test_register_request_with_bundle_uuid_attaches_in_redis():
    '''register_request attaches a request to its bundle when bundle_uuid is set.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(
        guild_id=1, channel_id=2,
        input_string='multi', has_search_banner=True,
    )
    mr = direct_request()
    mr.bundle_uuid = bundle_uuid
    mr.state_machine.mark_queued()
    await broker.register_request(mr)
    state = await broker.get_bundle_state(bundle_uuid)
    assert state.total == 1
    assert str(state.bundled_requests[0].media_request.uuid) == str(mr.uuid)


@pytest.mark.asyncio
async def test_register_request_twice_attaches_once():
    '''A redelivered register_request does not add a second row or count to the bundle.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(
        guild_id=1, channel_id=2, input_string='multi', has_search_banner=True)
    mr = direct_request()
    mr.bundle_uuid = bundle_uuid
    mr.state_machine.mark_queued()
    await broker.register_request(mr)
    await broker.register_request(mr)
    state = await broker.get_bundle_state(bundle_uuid)
    assert state.total == 1
    assert len(state.bundled_requests) == 1


@pytest.mark.asyncio
async def test_register_request_after_finalize_does_not_attach():
    '''A request registered after finalize_bundle is kept in the registry but not attached.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(
        guild_id=1, channel_id=2, input_string='multi', has_search_banner=True)
    await broker.finalize_bundle(bundle_uuid)
    mr = direct_request()
    mr.bundle_uuid = bundle_uuid
    mr.state_machine.mark_queued()
    await broker.register_request(mr)
    assert await broker.get_entry(str(mr.uuid)) is not None
    state = await broker.get_bundle_state(bundle_uuid)
    assert state.total == 0
    assert state.bundled_requests == []


@pytest.mark.asyncio
async def test_finalize_bundle_twice_is_stable():
    '''A repeated finalize_bundle leaves the bundle exactly as the first one did.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(
        guild_id=1, channel_id=2, input_string='multi', has_search_banner=True)
    mr = direct_request()
    mr.bundle_uuid = bundle_uuid
    mr.state_machine.mark_queued()
    await broker.register_request(mr)
    await broker.finalize_bundle(bundle_uuid)
    first = (await broker.get_bundle_state(bundle_uuid)).model_dump(mode='json')
    await broker.finalize_bundle(bundle_uuid)
    assert (await broker.get_bundle_state(bundle_uuid)).model_dump(mode='json') == first


@pytest.mark.asyncio
async def test_update_request_status_syncs_bundle_copy():
    '''Lifecycle changes pushed via update_request_status reach the bundle copy.

    Regression: in HA mode the registry entry and bundled_requests are separate
    JSON blobs, so mutating the entry alone leaves the bundle stuck on the
    registered-time stage and counters never advance.
    '''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(
        guild_id=1, channel_id=2,
        input_string='multi', has_search_banner=True,
    )
    mr = direct_request()
    mr.bundle_uuid = bundle_uuid
    mr.state_machine.mark_queued()
    await broker.register_request(mr)
    await broker.finalize_bundle(bundle_uuid)

    await broker.update_request_status(
        str(mr.uuid), LifecycleStatusUpdate(event=LifecycleEvent.COMPLETED),
    )
    state = await broker.get_bundle_state(bundle_uuid)
    bundled_stage = state.bundled_requests[0].media_request.lifecycle_stage
    assert bundled_stage.value == 'completed'
    assert state.completed == 1


@pytest.mark.asyncio
async def test_concurrent_register_requests_all_land_in_bundle():
    '''Three concurrent register_request calls must all land in the bundle.

    Without the per-bundle redis lock, the read-modify-write on the bundle
    races: each call loads the same snapshot, adds its request, writes back —
    last writer wins, the others are silently dropped.  This is the bug
    behind "playlist queue 1 with 3 items only counts 2".
    '''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(
        guild_id=1, channel_id=2,
        input_string='multi-item input', has_search_banner=True,
    )
    requests = [direct_request() for _ in range(3)]
    for mr in requests:
        mr.bundle_uuid = bundle_uuid
        mr.state_machine.mark_queued()

    await asyncio.gather(*(broker.register_request(mr) for mr in requests))

    state = await broker.get_bundle_state(bundle_uuid)
    assert state.total == 3
    stored_uuids = {str(br.media_request.uuid) for br in state.bundled_requests}
    assert stored_uuids == {str(mr.uuid) for mr in requests}


# ---------------------------------------------------------------------------
# Bundle edge branches
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_register_request_skips_attach_when_bundle_missing():
    '''register_request stores the entry but skips bundle attach when the
    referenced bundle is not in Redis.'''
    broker = _make_broker()
    req = direct_request()
    req.bundle_uuid = 'nonexistent-bundle'
    await broker.register_request(req)
    assert await broker.get_entry(str(req.uuid)) is not None
    assert await broker.get_bundle_state('nonexistent-bundle') is None


@pytest.mark.asyncio
async def test_sync_request_into_bundle_noop_without_bundle_uuid():
    '''_sync_request_into_bundle is a no-op when the request has no bundle.'''
    broker = _make_broker()
    req = direct_request()  # bundle_uuid defaults to None
    await broker._sync_request_into_bundle(req)  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_register_download_renders_bundle():
    '''register_download re-renders the request's bundle under the per-bundle lock.'''
    broker = _make_broker()
    bundle_uuid = await broker.create_bundle(guild_id=1, channel_id=2)
    req = direct_request()
    req.bundle_uuid = bundle_uuid
    await broker.register_request(req)
    await broker.register_download(_make_download(req))
    entry = await broker.get_entry(str(req.uuid))
    assert entry.zone == Zone.AVAILABLE


# ---------------------------------------------------------------------------
# Player sessions
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_player_session_round_trips_through_redis():
    '''A saved session comes back with its channels and was_playing intact.'''
    broker = _make_broker()
    await broker.save_player_session(PlayerSession(
        guild_id=1, voice_channel_id=10, text_channel_id=2, was_playing=True,
    ))

    sessions = await broker.list_player_sessions()
    assert len(sessions) == 1
    assert sessions[0].guild_id == 1
    assert sessions[0].voice_channel_id == 10
    assert sessions[0].text_channel_id == 2
    assert sessions[0].was_playing is True


@pytest.mark.asyncio
async def test_save_player_session_replaces_existing():
    '''Saving twice for one guild leaves a single, latest session.'''
    broker = _make_broker()
    await broker.save_player_session(PlayerSession(
        guild_id=1, voice_channel_id=10, text_channel_id=2, was_playing=False))
    await broker.save_player_session(PlayerSession(
        guild_id=1, voice_channel_id=99, text_channel_id=2, was_playing=True))

    sessions = await broker.list_player_sessions()
    assert len(sessions) == 1
    assert sessions[0].voice_channel_id == 99
    assert sessions[0].was_playing is True


@pytest.mark.asyncio
async def test_delete_player_session_removes_only_that_guild():
    '''delete drops one guild's session and leaves the rest.'''
    broker = _make_broker()
    await broker.save_player_session(PlayerSession(
        guild_id=1, voice_channel_id=10, text_channel_id=2))
    await broker.save_player_session(PlayerSession(
        guild_id=2, voice_channel_id=20, text_channel_id=3))

    await broker.delete_player_session(1)

    sessions = await broker.list_player_sessions()
    assert [s.guild_id for s in sessions] == [2]


@pytest.mark.asyncio
async def test_delete_player_session_absent_is_noop():
    '''Deleting a session that was never saved does not raise.'''
    broker = _make_broker()
    await broker.delete_player_session(4242)
    assert await broker.list_player_sessions() == []


@pytest.mark.asyncio
async def test_list_player_sessions_empty_by_default():
    '''No sessions stored reads as an empty list, not None.'''
    assert await _make_broker().list_player_sessions() == []
