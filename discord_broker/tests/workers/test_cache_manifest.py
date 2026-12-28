'''The manifest that finds a cached song by its URL, and the keys it lives under.'''
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from s3_client import ObjectStorageException, PreconditionFailed

from discord_core.types.media_download import MediaDownload

from discord_broker.workers.cache_manifest import (CacheManifest, audio_key_for, delete_entry_objects, entry_prefix,
                                                   manifest_key, manifest_key_for_audio, read_manifest,
                                                   read_manifest_at, write_manifest)

from testing.fakes.worker_requests import direct_request

MODULE = 'discord_broker.workers.cache_manifest'
URL = 'https://example.com/video'
AUDIO = audio_key_for(URL, 'youtube.vid.sha256-0123456789abcdef0123456789abcdef.mp3')


def _missing() -> ObjectStorageException:
    return ObjectStorageException('not found', status=404)


def test_an_entry_lives_under_a_prefix_of_the_urls_hash():
    '''Sixteen hex of the URL's SHA-256, so one URL is one directory, and the same URL is always the same one.'''
    prefix = entry_prefix(URL)
    assert prefix.startswith('cache/') and prefix.endswith('/') and len(prefix) == len('cache/') + 16 + 1
    assert entry_prefix(URL) == prefix
    assert entry_prefix(URL + '2') != prefix
    assert manifest_key(URL) == f'{prefix}manifest.json'
    assert audio_key_for(URL, 'a.mp3') == f'{prefix}a.mp3'


@pytest.mark.parametrize('key, expected', [
    (AUDIO, manifest_key(URL)),
    ('cache/flat.mp3', None),
    ('queue/aaaaaaaaaaaaaaaa/a.mp3', None),
    ('cache/aaaaaaaaaaaaaaaa/', None),
    ('cache/aaaaaaaaaaaaaaaa/b/a.mp3', None),
])
def test_the_manifest_beside_an_audio_key_is_found_from_the_key_alone(key, expected):
    assert manifest_key_for_audio(key) == expected


def test_a_manifest_round_trips_a_download_and_a_hit_is_built_from_it():
    '''What the catalog row used to supply comes back from the manifest, bound to the asking request.'''
    request = direct_request()
    download = MediaDownload(Path('queue/a.mp3'), {'id': 'vid', 'title': 'A song', 'webpage_url': URL,
                                                   'uploader': 'someone', 'duration': 90, 'extractor': 'youtube'},
                             request)
    download.file_size_bytes = 12
    manifest = CacheManifest.model_validate_json(CacheManifest.from_download(download, AUDIO).model_dump_json())
    hit = manifest.to_download(request)
    assert (hit.file_path, hit.id, hit.title, hit.uploader, hit.duration, hit.extractor, hit.webpage_url,
            hit.file_size_bytes, hit.cache_hit) == (Path(AUDIO), 'vid', 'A song', 'someone', 90, 'youtube', URL, 12, True)
    assert hit.media_request is request


@pytest.mark.asyncio
async def test_reading_a_manifest_parses_the_object():
    body = CacheManifest(url=URL, audio_key=AUDIO).model_dump_json().encode()
    with patch(f'{MODULE}.get_bytes_async', return_value=body) as get_bytes:
        assert await read_manifest('cache-bucket', URL) == CacheManifest(url=URL, audio_key=AUDIO)
    assert get_bytes.call_args.args == ('cache-bucket', manifest_key(URL))


@pytest.mark.asyncio
async def test_a_missing_manifest_is_a_quiet_miss(caplog):
    with patch(f'{MODULE}.get_bytes_async', side_effect=_missing()):
        assert await read_manifest_at('cache-bucket', manifest_key(URL)) is None
    assert not caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [ObjectStorageException('down', status=503), ObjectStorageException('timeout')])
async def test_a_manifest_that_cannot_be_read_is_a_logged_miss(failure, caplog):
    '''A lookup that fails costs a re-download, not the request.'''
    with patch(f'{MODULE}.get_bytes_async', side_effect=failure):
        assert await read_manifest_at('cache-bucket', manifest_key(URL)) is None
    assert 'Could not read the cache manifest' in caplog.text


@pytest.mark.asyncio
async def test_bytes_that_are_not_a_manifest_are_a_logged_miss(caplog):
    with patch(f'{MODULE}.get_bytes_async', return_value=b'{"nope": 1}'):
        assert await read_manifest_at('cache-bucket', manifest_key(URL)) is None
    assert 'is not a manifest' in caplog.text


@pytest.mark.asyncio
async def test_a_manifest_is_created_only_if_the_url_has_none():
    manifest = CacheManifest(url=URL, audio_key=AUDIO)
    with patch(f'{MODULE}.put_bytes_async') as put_bytes:
        assert await write_manifest('cache-bucket', manifest) is True
    assert put_bytes.call_args.args[:2] == ('cache-bucket', manifest_key(URL))
    assert put_bytes.call_args.kwargs == {'content_type': 'application/json', 'if_none_match': '*'}
    assert CacheManifest.model_validate_json(put_bytes.call_args.args[2]) == manifest


@pytest.mark.asyncio
async def test_losing_the_race_to_create_a_manifest_is_false_not_an_error():
    with patch(f'{MODULE}.put_bytes_async', side_effect=PreconditionFailed('exists', status=412)):
        assert await write_manifest('cache-bucket', CacheManifest(url=URL, audio_key=AUDIO)) is False


@pytest.mark.asyncio
async def test_an_entry_is_deleted_manifest_first():
    '''A manifest never points at a missing object.'''
    deleted = AsyncMock()
    with patch(f'{MODULE}.delete_file_async', deleted):
        await delete_entry_objects('cache-bucket', AUDIO)
    assert [call.args for call in deleted.call_args_list] == [('cache-bucket', manifest_key(URL)), ('cache-bucket', AUDIO)]


@pytest.mark.asyncio
async def test_a_flat_key_has_no_manifest_to_delete():
    deleted = AsyncMock()
    with patch(f'{MODULE}.delete_file_async', deleted):
        await delete_entry_objects('cache-bucket', 'cache/flat.mp3')
    assert [call.args for call in deleted.call_args_list] == [('cache-bucket', 'cache/flat.mp3')]
