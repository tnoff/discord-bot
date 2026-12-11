from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock

import pytest

from discord_commands.utils.media_enqueuer import MediaEnqueuer

from testing.fakes.search_pipeline_fakes import (create_test_media_request, create_test_playlist_add_request,
                                               make_broker_bundle)
from testing.helpers import fake_media_download
from testing.helpers import fake_context  #pylint:disable=unused-import
from testing.db_helpers import fake_engine, fake_stores  #pylint:disable=unused-import
from testing.results_pod import ResultsPod


@pytest.mark.asyncio()
async def test_enqueue_media_download_from_cache_cache_miss(mocker, fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    """enqueue_from_cache returns False on a cache miss"""
    pod = ResultsPod(fake_context, fake_stores)
    media_request = create_test_media_request(fake_context)
    await make_broker_bundle(pod, fake_context, request=media_request)
    mocker.patch.object(pod.broker_client, 'check_cache', new=AsyncMock(return_value=None))

    assert await pod.enqueuer.enqueue_from_cache(media_request) is False


@pytest.mark.asyncio()
async def test_enqueue_media_download_from_cache_cache_hit_player(mocker, fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    """A cache hit is handed to the guild's player"""
    pod = ResultsPod(fake_context, fake_stores)
    media_request = create_test_media_request(fake_context)
    await make_broker_bundle(pod, fake_context, request=media_request)
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as cached_download:
            mocker.patch.object(pod.broker_client, 'check_cache', new=AsyncMock(return_value=cached_download))
            add_cached = mocker.patch.object(pod.player_gateway, 'add_cached', new=AsyncMock(return_value=True))

            assert await pod.enqueuer.enqueue_from_cache(media_request) is True
            add_cached.assert_awaited_once_with(fake_context['guild'].id, cached_download)


@pytest.mark.asyncio()
async def test_enqueue_media_download_from_cache_playlist_addition(mocker, fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    """A cache hit for a playlist addition adds the item and skips the player"""
    pod = ResultsPod(fake_context, fake_stores)
    media_request = create_test_playlist_add_request(fake_context, playlist_id=456)
    await make_broker_bundle(pod, fake_context, request=media_request)
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as cached_download:
            mocker.patch.object(pod.broker_client, 'check_cache', new=AsyncMock(return_value=cached_download))
            add_item = mocker.patch.object(MediaEnqueuer, 'add_playlist_item', return_value=None)

            assert await pod.enqueuer.enqueue_from_cache(media_request) is True
            add_item.assert_called_once()
            call_request, call_result = add_item.call_args[0]
            assert call_request.playlist_id == 456
            assert call_result.webpage_url == cached_download.webpage_url
            assert call_result.title == cached_download.title
            assert call_result.uploader == cached_download.uploader
