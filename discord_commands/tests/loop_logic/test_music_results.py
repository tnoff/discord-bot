import asyncio
from logging import getLogger
from unittest.mock import AsyncMock, MagicMock

import pytest

from discord_core.types.download import DownloadErrorType, DownloadResult, DownloadStatus, LifecycleEvent
from discord_core.types.search_resolution import SearchResolution

from discord_commands.loop_logic.music_results import MusicResultsLoop
from testing.fakes.broker_mock import enqueue_broker_mock
from testing.helpers import fake_context, fake_media_download, fake_source_dict  #pylint:disable=unused-import


def make_loop(enqueue_result='ok', live_player=True):
    events = []
    broker = enqueue_broker_mock(enqueue_result)
    broker.cache_cleanup = AsyncMock()
    enqueue = MagicMock()
    enqueue.push_state = AsyncMock(side_effect=lambda _request, event, **_details: events.append(event))
    gateway = MagicMock()
    gateway.has_live_player = AsyncMock(return_value=live_player)
    gateway.add_cached = AsyncMock(return_value=True)
    store = MagicMock()
    store.delete_item = AsyncMock()
    loop = MusicResultsLoop(getLogger('test'), broker, MagicMock(), enqueue, gateway, store, {})
    return loop, broker, enqueue, gateway, store, events


@pytest.mark.asyncio
async def test_requeue_search_result_logs_when_the_broker_is_down():
    loop, broker, _, _, _, _ = make_loop()
    broker.register_search_result = AsyncMock(side_effect=RuntimeError('down'))
    await loop.requeue_search_result(MagicMock())


def download_result(fake_context, success=True, history_item=None):  #pylint:disable=redefined-outer-name
    request = fake_source_dict(fake_context)
    request.history_playlist_item_id = history_item
    status = DownloadStatus(success=success, error_type=None if success else DownloadErrorType.PRIVATE_VIDEO,
                            user_message=None if success else 'nope')
    return DownloadResult(status=status, media_request=request, ytdlp_data={'title': 't'}, file_name=None)


@pytest.mark.asyncio
async def test_terminal_failure_drops_the_history_item(fake_context):  #pylint:disable=redefined-outer-name
    loop, _, _, gateway, store, events = make_loop()
    await loop.process_download_result(download_result(fake_context, success=False, history_item=9))
    assert events == [LifecycleEvent.FAILED]
    store.delete_item.assert_awaited_once_with(9)
    gateway.add_cached.assert_not_called()


@pytest.mark.asyncio
async def test_result_for_a_gone_player_is_discarded(fake_context):  #pylint:disable=redefined-outer-name
    loop, broker, _, gateway, _, events = make_loop(live_player=False)
    await loop.process_download_result(download_result(fake_context))
    assert events == [LifecycleEvent.DISCARDED]
    gateway.add_cached.assert_not_called()
    broker.cache_cleanup.assert_not_called()


@pytest.mark.asyncio
async def test_result_for_a_live_player_is_queued(fake_context):  #pylint:disable=redefined-outer-name
    loop, broker, _, gateway, _, _ = make_loop()
    await loop.process_download_result(download_result(fake_context))
    gateway.add_cached.assert_awaited_once()
    broker.cache_cleanup.assert_awaited_once()


async def _cancel_while(awaitable_factory, started):
    '''Run the coroutine until ``started`` is set, then cancel it, as the pod's drain does.'''
    task = asyncio.create_task(awaitable_factory())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def _hang(started):
    async def hang(*_args, **_kwargs):
        started.set()
        await asyncio.Event().wait()
    return hang


@pytest.mark.asyncio
async def test_a_download_result_cancelled_before_the_player_has_it_is_put_back(fake_context):  #pylint:disable=redefined-outer-name
    loop, broker, _, gateway, _, _ = make_loop()
    broker.register_download_result = AsyncMock()
    started = asyncio.Event()
    gateway.add_cached = AsyncMock(side_effect=_hang(started))
    result = download_result(fake_context)

    await _cancel_while(lambda: loop.process_download_result(result), started)

    broker.register_download_result.assert_awaited_once_with(result)


@pytest.mark.asyncio
async def test_a_download_result_cancelled_after_the_player_has_it_is_not_put_back(fake_context):  #pylint:disable=redefined-outer-name
    '''Putting it back now would queue the track twice.'''
    loop, broker, _, _, _, _ = make_loop()
    broker.register_download_result = AsyncMock()
    started = asyncio.Event()
    broker.cache_cleanup = AsyncMock(side_effect=_hang(started))

    await _cancel_while(lambda: loop.process_download_result(download_result(fake_context)), started)

    broker.register_download_result.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_download_result_that_cannot_be_put_back_is_logged_as_lost(fake_context, caplog):  #pylint:disable=redefined-outer-name
    loop, broker, _, _, _, _ = make_loop()
    broker.register_download_result = AsyncMock(side_effect=RuntimeError('down'))
    result = download_result(fake_context)
    await loop.requeue_download_result(result)
    assert 'the request is lost' in caplog.text


@pytest.mark.asyncio
async def test_a_search_result_cancelled_before_the_download_submit_lands_is_put_back(fake_context):  #pylint:disable=redefined-outer-name
    loop, broker, enqueue, _, _, _ = make_loop()
    broker.register_search_result = AsyncMock()
    enqueue.enqueue_from_cache = AsyncMock(return_value=False)
    started = asyncio.Event()
    loop.download_client.submit = AsyncMock(side_effect=_hang(started))
    resolution = SearchResolution(media_request=fake_source_dict(fake_context))

    await _cancel_while(lambda: loop.process_search_result(resolution), started)

    broker.register_search_result.assert_awaited_once_with(resolution)
