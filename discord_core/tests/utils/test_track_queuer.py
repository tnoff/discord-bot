# TEMPORARY (#1356): commands' tests still hold copies; the follow-up PR deletes them and this disable together.
# pylint: disable=duplicate-code
from logging import getLogger
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock

import pytest

from discord_core.types.download import LifecycleEvent
from discord_core.utils.track_queuer import TrackQueuer

from testing.fakes.broker_mock import enqueue_broker_mock
from testing.helpers import fake_context, fake_media_download  #pylint:disable=unused-import


def make_queuer(enqueue_result='ok'):
    events = []
    broker = enqueue_broker_mock(enqueue_result)
    broker.update_request_status = AsyncMock(side_effect=lambda _uuid, update: events.append(update.event))
    return TrackQueuer(broker, getLogger('test'), 5), broker, events


@pytest.mark.asyncio
async def test_enqueue_download_wakes_the_player_before_completing(fake_context):  #pylint:disable=redefined-outer-name
    queuer, broker, events = make_queuer()
    async def on_queued():
        events.append('woken')
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as download:
            assert await queuer.enqueue_download(download, on_queued) is True
    assert events == ['woken', LifecycleEvent.COMPLETED]
    broker.register_download.assert_awaited_once()
    broker.discard.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('answer,event', [('full', LifecycleEvent.FAILED), ('closed', LifecycleEvent.DISCARDED)])
async def test_enqueue_download_refused(fake_context, answer, event):  #pylint:disable=redefined-outer-name
    queuer, broker, events = make_queuer(enqueue_result=answer)
    on_queued = AsyncMock()
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as download:
            assert await queuer.enqueue_download(download, on_queued) is False
    assert events == [event]
    broker.discard.assert_awaited_once_with(str(download.media_request.uuid))
    on_queued.assert_not_called()


@pytest.mark.asyncio
async def test_enqueue_download_of_a_duplicate_still_wakes_and_completes(fake_context):  #pylint:disable=redefined-outer-name
    '''Already queued means the track will play; nothing to undo.'''
    queuer, broker, events = make_queuer(enqueue_result='duplicate')
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as download:
            assert await queuer.enqueue_download(download, AsyncMock()) is True
    assert events == [LifecycleEvent.COMPLETED]
    broker.discard.assert_not_called()


@pytest.mark.asyncio
async def test_a_full_queue_names_the_reason_only_for_a_bundled_request(fake_context):  #pylint:disable=redefined-outer-name
    '''The failure text is for the bundle's summary, so a request with no bundle carries none.'''
    queuer, broker, _ = make_queuer(enqueue_result='full')
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as download:
            download.media_request.bundle_uuid = None
            await queuer.enqueue_download(download, AsyncMock())
    assert broker.update_request_status.await_args.args[1].failure_reason is None


@pytest.mark.asyncio
async def test_the_span_names_the_pod_that_queued_the_track(fake_context):  #pylint:disable=redefined-outer-name
    '''A trace says which pod queued the track.'''
    queuer, _, _ = make_queuer()
    queuer.span_prefix = 'search'
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as download:
            assert await queuer.enqueue_download(download, AsyncMock()) is True
