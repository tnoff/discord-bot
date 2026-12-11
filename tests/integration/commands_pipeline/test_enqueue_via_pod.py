from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp import ClientConnectionError

from testing.fakes.pipeline_fakes import fake_envelope
from testing.helpers import fake_media_download, fake_source_dict
from testing.helpers import fake_context  #pylint:disable=unused-import
from testing.db_helpers import fake_engine, fake_stores  #pylint:disable=unused-import
from testing.results_pod import ResultsPod


@pytest.mark.asyncio()
async def test_play_hands_the_search_pod_one_input_and_leaves_a_placeholder_bundle(fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    pod = ResultsPod(fake_context, fake_stores, dispatcher=Mock())

    await pod.enqueuer.generate_media_requests_from_search(fake_envelope(fake_context), 'foo bar')

    pod.search_input_client.submit_input.assert_awaited_once()
    sent = pod.search_input_client.submit_input.await_args.args[0]
    bundles = await pod.broker_client.list_bundles_for_guild(fake_context['guild'].id)
    assert bundles == [sent.bundle_uuid]
    assert (sent.search, sent.add_to_playlist, sent.tracks) == ('foo bar', None, None)
    assert (sent.guild_id, sent.channel_id) == (fake_context['guild'].id, fake_context['channel'].id)


@pytest.mark.asyncio()
async def test_item_add_hands_the_search_pod_the_playlist_to_add_to(fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    pod = ResultsPod(fake_context, fake_stores, dispatcher=Mock())

    await pod.enqueuer.generate_media_requests_from_search(fake_envelope(fake_context), 'foo bar', add_to_playlist=7)

    assert pod.search_input_client.submit_input.await_args.args[0].add_to_playlist == 7


@pytest.mark.asyncio()
async def test_a_playlist_queue_hands_the_search_pod_its_tracks_under_a_banner_bundle(fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    pod = ResultsPod(fake_context, fake_stores, dispatcher=Mock())
    tracks = [fake_source_dict(fake_context) for _ in range(2)]

    await pod.enqueuer.queue_tracks(fake_envelope(fake_context), tracks, 'mine')

    sent = pod.search_input_client.submit_input.await_args.args[0]
    assert [track.uuid for track in sent.tracks] == [track.uuid for track in tracks]
    assert sent.search is None
    bundles = await pod.broker_client.list_bundles_for_guild(fake_context['guild'].id)
    assert bundles == [sent.bundle_uuid]
    assert pod.broker_client.local_broker.get_bundle_state(bundles[0]).has_search_banner is True


@pytest.mark.asyncio()
@pytest.mark.parametrize('hand_over', [
    lambda pod, env, tracks: pod.enqueuer.generate_media_requests_from_search(env, 'foo bar'),
    lambda pod, env, tracks: pod.enqueuer.queue_tracks(env, tracks, 'foo bar'),
])
async def test_an_unreachable_search_pod_tears_the_bundle_down(fake_context, fake_stores, hand_over):  #pylint:disable=redefined-outer-name
    '''
    A transport failure out of the hand-over must not strand the bundle.

    The bundle is made before the input is posted, so its placeholder row is already rendered when the post
    fails, and nothing else would ever resolve it.
    '''
    pod = ResultsPod(fake_context, fake_stores, dispatcher=Mock(),
                     search_input_client=Mock(submit_input=AsyncMock(
                         side_effect=ClientConnectionError('search pod is not accepting connections'))))

    # Re-raised, not swallowed: the command span stays ERROR and the failure is still visible as
    # one rather than being downgraded to a user message.
    with pytest.raises(ClientConnectionError):
        await hand_over(pod, fake_envelope(fake_context), [fake_source_dict(fake_context)])

    assert pod.dispatcher.send_message.call_args[0][2] == 'Error searching input "foo bar", the search backend is unavailable'
    assert await pod.broker_client.list_bundles_for_guild(fake_context['guild'].id) == []


@pytest.mark.asyncio()
async def test_play_of_a_cached_track_queues_it_for_the_guilds_player(mocker, fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context, is_direct_search=True) as sd:
            pod = ResultsPod(fake_context, fake_stores, dispatcher=Mock())
            mocker.patch.object(pod.broker_client, 'check_cache', new=AsyncMock(return_value=sd))
            # `!play` has already joined voice by the time the search pod hands the track over.
            await pod.open_player(fake_context['guild'].id, fake_context['channel'].id)
            bundle_uuid = await pod.broker_client.create_bundle(
                fake_context['guild'].id, fake_context['channel'].id, input_string='foo bar', has_search_banner=False)

            await pod.enqueuer.enqueue_media_requests(fake_envelope(fake_context), [sd.media_request], bundle_uuid)

            assert (await pod.broker_client.get_guild_queue(fake_context['guild'].id)).items
            assert pod.woken == [fake_context['guild'].id]


@pytest.mark.asyncio()
async def test_a_track_is_registered_with_the_broker_before_it_is_queued(mocker, fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    """Registration must precede enqueue so the player cannot claim a cache-hit track before the
    broker knows about it (which returns None and crashes the player on the raw S3 key)."""
    pod = ResultsPod(fake_context, fake_stores)
    order = []
    mocker.patch.object(pod.broker_client, 'register_download',
                        new=AsyncMock(side_effect=lambda *_a, **_k: order.append('register')))
    mocker.patch.object(pod.broker_client, 'enqueue_track',
                        new=AsyncMock(side_effect=lambda *_a, **_k: order.append('enqueue') or 'ok'))
    mocker.patch.object(pod.broker_client, 'update_request_status', new=AsyncMock())
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as media_download:
            assert await pod.enqueuer.enqueue_download(media_download, AsyncMock()) is True
    assert order == ['register', 'enqueue']
