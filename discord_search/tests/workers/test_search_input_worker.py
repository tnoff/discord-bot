'''Unit tests for SearchInputWorker: tracks written before the total, deterministic uuids, and the failure messages.'''
import asyncio
from unittest.mock import AsyncMock, MagicMock

import fakeredis.aioredis
import pytest
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from discord_core.clients.redis_client import RedisManager
from discord_core.cogs.music_helpers.common import SearchType
from discord_core.exceptions import SearchException
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.types.search import SearchCollection, SearchResult
from discord_core.types.search_input import SearchInputRequest

from testing.tracing_support import record_spans

from discord_search.workers.search_input_queue import SearchInputQueue
from discord_search.workers.search_input_worker import (
    GAVE_UP_MESSAGE, MAX_DELIVERIES, SearchInputWorker, banner_bundle_uuid, track_uuid,
)
from discord_search.workers.search_track_queue import SearchTrackQueue


def make_input(request_id='r1', **overrides):
    fields = {'request_id': request_id, 'guild_id': 1, 'channel_id': 2, 'requester_id': 3,
              'requester_name': 'Ada', 'bundle_uuid': 'b1', 'search': 'a song'}
    fields.update(overrides)
    return SearchInputRequest(**fields)


def make_result(name='x', search_type=SearchType.SEARCH):
    return SearchResult(search_type=search_type, raw_search_string=name)


class Rig:
    '''A worker over fake Redis queues and mock collaborators.'''

    def __init__(self, collection=None):
        manager = RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))
        self.inputs = SearchInputQueue(manager)
        self.tracks = SearchTrackQueue(manager)
        self.broker = AsyncMock()
        self.broker.create_bundle.return_value = 'banner'
        self.search_client = MagicMock()
        self.search_client.check_source = AsyncMock(
            return_value=collection or SearchCollection(search_results=[make_result()]))
        self.worker = SearchInputWorker(self.inputs, self.tracks, self.broker, self.search_client, MagicMock(), 128)

    async def run(self, search_input):
        await self.inputs.submit_input(search_input)
        await self.worker.run_once(asyncio.Event())

    async def queued_tracks(self):
        tracks = []
        while (claimed := await self.tracks.claim(60)) is not None:
            tracks.append(claimed[0])
        return tracks


@pytest.mark.asyncio
async def test_a_single_search_is_one_track_on_the_commands_bundle():
    rig = Rig()
    await rig.run(make_input())
    [track] = await rig.queued_tracks()
    assert (track.bundle_uuid, track.uuid) == ('b1', track_uuid('r1', 0))
    assert (track.guild_id, track.channel_id, track.requester_id, track.requester_name) == (1, 2, 3, 'Ada')
    rig.broker.set_bundle_total.assert_awaited_once_with('b1', 1)
    rig.broker.create_bundle.assert_not_called()
    assert await rig.inputs.depth() == (0, 0)


@pytest.mark.asyncio
async def test_a_named_collection_moves_to_a_banner_bundle():
    collection = SearchCollection(search_results=[make_result('a'), make_result('b')], collection_name='Mix')
    rig = Rig(collection)
    await rig.run(make_input())
    rig.broker.create_bundle.assert_awaited_once_with(1, 2, input_string='Mix', has_search_banner=True,
                                                      bundle_uuid=banner_bundle_uuid('r1'))
    rig.broker.delete_bundle.assert_awaited_once_with('b1')
    tracks = await rig.queued_tracks()
    assert {track.bundle_uuid for track in tracks} == {'banner'}
    assert [track.uuid for track in tracks] == [track_uuid('r1', 0), track_uuid('r1', 1)]
    rig.broker.set_bundle_total.assert_awaited_once_with('banner', 2)


@pytest.mark.asyncio
async def test_item_add_makes_playlist_add_requests():
    rig = Rig()
    await rig.run(make_input(add_to_playlist=7))
    [track] = await rig.queued_tracks()
    assert isinstance(track, PlaylistAddRequest) and track.playlist_id == 7


@pytest.mark.asyncio
async def test_a_track_list_is_written_as_given_on_the_commands_bundle():
    tracks = [MediaRequest(guild_id=1, channel_id=2, requester_name='Ada', requester_id=3, uuid=f'request.{n}',
                           search_result=make_result(str(n))) for n in range(2)]
    rig = Rig()
    await rig.run(make_input(search=None, tracks=tracks))
    rig.search_client.check_source.assert_not_called()
    queued = await rig.queued_tracks()
    assert [track.uuid for track in queued] == ['request.0', 'request.1']
    assert {track.bundle_uuid for track in queued} == {'b1'}
    rig.broker.set_bundle_total.assert_awaited_once_with('b1', 2)


@pytest.mark.asyncio
async def test_a_redelivered_input_does_not_queue_its_tracks_twice():
    rig = Rig(SearchCollection(search_results=[make_result('a'), make_result('b')]))
    # A lease of nothing lapses at once, and the broker call after the track writes fails: the pod is
    # cut off with the tracks stored and the input not acked, so the next claim is a redelivery.
    rig.worker.lease_seconds = 0
    rig.broker.set_bundle_total.side_effect = [RuntimeError('cut off'), None]
    await rig.inputs.submit_input(make_input())
    with pytest.raises(RuntimeError):
        await rig.worker.run_once(asyncio.Event())
    await rig.worker.run_once(asyncio.Event())
    assert len(await rig.queued_tracks()) == 2
    assert await rig.inputs.depth() == (0, 0)


@pytest.mark.asyncio
async def test_an_empty_expansion_finalizes_the_bundle():
    rig = Rig(SearchCollection(search_results=[]))
    await rig.run(make_input())
    rig.broker.finalize_bundle.assert_awaited_once_with('b1')
    rig.broker.set_bundle_total.assert_not_called()


@pytest.mark.asyncio
async def test_a_search_error_tells_the_channel_and_drops_the_input():
    rig = Rig()
    rig.search_client.check_source.side_effect = SearchException('bad', user_message='nope')
    await rig.run(make_input())
    rig.broker.fail_bundle_input.assert_awaited_once_with('b1', 'Error searching input "a song", message: nope')
    assert await rig.queued_tracks() == []
    assert await rig.inputs.depth() == (0, 0)


@pytest.mark.asyncio
async def test_an_input_delivered_too_often_is_given_up_on():
    rig = Rig()
    await rig.inputs.submit_input(make_input())
    for _ in range(MAX_DELIVERIES):
        await rig.inputs.claim(0)
    await rig.worker.run_once(asyncio.Event())
    rig.broker.fail_bundle_input.assert_awaited_once_with('b1', GAVE_UP_MESSAGE.format(search='a song'))
    rig.search_client.check_source.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure,expected', [(None, StatusCode.OK), ('search', StatusCode.OK), ('gave_up', StatusCode.ERROR)])
async def test_an_input_is_one_consumer_span_that_is_error_only_when_given_up_on(mocker, failure, expected):
    '''A search that found nothing is the user's input, a decision; an input the pod gave up on is a fault.'''
    exporter = record_spans(mocker)
    rig = Rig()
    if failure == 'search':
        rig.search_client.check_source.side_effect = SearchException('bad', user_message='nope')
    await rig.inputs.submit_input(make_input())
    if failure == 'gave_up':
        for _ in range(MAX_DELIVERIES):
            await rig.inputs.claim(0)
    await rig.worker.run_once(asyncio.Event())
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'search.expand_input']
    assert span.kind is SpanKind.CONSUMER
    assert span.attributes['queue'] == 'search_input'
    assert span.status.status_code is expected


@pytest.mark.asyncio
async def test_a_given_up_track_list_names_tracks():
    rig = Rig()
    tracks = [MediaRequest(guild_id=1, channel_id=2, requester_name='Ada', requester_id=3,
                           search_result=make_result())]
    await rig.inputs.submit_input(make_input(search=None, tracks=tracks))
    for _ in range(MAX_DELIVERIES):
        await rig.inputs.claim(0)
    await rig.worker.run_once(asyncio.Event())
    rig.broker.fail_bundle_input.assert_awaited_once_with('b1', GAVE_UP_MESSAGE.format(search='tracks'))


@pytest.mark.asyncio
async def test_a_cancelled_worker_puts_its_input_back():
    rig = Rig()
    rig.search_client.check_source.side_effect = asyncio.CancelledError
    await rig.inputs.submit_input(make_input())
    with pytest.raises(asyncio.CancelledError):
        await rig.worker.run_once(asyncio.Event())
    assert await rig.inputs.depth() == (1, 0)


@pytest.mark.asyncio
async def test_with_nothing_waiting_it_idles(monkeypatch):
    monkeypatch.setattr('discord_search.workers.redis_lease_queue.IDLE_WAIT_SECONDS', 0.01)
    rig = Rig()
    await rig.worker.run_once(asyncio.Event())
    stop = asyncio.Event()
    stop.set()
    await rig.worker.run_once(stop)
    rig.search_client.check_source.assert_not_called()


@pytest.mark.asyncio
async def test_an_idle_worker_is_woken_by_a_submit_rather_than_waiting_out_the_timeout(monkeypatch):
    rig = Rig()
    monkeypatch.setattr('discord_search.workers.redis_lease_queue.IDLE_WAIT_SECONDS', 30.0)
    waiting = asyncio.create_task(rig.worker.run_once(asyncio.Event()))
    await asyncio.sleep(0.05)
    assert waiting.done() is False
    await rig.inputs.submit_input(make_input())
    await asyncio.wait_for(waiting, 1.0)
    await rig.worker.run_once(asyncio.Event())
    rig.search_client.check_source.assert_awaited()
