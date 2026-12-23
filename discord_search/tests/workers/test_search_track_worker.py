'''Unit tests for SearchTrackWorker: where each kind of track goes, and what a failure or a shutdown does to it.'''
import asyncio
from unittest.mock import AsyncMock, MagicMock

import fakeredis.aioredis
import pytest
from opentelemetry.trace import SpanKind

from discord_core.clients.redis_client import RedisManager
from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.download import LifecycleEvent
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.types.queue import PutsBlocked
from discord_core.types.search import SearchResult

from testing.tracing_support import record_spans

from discord_search.workers.search_track_queue import SearchTrackQueue
from discord_search.workers.search_track_worker import MAX_DELIVERIES, POISON_REASON, SearchTrackWorker


def make_track(search_type=SearchType.SEARCH, request_cls=MediaRequest, bundle='b1', **extra):
    return request_cls(guild_id=1, channel_id=2, requester_name='Ada', requester_id=3, bundle_uuid=bundle,
                       search_result=SearchResult(search_type=search_type, raw_search_string='x'), **extra)


class Rig:
    '''A worker over a fake Redis queue and mock collaborators.'''

    def __init__(self):
        self.queue = SearchTrackQueue(RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True)))
        self.broker = AsyncMock()
        self.downloads = AsyncMock()
        self.search_worker = AsyncMock()
        self.player_queue = MagicMock()
        self.player_queue.cache_hit = AsyncMock(return_value=None)
        self.player_queue.add_cached = AsyncMock(return_value=True)
        self.queuer = MagicMock()
        self.queuer.push_state = AsyncMock()
        self.worker = SearchTrackWorker(self.queue, self.broker, self.downloads, self.search_worker,
                                        self.player_queue, self.queuer, MagicMock(), queue_priority={1: 5})

    async def run(self, track):
        await self.queue.put_track(track, 0)
        await self.worker.run_once(asyncio.Event())

    def states(self):
        return [call.args[1] for call in self.queuer.push_state.await_args_list]


@pytest.mark.asyncio
async def test_a_search_track_goes_to_the_search_queue_with_its_guild_priority():
    rig = Rig()
    track = make_track()
    await rig.run(track)
    rig.broker.register_request.assert_awaited_once()
    rig.search_worker.submit.assert_awaited_once()
    assert rig.search_worker.submit.await_args.kwargs == {'priority': 5}
    rig.downloads.submit.assert_not_called()
    assert await rig.queue.depth() == (0, 0)


@pytest.mark.parametrize('search_type', [SearchType.DIRECT, SearchType.YOUTUBE])
@pytest.mark.asyncio
async def test_a_cached_track_goes_to_the_player(search_type):
    rig = Rig()
    download = MagicMock()
    rig.player_queue.cache_hit.return_value = download
    track = make_track(search_type)
    await rig.run(track)
    rig.player_queue.add_cached.assert_awaited_once_with(1, download)
    rig.downloads.submit.assert_not_called()
    assert await rig.queue.depth() == (0, 0)


@pytest.mark.asyncio
async def test_an_uncached_track_goes_to_the_downloader_and_is_marked_queued():
    rig = Rig()
    await rig.run(make_track(SearchType.YOUTUBE))
    rig.downloads.submit.assert_awaited_once()
    assert rig.states() == [LifecycleEvent.QUEUED]


@pytest.mark.asyncio
async def test_an_uncached_track_goes_to_the_downloader_with_its_guild_priority():
    rig = Rig()
    await rig.run(make_track(SearchType.YOUTUBE))
    assert rig.downloads.submit.await_args.kwargs == {'priority': 5}


async def run_resolved(rig, track):
    await rig.queue.put_resolved(track)
    await rig.worker.run_once(asyncio.Event())


@pytest.mark.asyncio
async def test_a_resolved_track_skips_the_search_and_register_and_goes_to_the_downloader():
    rig = Rig()
    await run_resolved(rig, make_track(SearchType.SEARCH))
    rig.broker.register_request.assert_not_called()
    rig.search_worker.submit.assert_not_called()
    rig.downloads.submit.assert_awaited_once()
    assert rig.downloads.submit.await_args.kwargs == {'priority': 5}
    assert rig.states() == [LifecycleEvent.QUEUED]
    assert await rig.queue.depth() == (0, 0)


@pytest.mark.asyncio
async def test_a_resolved_track_that_is_cached_goes_to_the_player():
    rig = Rig()
    download = MagicMock()
    rig.player_queue.cache_hit.return_value = download
    await run_resolved(rig, make_track(SearchType.SEARCH))
    rig.player_queue.add_cached.assert_awaited_once_with(1, download)
    rig.downloads.submit.assert_not_called()


@pytest.mark.asyncio
async def test_a_resolved_playlist_add_skips_the_cache_check():
    rig = Rig()
    await run_resolved(rig, make_track(SearchType.SEARCH, PlaylistAddRequest, playlist_id=4))
    rig.player_queue.cache_hit.assert_not_called()
    rig.downloads.submit.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_resolved_track_is_stored_once_even_after_the_track_was_routed():
    rig = Rig()
    track = make_track(SearchType.SEARCH)
    await rig.run(track)
    assert await rig.queue.put_resolved(track) is True
    assert await rig.queue.put_resolved(track) is False


@pytest.mark.asyncio
async def test_a_playlist_add_skips_the_cache_check():
    rig = Rig()
    await rig.run(make_track(SearchType.DIRECT, PlaylistAddRequest, playlist_id=4))
    rig.player_queue.cache_hit.assert_not_called()
    rig.downloads.submit.assert_awaited_once()


@pytest.mark.parametrize('search_type', [SearchType.SEARCH, SearchType.DIRECT])
@pytest.mark.asyncio
async def test_a_full_queue_stops_the_bundle_and_discards_the_track(search_type):
    rig = Rig()
    rig.search_worker.submit.side_effect = asyncio.QueueFull
    rig.downloads.submit.side_effect = asyncio.QueueFull
    await rig.run(make_track(search_type))
    rig.broker.stop_bundle.assert_awaited_once_with('b1')
    assert rig.states() == [LifecycleEvent.DISCARDED]
    assert await rig.queue.depth() == (0, 0)


@pytest.mark.asyncio
async def test_a_full_queue_with_no_bundle_just_discards():
    rig = Rig()
    rig.search_worker.submit.side_effect = asyncio.QueueFull
    await rig.run(make_track(bundle=None))
    rig.broker.stop_bundle.assert_not_called()
    assert rig.states() == [LifecycleEvent.DISCARDED]


@pytest.mark.parametrize('search_type', [SearchType.SEARCH, SearchType.DIRECT])
@pytest.mark.asyncio
async def test_blocked_puts_hand_the_track_back_uncounted(search_type):
    rig = Rig()
    rig.search_worker.submit.side_effect = PutsBlocked
    rig.downloads.submit.side_effect = PutsBlocked
    await rig.run(make_track(search_type))
    assert await rig.queue.depth() == (1, 0)
    _, claim = await rig.queue.claim(60)
    assert claim.deliveries == 1


@pytest.mark.asyncio
async def test_a_track_delivered_too_often_is_failed_not_retried():
    rig = Rig()
    track = make_track()
    await rig.queue.put_track(track, 0)
    for _ in range(MAX_DELIVERIES):
        # A lease of nothing lapses at once: each claim is a delivery that never finished.
        await rig.queue.claim(0)
    await rig.worker.run_once(asyncio.Event())
    rig.queuer.push_state.assert_awaited_once()
    assert rig.queuer.push_state.await_args.kwargs == {'failure_reason': POISON_REASON}
    rig.search_worker.submit.assert_not_called()
    assert await rig.queue.depth() == (0, 0)


@pytest.mark.asyncio
async def test_a_cancelled_worker_puts_its_track_back():
    rig = Rig()
    rig.broker.register_request.side_effect = asyncio.CancelledError
    await rig.queue.put_track(make_track(), 0)
    with pytest.raises(asyncio.CancelledError):
        await rig.worker.run_once(asyncio.Event())
    assert await rig.queue.depth() == (1, 0)


@pytest.mark.asyncio
async def test_with_nothing_waiting_it_idles_until_shutdown():
    rig = Rig()
    stop = asyncio.Event()
    stop.set()
    await rig.worker.run_once(stop)
    rig.broker.register_request.assert_not_called()


@pytest.mark.asyncio
async def test_with_nothing_waiting_and_no_shutdown_it_returns_after_the_idle_wait(monkeypatch):
    monkeypatch.setattr('discord_search.workers.redis_lease_queue.IDLE_WAIT_SECONDS', 0.01)
    rig = Rig()
    await rig.worker.run_once(asyncio.Event())
    rig.broker.register_request.assert_not_called()


@pytest.mark.asyncio
async def test_an_idle_worker_is_woken_by_a_put_rather_than_waiting_out_the_timeout(monkeypatch):
    monkeypatch.setattr('discord_search.workers.redis_lease_queue.IDLE_WAIT_SECONDS', 30.0)
    rig = Rig()
    idle = asyncio.create_task(rig.worker.run_once(asyncio.Event()))
    await asyncio.sleep(0.05)
    assert not idle.done()
    await rig.queue.put_track(make_track(), 0)
    await asyncio.wait_for(idle, 1.0)
    await rig.worker.run_once(asyncio.Event())
    rig.search_worker.submit.assert_awaited_once()


COMMAND = {'trace_id': 0x0AF7651916CD43DD8448EB211C80319C, 'span_id': 0xB7AD6B7169203331, 'trace_flags': 1}
EARLIER_ROOT = {'trace_id': 0x4BF92F3577B34DA6A3CE929D0E0E4736, 'span_id': 0x00F067AA0BA902B7, 'trace_flags': 1}


@pytest.mark.asyncio
@pytest.mark.parametrize('search_type', [SearchType.SEARCH, SearchType.YOUTUBE], ids=['search', 'direct'])
async def test_a_track_is_the_root_of_its_own_trace_and_hands_that_root_on(mocker, search_type):
    '''The command is a link (it fans out to many tracks); the span this track is handled under is the root the
    search, download and result hang from, so it travels with the request to whichever pod takes it next.'''
    exporter = record_spans(mocker)
    rig = Rig()
    await rig.run(make_track(search_type, span_context=COMMAND))
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'search.enqueue_media_request']
    assert span.kind is SpanKind.CONSUMER
    assert span.parent is None
    assert [link.context.span_id for link in span.links] == [COMMAND['span_id']]
    handed_on = (rig.search_worker if search_type is SearchType.SEARCH else rig.downloads).submit.await_args.args[1]
    assert handed_on.trace_parent == {'trace_id': span.context.trace_id, 'span_id': span.context.span_id,
                                      'trace_flags': int(span.context.trace_flags)}


@pytest.mark.asyncio
async def test_a_track_that_already_has_a_root_keeps_it(mocker):
    '''A redelivered track must not be re-rooted by whoever picks it up.'''
    record_spans(mocker)
    rig = Rig()
    await rig.run(make_track(SearchType.YOUTUBE, span_context=COMMAND, trace_parent=EARLIER_ROOT))
    assert rig.downloads.submit.await_args.args[1].trace_parent == EARLIER_ROOT
