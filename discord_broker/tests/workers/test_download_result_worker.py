'''Tests for DownloadResultWorker: a finished download handed on from the broker pod.'''
import asyncio
import logging
from pathlib import Path
from unittest.mock import AsyncMock

import fakeredis.aioredis
import pytest

from discord_core.clients.redis_client import RedisManager
from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.download import (
    DownloadErrorType, DownloadResult, DownloadStatus, LifecycleEvent, LifecycleStatusUpdate)
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist import PlaylistEntry, PlaylistItemAddOutcome, PlaylistItemAddStatus
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.types.search import SearchResult
from discord_core.utils.loop_health import LOOP_HEALTH, LoopStatus
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase
from discord_core.workers.redis_queues import RESULT_QUEUE_KEY
from discord_core.types.gateway_intents import SPAN_CONTEXT_PARAM
from discord_core.workers.wake_signal import WakeSignal

from testing.tracing_support import record_spans

from discord_broker.workers import download_result_worker
from discord_broker.workers.broker_registry import RedisBrokerRegistry
from discord_broker.workers.download_result_claims import RESULT_WAKE_KEY, DownloadResultClaims
from discord_broker.workers.download_result_worker import DownloadResultWorker, ResultOutcome
from discord_broker.workers.gateway_intents import GatewayIntentRegistry
from discord_broker.workers.guild_queue import GuildQueueBroker
from discord_broker.workers.guild_queue_registry import (
    ENQUEUE_CLOSED, ENQUEUE_DUPLICATE, ENQUEUE_FULL, GuildQueueRegistry)
from discord_broker.workers.redis_broker import RedisBroker

GUILD = 11
CHANNEL = 555
QUEUE_MAX = 10
PLAYLIST_MAX = 7
YTDLP = {'id': 'v', 'title': 'A Video', 'webpage_url': 'https://example.com/v', 'uploader': 'Someone',
         'duration': 90, 'extractor': 'youtube'}


class FakePlaylists:
    '''The four db calls the worker makes, answering what it is told to.'''

    def __init__(self):
        self.status = PlaylistItemAddStatus.ADDED
        self.added = []
        self.deleted = []
        self.guilds = []  # the guild each row-id call named, in call order
        self.playlist = PlaylistEntry(id=3, server_id=GUILD, is_history=False)
        self.listed = [PlaylistEntry(id=2, server_id=GUILD), PlaylistEntry(id=3, server_id=GUILD)]
        self.closed = False

    async def get_playlist(self, _playlist_id, guild_id=None):
        self.guilds.append(guild_id)
        return self.playlist

    async def list_playlists(self, _guild_id):
        return self.listed

    async def add_items(self, playlist_id, items, max_size, guild_id=None):
        self.guilds.append(guild_id)
        self.added.append((playlist_id, items, max_size))
        return [PlaylistItemAddOutcome(video_url=items[0].video_url, status=self.status)]

    async def delete_item(self, item_id, guild_id=None):
        self.guilds.append(guild_id)
        self.deleted.append(item_id)
        return True

    async def close(self):
        self.closed = True


class Rig:
    '''A worker over fakeredis, with the request-status calls recorded.'''

    def __init__(self, playlists='fake', idle_interval=0.01, **kwargs):
        self.client = fakeredis.aioredis.FakeRedis(decode_responses=True)
        manager = RedisManager.from_client(self.client)
        self.broker = RedisBroker(RedisBrokerRegistry(manager), bucket_name='bucket')
        self.broker.update_request_status = AsyncMock()
        self.broker.cache_cleanup = AsyncMock()
        self.guild_queue = GuildQueueBroker(self.broker, GuildQueueRegistry(manager))
        self.intents = GatewayIntentRegistry(manager)
        self.claims = DownloadResultClaims(manager, 'w1')
        self.playlists = FakePlaylists() if playlists == 'fake' else playlists
        self.worker = DownloadResultWorker(
            self.claims, self.broker, self.guild_queue, self.intents, self.playlists,
            queue_max_size=QUEUE_MAX, server_playlist_max_size=PLAYLIST_MAX,
            idle_interval=idle_interval, error_backoff=0.01, reap_interval=0.01, **kwargs)

    async def push(self, result: DownloadResult) -> str:
        await self.client.lpush(RESULT_QUEUE_KEY, result.model_dump_json())
        return str(result.media_request.uuid)

    def states(self) -> list[tuple[str, LifecycleStatusUpdate]]:
        return [call.args for call in self.broker.update_request_status.await_args_list]

    async def queued(self) -> list[str]:
        return [str(entry.request.uuid) for entry in (await self.guild_queue.get_queue(GUILD)).items]


def _request(**kwargs) -> MediaRequest:
    return MediaRequest(guild_id=GUILD, channel_id=2, requester_name='t', requester_id=9,
                        search_result=SearchResult(search_type=SearchType.DIRECT,
                                                   raw_search_string='https://example.com/v'), **kwargs)


def _success(request=None, file_name='key.mp3') -> DownloadResult:
    return DownloadResult(status=DownloadStatus(success=True), media_request=request or _request(),
                          ytdlp_data=YTDLP, file_name=Path(file_name), file_size_bytes=10)


def _failure(error_type=DownloadErrorType.UNAVAILABLE, request=None, message='gone') -> DownloadResult:
    return DownloadResult(status=DownloadStatus(success=False, error_type=error_type, user_message=message),
                          media_request=request or _request(), ytdlp_data=None, file_name=None)


def _playlist_add(**kwargs) -> DownloadResult:
    request = PlaylistAddRequest(guild_id=GUILD, channel_id=2, requester_name='t', requester_id=9,
                                 search_result=SearchResult(search_type=SearchType.DIRECT,
                                                            raw_search_string='https://example.com/v'),
                                 playlist_id=3)
    return DownloadResult(status=DownloadStatus(success=True), media_request=request,
                          ytdlp_data=kwargs.get('ytdlp_data', YTDLP), file_name=None)


async def _open_guild(rig: Rig) -> None:
    await rig.guild_queue.open(GUILD, CHANNEL)


# ---------------------------------------------------------------------------
# Hand-off: a downloaded track
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_downloaded_track_is_queued_for_the_player_and_the_gateway_woken():
    '''Register, enqueue, wake, then COMPLETED; the result is acknowledged and the cache swept after.'''
    rig = Rig()
    await _open_guild(rig)
    request_uuid = await rig.push(_success())

    assert await rig.worker.process_one() is ResultOutcome.HANDED_OFF

    assert await rig.queued() == [request_uuid]
    assert [intent['kind'] for intent in await rig.intents.claim('gw')] == ['wake']
    assert rig.states()[-1][0] == request_uuid
    assert rig.states()[-1][1].event is LifecycleEvent.COMPLETED
    assert await rig.claims.processing_depth() == 0
    assert await rig.claims.is_done(request_uuid)
    rig.broker.cache_cleanup.assert_awaited_once()


@pytest.mark.asyncio
async def test_an_empty_list_is_idle():
    '''Nothing claimed, nothing done.'''
    rig = Rig()
    assert await rig.worker.process_one() is ResultOutcome.IDLE
    rig.broker.cache_cleanup.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_track_for_a_guild_with_no_player_is_discarded():
    '''No open queue: the request is marked DISCARDED and nothing is queued.'''
    rig = Rig()
    request_uuid = await rig.push(_success())

    assert await rig.worker.process_one() is ResultOutcome.HANDED_OFF

    assert [(uuid, update.event) for uuid, update in rig.states()] == [(request_uuid, LifecycleEvent.DISCARDED)]
    assert await rig.intents.claim('gw') == []


@pytest.mark.asyncio
async def test_a_track_for_a_closed_queue_is_discarded():
    '''A queue closed since the download started is as good as none.'''
    rig = Rig()
    await _open_guild(rig)
    await rig.guild_queue.close(GUILD)
    await rig.push(_success())

    await rig.worker.process_one()

    assert rig.states()[-1][1].event is LifecycleEvent.DISCARDED


@pytest.mark.asyncio
@pytest.mark.parametrize('bundle_uuid,reason', [
    ('b1', 'Cannot add item "A Video" to play queue, play queue is full'),
    (None, None),
])
async def test_a_full_play_queue_fails_the_request_and_drops_the_entry(bundle_uuid, reason):
    '''Only a request in a bundle is told why; the downloaded entry is discarded either way.'''
    rig = Rig()
    await _open_guild(rig)
    rig.guild_queue.enqueue = AsyncMock(return_value=ENQUEUE_FULL)
    rig.broker.discard = AsyncMock()
    request_uuid = await rig.push(_success(_request(bundle_uuid=bundle_uuid)))

    await rig.worker.process_one()

    event = rig.states()[-1][1]
    assert (event.event, event.failure_reason) == (LifecycleEvent.FAILED, reason)
    rig.broker.discard.assert_awaited_once_with(request_uuid)
    assert await rig.intents.claim('gw') == []


@pytest.mark.asyncio
async def test_a_queue_that_closes_underneath_discards_the_request_and_the_entry():
    '''The enqueue raced a shutdown.'''
    rig = Rig()
    await _open_guild(rig)
    rig.guild_queue.enqueue = AsyncMock(return_value=ENQUEUE_CLOSED)
    rig.broker.discard = AsyncMock()
    request_uuid = await rig.push(_success())

    await rig.worker.process_one()

    assert rig.states()[-1][1].event is LifecycleEvent.DISCARDED
    rig.broker.discard.assert_awaited_once_with(request_uuid)


@pytest.mark.asyncio
async def test_the_wake_carries_the_span_of_the_result_that_queued_the_track(mocker):
    '''The gateway's span for the wake links back to the result's span, through the intent's params.'''
    record_spans(mocker)
    rig = Rig()
    await _open_guild(rig)
    await rig.push(_success())
    await rig.worker.process_one()
    (intent,) = await rig.intents.claim('gw')
    assert set(intent['params']) == {SPAN_CONTEXT_PARAM}
    assert intent['params'][SPAN_CONTEXT_PARAM]['trace_id']


@pytest.mark.asyncio
async def test_a_duplicate_enqueue_still_completes_and_wakes(caplog):
    '''Already queued means it will play, so there is nothing to undo.'''
    rig = Rig()
    await _open_guild(rig)
    rig.guild_queue.enqueue = AsyncMock(return_value=ENQUEUE_DUPLICATE)
    await rig.push(_success())

    with caplog.at_level(logging.WARNING):
        await rig.worker.process_one()

    assert 'was already queued' in caplog.text
    assert rig.states()[-1][1].event is LifecycleEvent.COMPLETED
    assert [intent['kind'] for intent in await rig.intents.claim('gw')] == ['wake']


# ---------------------------------------------------------------------------
# Hand-off: a download that failed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('error_type,rejected', [
    (DownloadErrorType.UNAVAILABLE, True),
    (DownloadErrorType.RETRYABLE, False),
])
async def test_a_failed_download_reports_why_and_whether_it_was_a_rejection(error_type, rejected):
    '''A rejection is a decision, not a fault, and the bundle UI says which.'''
    rig = Rig()
    await rig.push(_failure(error_type))

    assert await rig.worker.process_one() is ResultOutcome.HANDED_OFF

    event = rig.states()[-1][1]
    assert (event.event, event.failure_reason, event.rejected) == (LifecycleEvent.FAILED, 'gone', rejected)


@pytest.mark.asyncio
@pytest.mark.parametrize('playlists', ['fake', None])
async def test_a_failed_history_replay_drops_its_playlist_item(playlists):
    '''The history item that pointed at an unplayable video is deleted, when there is a db to do it.'''
    rig = Rig(playlists=playlists)
    await rig.push(_failure(request=_request(history_playlist_item_id=42)))

    await rig.worker.process_one()

    if playlists is not None:
        assert rig.playlists.deleted == [42]
    assert rig.states()[-1][1].event is LifecycleEvent.FAILED


# ---------------------------------------------------------------------------
# Hand-off: adding to a playlist
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_playlist_add_puts_the_video_in_the_playlist_and_completes():
    '''The item is written with the ceiling, and the request completes.'''
    rig = Rig()
    await rig.push(_playlist_add())

    await rig.worker.process_one()

    playlist_id, items, max_size = rig.playlists.added[0]
    assert (playlist_id, items[0].video_url, items[0].title, items[0].uploader, max_size) == (
        3, 'https://example.com/v', 'A Video', 'Someone', PLAYLIST_MAX)
    assert rig.states()[-1][1].event is LifecycleEvent.COMPLETED
    # Every call keyed by a row id names the guild the row belongs to, so a sharded db can route it.
    assert rig.playlists.guilds and set(rig.playlists.guilds) == {GUILD}


@pytest.mark.asyncio
async def test_a_playlist_add_to_a_full_playlist_is_a_rejection():
    '''The user is told the playlist is too long.'''
    rig = Rig()
    rig.playlists.status = PlaylistItemAddStatus.PLAYLIST_FULL
    await rig.push(_playlist_add())

    await rig.worker.process_one()

    event = rig.states()[-1][1]
    assert (event.event, event.rejected, event.failure_reason) == (
        LifecycleEvent.FAILED, True, 'Unable to add item to playlist, playlist too long')


@pytest.mark.asyncio
async def test_a_playlist_add_of_a_duplicate_names_the_playlist_by_its_public_index():
    '''The index is the playlist's position in the guild's list, starting at 1.'''
    rig = Rig()
    rig.playlists.status = PlaylistItemAddStatus.DUPLICATE
    await rig.push(_playlist_add())

    await rig.worker.process_one()

    event = rig.states()[-1][1]
    assert (event.event, event.rejected) == (LifecycleEvent.FAILED, True)
    assert event.failure_reason == 'Item "A Video" already exists in playlist 2'


@pytest.mark.asyncio
@pytest.mark.parametrize('arrange,expected', [
    (lambda p: setattr(p, 'playlist', None), None),
    (lambda p: setattr(p, 'playlist', PlaylistEntry(id=3, server_id=99)), None),
    (lambda p: setattr(p, 'playlist', PlaylistEntry(id=3, server_id=GUILD, is_history=True)), 0),
    (lambda p: setattr(p, 'listed', []), None),
], ids=['gone', 'other-guild', 'history', 'not-listed'])
async def test_the_public_index_of_a_playlist(arrange, expected):
    '''0 for history, None when the playlist is not this guild's to name.'''
    rig = Rig()
    arrange(rig.playlists)
    assert await rig.worker._public_index(3, GUILD) == expected  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_a_playlist_add_with_no_metadata_fails_the_request():
    '''Nothing to add means nothing to add, and the user is told.'''
    rig = Rig()
    await rig.push(_playlist_add(ytdlp_data=None))

    await rig.worker.process_one()

    assert rig.playlists.added == []
    assert rig.states()[-1][1].event is LifecycleEvent.FAILED


@pytest.mark.asyncio
async def test_a_playlist_add_without_a_db_pod_fails_the_request():
    '''The broker was started without database_http_url.'''
    rig = Rig(playlists=None)
    await rig.push(_playlist_add())

    await rig.worker.process_one()

    event = rig.states()[-1][1]
    assert (event.event, event.failure_reason) == (LifecycleEvent.FAILED, 'Playlists are unavailable right now')


# ---------------------------------------------------------------------------
# Delivery: duplicates, retries, shutdown
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_result_already_handed_off_is_acknowledged_without_acting():
    '''A reaper retry or a repeated POST must not queue the track twice.'''
    rig = Rig()
    await _open_guild(rig)
    request_uuid = await rig.push(_success())
    await rig.claims.mark_done(request_uuid)

    assert await rig.worker.process_one() is ResultOutcome.DUPLICATE

    assert await rig.queued() == []
    assert await rig.claims.processing_depth() == 0
    rig.broker.update_request_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_result_that_cannot_be_read_is_dropped(caplog):
    '''It would fail every time, so it is not retried.'''
    rig = Rig()
    await rig.client.lpush(RESULT_QUEUE_KEY, '{not a result')

    with caplog.at_level(logging.ERROR):
        assert await rig.worker.process_one() is ResultOutcome.UNREADABLE

    assert 'cannot be read' in caplog.text
    assert await rig.claims.processing_depth() == 0
    assert await rig.client.llen(RESULT_QUEUE_KEY) == 0


@pytest.mark.asyncio
async def test_a_failed_hand_off_is_put_back_and_tried_again():
    '''The db being down delays the result; it does not lose it.'''
    rig = Rig()
    await _open_guild(rig)
    request_uuid = await rig.push(_success())
    rig.broker.update_request_status.side_effect = [RuntimeError('db down'), None]

    assert await rig.worker.process_one() is ResultOutcome.RETRY
    assert await rig.claims.processing_depth() == 0
    assert await rig.client.llen(RESULT_QUEUE_KEY) == 1
    assert not await rig.claims.is_done(request_uuid)

    assert await rig.worker.process_one() is ResultOutcome.HANDED_OFF


@pytest.mark.asyncio
@pytest.mark.parametrize('tell_user_fails', [False, True])
async def test_a_result_that_keeps_failing_is_given_up_on_and_the_user_told(tell_user_fails, caplog):
    '''After the last attempt the request is failed and the result dropped, not retried forever.'''
    rig = Rig(max_attempts=2)
    request_uuid = await rig.push(_success())
    rig.broker.update_request_status.side_effect = RuntimeError('boom')
    if not tell_user_fails:
        # The first call per pass raises (the hand-off); the user-facing failure then succeeds.
        rig.broker.update_request_status.side_effect = [RuntimeError('boom'), RuntimeError('boom'), None]

    with caplog.at_level(logging.ERROR):
        assert await rig.worker.process_one() is ResultOutcome.RETRY
        assert await rig.worker.process_one() is ResultOutcome.GAVE_UP

    assert 'Giving up' in caplog.text
    assert ('Could not tell the user' in caplog.text) is tell_user_fails
    assert await rig.claims.processing_depth() == 0
    assert await rig.client.llen(RESULT_QUEUE_KEY) == 0
    assert request_uuid in str(rig.broker.update_request_status.await_args_list[-1])


@pytest.mark.asyncio
async def test_a_hand_off_cut_off_at_shutdown_is_put_back_for_the_next_pod():
    '''Cancelled mid hand-off: the result goes back on the list at once, not when the lease lapses.'''
    rig = Rig()
    await _open_guild(rig)
    await rig.push(_success())
    rig.broker.update_request_status.side_effect = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await rig.worker.process_one()

    assert await rig.claims.processing_depth() == 0
    assert await rig.client.llen(RESULT_QUEUE_KEY) == 1


@pytest.mark.asyncio
async def test_a_cache_clean_up_that_fails_does_not_undo_the_hand_off(caplog):
    '''The result is already acknowledged; the periodic cleanup sweeps what this missed.'''
    rig = Rig()
    await _open_guild(rig)
    request_uuid = await rig.push(_success())
    rig.broker.cache_cleanup.side_effect = RuntimeError('s3 down')

    with caplog.at_level(logging.ERROR):
        assert await rig.worker.process_one() is ResultOutcome.HANDED_OFF

    assert 'cache cleanup after a hand-off failed' in caplog.text
    assert await rig.claims.is_done(request_uuid)
    assert await rig.claims.processing_depth() == 0


@pytest.mark.asyncio
async def test_close_closes_the_db_client_when_there_is_one():
    '''The aiohttp session is closed on shutdown; no db pod means nothing to close.'''
    rig = Rig()
    await rig.worker.close()
    assert rig.playlists.closed is True
    await Rig(playlists=None).worker.close()


# ---------------------------------------------------------------------------
# The loop
# ---------------------------------------------------------------------------

async def _run_until(rig: Rig, done) -> None:
    stop = asyncio.Event()
    task = asyncio.create_task(rig.worker.run(stop, LOOP_HEALTH.register('download_result_worker')))
    for _ in range(200):
        if await done():
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, 2)


@pytest.mark.asyncio
async def test_the_loop_drains_the_list_reaps_dead_workers_and_stops_when_told():
    '''Results claimed by a worker that died are put back and handed on with the rest.'''
    rig = Rig()
    await _open_guild(rig)
    first = await rig.push(_success())
    orphan = _success(_request())
    await rig.client.lpush('discord_bot:broker:results:processing:gone', orphan.model_dump_json())
    second = str(orphan.media_request.uuid)

    async def both_queued():
        return set(await rig.queued()) == {first, second}

    await _run_until(rig, both_queued)

    assert set(await rig.queued()) == {first, second}
    # Registered for the heartbeat, and not self-marked stopped on exit: the pod's drain does that
    assert LOOP_HEALTH.snapshot()['download_result_worker'] == LoopStatus.OK
    POD_LIFECYCLE.advance(Phase.DRAINING)
    assert LOOP_HEALTH.snapshot()['download_result_worker'] == LoopStatus.STOPPED


@pytest.mark.asyncio
async def test_a_pass_that_raises_is_logged_and_the_loop_keeps_going(caplog):
    '''Redis blipping does not end the worker.'''
    rig = Rig()
    calls = []
    real_claim = rig.claims.claim

    async def flaky_claim():
        calls.append(1)
        if len(calls) == 1:
            raise ConnectionError('redis down')
        return await real_claim()

    rig.claims.claim = flaky_claim

    async def retried():
        return len(calls) >= 3

    with caplog.at_level(logging.ERROR):
        await _run_until(rig, retried)

    assert 'pass failed' in caplog.text
    assert len(calls) >= 3


def test_the_worker_names_its_loop_for_the_heartbeat():
    '''A heartbeat series per loop is how an outage shows on the dashboard.'''
    assert download_result_worker.LOOP_DOWNLOAD_RESULT_WORKER == 'download_result_worker'


@pytest.mark.asyncio
async def test_an_idle_loop_is_woken_by_a_result_rather_than_waiting_out_the_interval():
    '''With a 30s idle interval the result is still handed on at once: the put leaves a wake token.'''
    rig = Rig(idle_interval=30.0)
    await _open_guild(rig)
    stop = asyncio.Event()
    task = asyncio.create_task(rig.worker.run(stop, LOOP_HEALTH.register('download_result_worker')))
    await asyncio.sleep(0.1)
    request_uuid = await rig.push(_success())
    await WakeSignal(RedisManager.from_client(rig.client), RESULT_WAKE_KEY).notify()
    for _ in range(100):
        if await rig.queued():
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, 2)
    assert await rig.queued() == [request_uuid]


@pytest.mark.asyncio
async def test_a_failing_idle_wait_is_logged_and_does_not_end_the_worker(mocker, caplog):
    '''The idle wait sits outside the pass guard; an error from it must not silently end the loop.'''
    rig = Rig()
    await _open_guild(rig)
    mocker.patch.object(rig.claims, 'wait_for_result', side_effect=RuntimeError('wait broke'))
    stop = asyncio.Event()
    task = asyncio.create_task(rig.worker.run(stop, LOOP_HEALTH.register('download_result_worker')))
    await asyncio.sleep(0.1)
    assert not task.done()
    request_uuid = await rig.push(_success())
    for _ in range(100):
        if await rig.queued():
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, 2)
    assert await rig.queued() == [request_uuid]
    assert 'wait for a result failed' in caplog.text


@pytest.mark.asyncio
async def test_the_result_is_a_child_of_the_tracks_root_and_still_links_the_command(mocker):
    exporter = record_spans(mocker)
    rig = Rig()
    await _open_guild(rig)
    request = _request(span_context={'trace_id': 0x0AF7651916CD43DD8448EB211C80319C, 'span_id': 0xB7AD6B7169203331, 'trace_flags': 1}, trace_parent={'trace_id': 0x4BF92F3577B34DA6A3CE929D0E0E4736, 'span_id': 0x00F067AA0BA902B7, 'trace_flags': 1})
    await rig.push(_success(request))
    await rig.worker.process_one()
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'broker.process_download_result']
    assert span.context.trace_id == {'trace_id': 0x4BF92F3577B34DA6A3CE929D0E0E4736, 'span_id': 0x00F067AA0BA902B7, 'trace_flags': 1}['trace_id']
    assert span.parent.span_id == {'trace_id': 0x4BF92F3577B34DA6A3CE929D0E0E4736, 'span_id': 0x00F067AA0BA902B7, 'trace_flags': 1}['span_id']
    assert {'trace_id': 0x0AF7651916CD43DD8448EB211C80319C, 'span_id': 0xB7AD6B7169203331, 'trace_flags': 1}['span_id'] in [link.context.span_id for link in span.links]
