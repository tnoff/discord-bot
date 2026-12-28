'''Tests for GuildQueueBroker: the player queue joined to the broker entries behind it.'''
import logging
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
from opentelemetry.trace import SpanKind, StatusCode
from s3_client import ObjectStorageException

from discord_core.clients.redis_client import RedisManager
from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.media_download import MediaDownload
from discord_core.types.media_request import MediaRequest
from discord_core.types.search import SearchResult

from testing.tracing_support import record_spans

from discord_broker.interfaces.broker_protocols import Zone, bucket_for_key
from discord_broker.workers.broker_registry import RedisBrokerRegistry
from discord_broker.workers.cache_manifest import CacheManifest, audio_key_for
from discord_broker.workers.guild_queue import GuildQueueBroker
from discord_broker.workers.guild_queue_registry import (
    ENQUEUE_CLOSED,
    ENQUEUE_DUPLICATE,
    ENQUEUE_FULL,
    ENQUEUE_OK,
    SKIP_NO_PLAYER,
    SKIP_NOT_CURRENT,
    SKIP_OK,
    GuildQueueRegistry,
)
from discord_broker.workers.redis_broker import RedisBroker, _download_from_dict, _download_to_dict

GUILD = 11
BUCKET = 'media-bucket'


def _make() -> tuple[RedisBroker, GuildQueueBroker]:
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    manager = RedisManager.from_client(client)
    broker = RedisBroker(RedisBrokerRegistry(manager), bucket_name=BUCKET)
    return broker, GuildQueueBroker(broker, GuildQueueRegistry(manager))


def _request(guild_id: int = GUILD, title_hint: str = 'x') -> MediaRequest:
    return MediaRequest(
        guild_id=guild_id,
        channel_id=2,
        requester_name='tester',
        requester_id=9,
        search_result=SearchResult(
            search_type=SearchType.DIRECT,
            raw_search_string=f'https://example.com/{title_hint}',
        ),
    )


def _download(request: MediaRequest, title: str = 'Video', file_path: str | None = 'key.mp3',
              cache_hit: bool = False) -> MediaDownload:
    download = MediaDownload(
        Path(file_path) if file_path else None,
        {
            'id': title,
            'title': title,
            'webpage_url': f'https://example.com/{title}',
            'uploader': 'Someone',
            'duration': 90,
            'extractor': 'youtube',
        },
        request,
    )
    download.cache_hit = cache_hit
    return download


async def _available(broker: RedisBroker, title: str, **kwargs) -> str:
    '''Register a finished download so it is AVAILABLE, and return its uuid.'''
    request = _request(title_hint=title)
    await broker.register_request(request)
    await broker.register_download(_download(request, title, **kwargs))
    return str(request.uuid)


async def _queued(broker: RedisBroker, queues: GuildQueueBroker, *titles: str) -> list[str]:
    uuids = []
    for title in titles:
        uuid = await _available(broker, title)
        assert await queues.enqueue(GUILD, uuid) == ENQUEUE_OK
        uuids.append(uuid)
    return uuids


async def _titles(queues: GuildQueueBroker) -> list[str]:
    return [entry.download.title for entry in (await queues.get_queue(GUILD)).items]


# ---------------------------------------------------------------------------
# cache_hit survives the registry round trip (history and analytics need it)
# ---------------------------------------------------------------------------

def test_cache_hit_round_trips_through_the_entry_dict():
    '''cache_hit used to be dropped on the way into Redis.'''
    request = _request()
    for flag in (True, False):
        stored = _download_to_dict(_download(request, cache_hit=flag))
        assert stored['cache_hit'] is flag
        assert _download_from_dict(stored, request).cache_hit is flag


@pytest.mark.asyncio
async def test_get_entries_batches_and_marks_missing():
    '''Several entries in one call, None for the ones that are gone.'''
    broker, queues = _make()
    [first] = await _queued(broker, queues, 'one')
    entries = await broker.get_entries([first, 'missing'])
    assert entries[0].download.title == 'one'
    assert entries[1] is None
    assert await broker.get_entries([]) == []


def test_entries_stored_before_cache_hit_existed_read_as_a_cache_miss():
    '''Entries already in Redis have no cache_hit key; they must still load.'''
    request = _request()
    stored = _download_to_dict(_download(request))
    del stored['cache_hit']
    assert _download_from_dict(stored, request).cache_hit is False


# ---------------------------------------------------------------------------
# enqueue / read
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_enqueue_reports_each_rejection():
    '''Closed, full and duplicate all come back as results, not exceptions.'''
    broker, queues = _make()
    first = await _available(broker, 'one')
    second = await _available(broker, 'two')
    assert await queues.enqueue(GUILD, first, max_size=1) == ENQUEUE_OK
    assert await queues.enqueue(GUILD, second, max_size=1) == ENQUEUE_FULL
    assert await queues.enqueue(GUILD, first, max_size=5) == ENQUEUE_DUPLICATE
    await queues.close(GUILD)
    assert await queues.enqueue(GUILD, second) == ENQUEUE_CLOSED


@pytest.mark.asyncio
async def test_get_guild_queue_returns_entries_in_play_order():
    '''Reading the queue loads the entry behind every uuid.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two', 'three')
    queue = await queues.get_queue(GUILD)
    assert [str(entry.request.uuid) for entry in queue.items] == uuids
    assert [entry.download.title for entry in queue.items] == ['one', 'two', 'three']
    assert all(entry.zone is Zone.AVAILABLE for entry in queue.items)
    assert queue.version == 3
    assert queue.playing is None
    assert queue.skip_for is None
    assert queue.closed is False


@pytest.mark.asyncio
async def test_get_guild_queue_skips_entries_that_are_gone(caplog):
    '''A uuid whose entry expired is left out of the read, with a warning.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two')
    await broker._registry.delete_entry(uuids[0])  # pylint: disable=protected-access
    with caplog.at_level(logging.WARNING):
        assert await _titles(queues) == ['two']
    assert uuids[0] in caplog.text


@pytest.mark.asyncio
async def test_poll_reports_version_and_skip():
    '''The gateway's cheap poll passes straight through.'''
    broker, queues = _make()
    assert await queues.poll(GUILD) == (0, None)
    await _queued(broker, queues, 'one')
    assert await queues.poll(GUILD) == (1, None)


# ---------------------------------------------------------------------------
# remove / bump / shuffle / clear
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_remove_returns_the_entry_and_drops_it():
    '''Removing a queued track tells the caller what it was and deletes the entry.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two', 'three')
    removed = await queues.remove(GUILD, uuids[1])
    assert removed.download.title == 'two'
    assert await _titles(queues) == ['one', 'three']
    assert await broker.get_entry(uuids[1]) is None


@pytest.mark.asyncio
async def test_remove_of_a_track_not_queued_leaves_its_entry_alone():
    '''If the track already left the queue, its entry (now playing, say) is not touched.'''
    broker, queues = _make()
    uuid = await _available(broker, 'one')
    assert await queues.remove(GUILD, uuid) is None
    assert await broker.get_entry(uuid) is not None


@pytest.mark.asyncio
async def test_remove_when_the_entry_is_already_gone_still_dequeues():
    '''A dangling uuid can still be removed from the list; there is just no entry to report.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one')
    await broker._registry.delete_entry(uuids[0])  # pylint: disable=protected-access
    assert await queues.remove(GUILD, uuids[0]) is None
    assert (await queues._queues.queue_state(GUILD)).queue == []  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_bump_returns_the_entry_and_moves_it_first():
    '''Bump reports the track and puts it at the head.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two', 'three')
    bumped = await queues.bump(GUILD, uuids[2])
    assert bumped.download.title == 'three'
    assert await _titles(queues) == ['three', 'one', 'two']


@pytest.mark.asyncio
async def test_bump_of_a_track_not_queued_is_none():
    '''Bumping something that is not queued reports nothing and changes nothing.'''
    broker, queues = _make()
    await _queued(broker, queues, 'one')
    assert await queues.bump(GUILD, 'nope') is None
    assert await _titles(queues) == ['one']


@pytest.mark.asyncio
async def test_shuffle_keeps_every_entry():
    '''Shuffle reorders the queue without losing anything.'''
    broker, queues = _make()
    await _queued(broker, queues, *[f't{i}' for i in range(8)])
    assert await queues.shuffle(GUILD) is True
    assert sorted(await _titles(queues)) == sorted(f't{i}' for i in range(8))


@pytest.mark.asyncio
async def test_clear_drops_every_queued_entry():
    '''Clear removes the entries, not just the list, and says how many.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two')
    assert await queues.clear(GUILD) == 2
    assert await _titles(queues) == []
    for uuid in uuids:
        assert await broker.get_entry(uuid) is None


@pytest.mark.asyncio
async def test_clear_of_an_empty_queue_is_zero():
    '''Nothing queued, nothing cleared.'''
    _, queues = _make()
    assert await queues.clear(GUILD) == 0


# ---------------------------------------------------------------------------
# claim
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_claim_of_an_empty_queue_is_none():
    '''Nothing to play.'''
    _, queues = _make()
    assert await queues.claim_next(GUILD, 'gw-1') is None


@pytest.mark.asyncio
async def test_claim_checks_out_and_marks_playing():
    '''The claimed track is checked out to the guild and recorded as now playing.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two')
    claimed = await queues.claim_next(GUILD, 'gw-1')

    assert str(claimed.entry.request.uuid) == uuids[0]
    assert claimed.entry.zone is Zone.CHECKED_OUT
    assert claimed.entry.checked_out_by == GUILD
    assert claimed.checkout.s3_key == 'key.mp3'
    assert claimed.checkout.bucket_name == BUCKET

    queue = await queues.get_queue(GUILD)
    assert [entry.download.title for entry in queue.items] == ['two']
    assert queue.playing.uuid == uuids[0]
    assert queue.playing.gateway_id == 'gw-1'
    assert queue.playing.entry.download.title == 'one'


@pytest.mark.asyncio
async def test_claims_walk_the_queue_in_order():
    '''After one track finishes, the next claim is the next track.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two')
    first = await queues.claim_next(GUILD, 'gw-1')
    await queues.finish(GUILD, str(first.entry.request.uuid), skipped=False, history_cap=5)
    second = await queues.claim_next(GUILD, 'gw-1')
    assert str(second.entry.request.uuid) == uuids[1]


@pytest.mark.asyncio
async def test_claim_skips_a_track_whose_entry_vanished(caplog):
    '''An expired entry is dropped and the next track is claimed instead.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two')
    await broker._registry.delete_entry(uuids[0])  # pylint: disable=protected-access
    with caplog.at_level(logging.WARNING):
        claimed = await queues.claim_next(GUILD, 'gw-1')
    assert str(claimed.entry.request.uuid) == uuids[1]
    assert 'Dropping unplayable' in caplog.text


@pytest.mark.asyncio
async def test_claim_drops_and_releases_a_track_with_no_file():
    '''An entry with nothing to play is released and the queue moves on.'''
    broker, queues = _make()
    request = _request(title_hint='nofile')
    await broker.register_request(request)
    await broker.register_download(_download(request, 'nofile', file_path=None))
    assert await queues.enqueue(GUILD, str(request.uuid)) == ENQUEUE_OK
    good = await _queued(broker, queues, 'good')

    claimed = await queues.claim_next(GUILD, 'gw-1')

    assert str(claimed.entry.request.uuid) == good[0]
    assert await broker.get_entry(str(request.uuid)) is None


@pytest.mark.asyncio
async def test_claim_ends_when_only_unplayable_tracks_remain():
    '''A queue of nothing playable drains to None rather than looping.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one')
    await broker._registry.delete_entry(uuids[0])  # pylint: disable=protected-access
    assert await queues.claim_next(GUILD, 'gw-1') is None


@pytest.mark.asyncio
async def test_claim_recovers_a_track_a_dead_gateway_left_half_started():
    '''Popped and checked out but never confirmed: the retry gets that same track back.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two')
    assert await queues._queues.queue_claim_next(GUILD) == uuids[0]  # pylint: disable=protected-access
    assert await broker.checkout(uuids[0], GUILD) is not None  # ...then the gateway died

    claimed = await queues.claim_next(GUILD, 'gw-2')

    assert str(claimed.entry.request.uuid) == uuids[0]
    assert claimed.checkout.s3_key == 'key.mp3'
    assert (await queues.get_queue(GUILD)).playing.gateway_id == 'gw-2'


@pytest.mark.asyncio
async def test_claim_drops_a_half_started_track_that_has_no_file():
    '''Recovery only helps if there is something to play; a checked-out entry with no file is dropped.'''
    broker, queues = _make()
    request = _request(title_hint='nofile')
    await broker.register_request(request)
    await broker.register_download(_download(request, 'nofile', file_path=None))
    uuid = str(request.uuid)
    assert await queues.enqueue(GUILD, uuid) == ENQUEUE_OK
    assert await queues._queues.queue_claim_next(GUILD) == uuid  # pylint: disable=protected-access
    assert await broker._registry.atomic_checkout(uuid, GUILD) is True  # pylint: disable=protected-access

    assert await queues.claim_next(GUILD, 'gw-1') is None

    assert await broker.get_entry(uuid) is None


@pytest.mark.asyncio
async def test_claim_does_not_steal_a_track_checked_out_by_another_guild():
    '''An entry held by a different guild is not ours to play; it is dropped from this queue.'''
    broker, queues = _make()
    uuid = (await _queued(broker, queues, 'one'))[0]
    await queues._queues.queue_claim_next(GUILD)  # pylint: disable=protected-access
    assert await broker.checkout(uuid, GUILD + 1) is not None
    assert await queues.claim_next(GUILD, 'gw-1') is None


@pytest.mark.asyncio
async def test_claim_that_loses_the_guild_mid_flight_releases_the_entry():
    '''If the guild closes while a track is being checked out, nothing is left checked out.'''
    broker, queues = _make()
    uuid = (await _queued(broker, queues, 'one'))[0]
    queues._queues.confirm_claim = AsyncMock(return_value=False)  # pylint: disable=protected-access
    assert await queues.claim_next(GUILD, 'gw-1') is None
    assert await broker.get_entry(uuid) is None


# ---------------------------------------------------------------------------
# skip / heartbeat / finish
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_skip_follows_the_playing_track():
    '''A skip works for the playing track, not for anything else.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one', 'two')
    assert await queues.skip(GUILD, uuids[0]) == SKIP_NO_PLAYER
    await queues.claim_next(GUILD, 'gw-1')
    assert await queues.skip(GUILD, uuids[1]) == SKIP_NOT_CURRENT
    assert await queues.skip(GUILD, uuids[0]) == SKIP_OK
    assert (await queues.get_queue(GUILD)).skip_for == uuids[0]
    # two enqueues and one claim
    assert await queues.poll(GUILD) == (3, uuids[0])


@pytest.mark.asyncio
async def test_heartbeat_follows_the_playing_track():
    '''The heartbeat only holds for the track that is actually playing.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'one')
    assert await queues.heartbeat(GUILD, uuids[0]) is False
    await queues.claim_next(GUILD, 'gw-1')
    assert await queues.heartbeat(GUILD, uuids[0]) is True


@pytest.mark.asyncio
async def test_finish_records_history_and_releases_the_entry():
    '''A track that played out is remembered in full, then its entry goes away.'''
    broker, queues = _make()
    request = _request(title_hint='hist')
    request.added_from_history = True
    await broker.register_request(request)
    await broker.register_download(_download(request, 'hist', cache_hit=True))
    await queues.enqueue(GUILD, str(request.uuid))
    await queues.claim_next(GUILD, 'gw-1')

    await queues.finish(GUILD, str(request.uuid), skipped=False, history_cap=5)

    [item] = await queues.get_history(GUILD)
    assert item['uuid'] == str(request.uuid)
    assert item['guild_id'] == GUILD
    assert item['requester_name'] == 'tester'
    assert item['requester_id'] == 9
    assert item['added_from_history'] is True
    assert item['title'] == 'hist'
    assert item['webpage_url'] == 'https://example.com/hist'
    assert item['uploader'] == 'Someone'
    assert item['duration'] == 90
    assert item['cache_hit'] is True
    assert await broker.get_entry(str(request.uuid)) is None
    assert (await queues.get_queue(GUILD)).playing is None


@pytest.mark.asyncio
async def test_finish_skipped_track_releases_without_history():
    '''A skipped track is cleaned up but not remembered.'''
    broker, queues = _make()
    uuid = (await _queued(broker, queues, 'one'))[0]
    await queues.claim_next(GUILD, 'gw-1')
    await queues.skip(GUILD, uuid)

    await queues.finish(GUILD, uuid, skipped=True, history_cap=5)

    assert await queues.get_history(GUILD) == []
    assert await broker.get_entry(uuid) is None
    assert (await queues.get_queue(GUILD)).skip_for is None


@pytest.mark.asyncio
async def test_finish_when_the_entry_is_already_gone_still_clears_playing():
    '''No entry means no history item, but the now-playing record must still clear.'''
    broker, queues = _make()
    uuid = (await _queued(broker, queues, 'one'))[0]
    await queues.claim_next(GUILD, 'gw-1')
    await broker._registry.delete_entry(uuid)  # pylint: disable=protected-access

    await queues.finish(GUILD, uuid, skipped=False, history_cap=5)

    assert await queues.get_history(GUILD) == []
    assert (await queues.get_queue(GUILD)).playing is None


@pytest.mark.asyncio
async def test_playing_entry_gone_is_reported_without_entry():
    '''If the playing entry expired, the playing record still reads, with no entry attached.'''
    broker, queues = _make()
    uuid = (await _queued(broker, queues, 'one'))[0]
    await queues.claim_next(GUILD, 'gw-1')
    await broker._registry.delete_entry(uuid)  # pylint: disable=protected-access
    playing = (await queues.get_queue(GUILD)).playing
    assert playing.uuid == uuid
    assert playing.entry is None


# ---------------------------------------------------------------------------
# close / open
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_close_releases_queued_claimed_and_playing_entries():
    '''Shutting a player down leaves no entry held on its behalf.'''
    broker, queues = _make()
    uuids = await _queued(broker, queues, 'playing', 'queued-1', 'queued-2')
    await queues.claim_next(GUILD, 'gw-1')
    late = await _available(broker, 'late')
    await queues.enqueue(GUILD, late)
    # Leave queued-1 popped but unconfirmed, as if the gateway died mid-claim.
    assert await queues._queues.queue_claim_next(GUILD) == uuids[1]  # pylint: disable=protected-access
    # Held: playing, the unconfirmed claim, and two still queued (queued-2, late).
    assert await queues.close(GUILD) == 4

    for uuid in uuids + [late]:
        assert await broker.get_entry(uuid) is None
    queue = await queues.get_queue(GUILD)
    assert queue.closed is True
    assert queue.items == []
    assert queue.playing is None


@pytest.mark.asyncio
async def test_close_of_an_idle_guild_releases_nothing():
    '''Nothing held, nothing released.'''
    _, queues = _make()
    assert await queues.close(GUILD) == 0


@pytest.mark.asyncio
async def test_open_lets_the_next_player_enqueue():
    '''A fresh player reopens the guild its predecessor closed.'''
    broker, queues = _make()
    await queues.close(GUILD)
    uuid = await _available(broker, 'one')
    assert await queues.enqueue(GUILD, uuid) == ENQUEUE_CLOSED
    await queues.open(GUILD, 555)
    assert await queues.enqueue(GUILD, uuid) == ENQUEUE_OK


# ---------------------------------------------------------------------------
# play records for the history worker
# ---------------------------------------------------------------------------

def _make_recording() -> tuple[RedisBroker, GuildQueueBroker]:
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    manager = RedisManager.from_client(client)
    broker = RedisBroker(RedisBrokerRegistry(manager), bucket_name=BUCKET)
    return broker, GuildQueueBroker(broker, GuildQueueRegistry(manager), record_plays=True)


@pytest.mark.asyncio
async def test_a_played_track_is_queued_for_recording_with_everything_the_worker_needs():
    '''The record carries what the db calls take: guild, URL, title, uploader, duration, cache hit.'''
    broker, queues = _make_recording()
    request = _request(title_hint='hist')
    request.added_from_history = True
    await broker.register_request(request)
    await broker.register_download(_download(request, 'hist', cache_hit=True))
    await queues.enqueue(GUILD, str(request.uuid))
    await queues.claim_next(GUILD, 'gw-1')

    await queues.finish(GUILD, str(request.uuid), skipped=False, history_cap=5)

    event = await queues._queues.pop_history_event()  # pylint: disable=protected-access
    assert event['guild_id'] == GUILD
    assert event['webpage_url'] == 'https://example.com/hist'
    assert event['title'] == 'hist'
    assert event['uploader'] == 'Someone'
    assert event['duration'] == 90
    assert event['cache_hit'] is True
    assert event['added_from_history'] is True


@pytest.mark.asyncio
async def test_a_skipped_track_is_not_queued_for_recording():
    '''Skipped tracks were never recorded.'''
    broker, queues = _make_recording()
    [uuid] = await _queued(broker, queues, 'one')
    await queues.claim_next(GUILD, 'gw-1')
    await queues.finish(GUILD, uuid, skipped=True, history_cap=5)
    assert (await queues._queues.history_event_backlog())[0] == 0  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_nothing_is_queued_for_recording_unless_asked():
    '''Without a db pod to record in, records would pile up in Redis with nothing to drain them.'''
    broker, queues = _make()
    [uuid] = await _queued(broker, queues, 'one')
    await queues.claim_next(GUILD, 'gw-1')
    await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
    assert (await queues._queues.history_event_backlog())[0] == 0  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# Split queue and cache buckets (discord-bot#1188)
# ---------------------------------------------------------------------------

CACHE_BUCKET = 'cache-bucket'
S3 = 'discord_broker.workers.redis_broker'


def _make_split(video_cache=None) -> tuple[RedisBroker, GuildQueueBroker]:
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    manager = RedisManager.from_client(client)
    broker = RedisBroker(RedisBrokerRegistry(manager), video_cache=video_cache, bucket_name=BUCKET,
                         cache_bucket_name=CACHE_BUCKET)
    return broker, GuildQueueBroker(broker, GuildQueueRegistry(manager), retire_download=broker.retire_download)


def _catalog() -> MagicMock:
    video_cache = MagicMock()
    video_cache.touch_link = AsyncMock(return_value=True)
    return video_cache


def _cache_key(title: str) -> str:
    """Where a promoted `title.pcm` lands: under its URL's prefix in the cache bucket."""
    return audio_key_for(f'https://example.com/{title}', f'{title}.pcm')


async def _playing(broker: RedisBroker, queues: GuildQueueBroker, title: str, **kwargs) -> str:
    """Register a download, queue it and claim it, so it is the playing track."""
    uuid = await _available(broker, title, **kwargs)
    await queues.enqueue(GUILD, uuid)
    await queues.claim_next(GUILD, 'gw-1')
    return uuid


@pytest.mark.asyncio
async def test_split_registering_a_download_links_nothing():
    """A fresh download joins the cache after it plays, and a hit was linked when it was found."""
    video_cache = _catalog()
    broker, _ = _make_split(video_cache)
    await _available(broker, 'fresh', file_path='queue/fresh.pcm')
    await _available(broker, 'hit', file_path='cache/0123456789abcdef/hit.pcm', cache_hit=True)
    video_cache.touch_link.assert_not_awaited()


def test_bucket_for_key_follows_the_prefix_only_when_split():
    """A cache/ key is in the cache bucket; everything else, and everything without a split, is in bucket_name."""
    assert bucket_for_key('queue/a.pcm', BUCKET, CACHE_BUCKET) == BUCKET
    assert bucket_for_key('cache/a.pcm', BUCKET, CACHE_BUCKET) == CACHE_BUCKET
    assert bucket_for_key('a.pcm', BUCKET, CACHE_BUCKET) == BUCKET
    assert bucket_for_key('cache/a.pcm', BUCKET, None) == BUCKET


@pytest.mark.asyncio
async def test_split_claim_names_the_bucket_of_the_key():
    """The claimed track's checkout points at the bucket its key lives in."""
    broker, queues = _make_split()
    await _playing(broker, queues, 'queued', file_path='queue/queued.pcm')
    playing = (await queues.get_queue(GUILD)).playing
    assert playing.entry.download.file_path == Path('queue/queued.pcm')
    cached = await _available(broker, 'cached', file_path='cache/0123456789abcdef/cached.pcm', cache_hit=True)
    checkout = await broker.checkout(cached, GUILD)
    assert checkout.bucket_name == CACHE_BUCKET
    assert checkout.s3_key == 'cache/0123456789abcdef/cached.pcm'
    assert (await queues.claim_next(GUILD, 'gw-1')) is None  # nothing else queued


@pytest.mark.asyncio
async def test_finish_played_track_is_promoted_to_the_cache_then_deleted_from_the_queue(caplog):
    """A played track is copied under its URL's prefix, committed by its manifest, linked, and removed from the queue bucket."""
    video_cache = _catalog()
    broker, queues = _make_split(video_cache)
    uuid = await _playing(broker, queues, 'song', file_path='queue/song.pcm')
    calls = []

    def fake_get(bucket, key, path):
        calls.append(('get', bucket, key))
        Path(path).write_bytes(b'pcm')

    def fake_upload(bucket, path, key):
        calls.append(('upload', bucket, key, Path(path).read_bytes()))

    async def fake_write(bucket, manifest):
        calls.append(('manifest', bucket, manifest.audio_key, manifest.url, manifest.title))
        return True

    with patch(f'{S3}.get_file_async', side_effect=fake_get), patch(f'{S3}.upload_file_async', side_effect=fake_upload), \
            patch(f'{S3}.write_manifest', side_effect=fake_write), \
            patch(f'{S3}.delete_file_async', side_effect=lambda bucket, key: calls.append(('delete', bucket, key))):
        with caplog.at_level(logging.INFO, logger='main'):
            await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
            await queues.wait_for_retired()

    key = _cache_key('song')
    assert f'Cached https://example.com/song as {key} for guild {GUILD}' in caplog.text
    assert calls == [('get', BUCKET, 'queue/song.pcm'),
                     ('upload', CACHE_BUCKET, key, b'pcm'),
                     ('manifest', CACHE_BUCKET, key, 'https://example.com/song', 'song'),
                     ('delete', BUCKET, 'queue/song.pcm')]
    video_cache.touch_link.assert_awaited_once_with(GUILD, key, None)


@pytest.mark.asyncio
async def test_finish_skipped_track_is_deleted_without_being_cached():
    """A skipped track never reaches the cache; only its queue object goes."""
    video_cache = _catalog()
    broker, queues = _make_split(video_cache)
    uuid = await _playing(broker, queues, 'song', file_path='queue/song.pcm')
    await queues.skip(GUILD, uuid)

    with patch(f'{S3}.get_file_async') as get_file, patch(f'{S3}.upload_file_async') as upload_file, \
            patch(f'{S3}.delete_file_async') as delete_file:
        await queues.finish(GUILD, uuid, skipped=True, history_cap=5)
        await queues.wait_for_retired()

    delete_file.assert_called_once_with(BUCKET, 'queue/song.pcm')
    get_file.assert_not_called()
    upload_file.assert_not_called()
    video_cache.touch_link.assert_not_awaited()


@pytest.mark.asyncio
async def test_retire_keeps_a_queue_object_another_entry_still_uses():
    """The same song queued twice shares one queue key, so the first to finish must not delete it."""
    video_cache = _catalog()
    broker, queues = _make_split(video_cache)
    uuid = await _playing(broker, queues, 'song', file_path='queue/song.pcm')
    await _available(broker, 'song-again', file_path='queue/song.pcm')

    with patch(f'{S3}.get_file_async', side_effect=lambda bucket, key, path: Path(path).write_bytes(b'pcm')), \
            patch(f'{S3}.upload_file_async'), patch(f'{S3}.write_manifest', return_value=True), \
            patch(f'{S3}.delete_file_async') as delete_file:
        await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
        await queues.wait_for_retired()

    delete_file.assert_not_called()
    video_cache.touch_link.assert_awaited_once()


@pytest.mark.asyncio
async def test_retire_leaves_cache_objects_alone():
    """A track played from the cache (a hit) has nothing in the queue bucket to promote or delete."""
    video_cache = _catalog()
    broker, queues = _make_split(video_cache)
    uuid = await _playing(broker, queues, 'hit', file_path='cache/0123456789abcdef/hit.pcm', cache_hit=True)

    with patch(f'{S3}.get_file_async') as get_file, patch(f'{S3}.delete_file_async') as delete_file:
        await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
        await queues.wait_for_retired()

    get_file.assert_not_called()
    delete_file.assert_not_called()
    video_cache.touch_link.assert_not_awaited()


@pytest.mark.asyncio
async def test_retire_failed_copy_keeps_the_queue_object_and_does_not_raise(caplog):
    """If the copy fails the object is left for the bucket's expiry rather than lost, and the failure is logged."""
    video_cache = _catalog()
    broker, queues = _make_split(video_cache)
    uuid = await _playing(broker, queues, 'song', file_path='queue/song.pcm')

    with caplog.at_level(logging.WARNING), \
            patch(f'{S3}.get_file_async', side_effect=ObjectStorageException('boom')), \
            patch(f'{S3}.delete_file_async') as delete_file:
        await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
        await queues.wait_for_retired()

    delete_file.assert_not_called()
    video_cache.touch_link.assert_not_awaited()
    assert 'Could not retire queue/song.pcm' in caplog.text


@pytest.mark.asyncio
async def test_retire_failure_in_the_db_is_logged_by_the_task(caplog):
    """A db error after the commit surfaces as a warning, not as an unretrieved task exception."""
    video_cache = _catalog()
    video_cache.touch_link = AsyncMock(side_effect=RuntimeError('db down'))
    broker, queues = _make_split(video_cache)
    uuid = await _playing(broker, queues, 'song', file_path='queue/song.pcm')

    with caplog.at_level(logging.WARNING), \
            patch(f'{S3}.get_file_async', side_effect=lambda bucket, key, path: Path(path).write_bytes(b'pcm')), \
            patch(f'{S3}.upload_file_async'), patch(f'{S3}.write_manifest', return_value=True), \
            patch(f'{S3}.delete_file_async') as delete_file:
        await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
        await queues.wait_for_retired()

    assert 'Retiring a queue-bucket object failed' in caplog.text
    # The entry is committed but unlinked, so the sweep collects it once it is old and unused; the queue
    # object stays for the bucket's expiry.
    delete_file.assert_not_called()


@pytest.mark.asyncio
async def test_promote_that_loses_the_race_drops_its_copy_and_links_the_winners():
    """A second promotion of a URL (another digest in the key) deletes its own audio and links the one that won."""
    video_cache = _catalog()
    broker, queues = _make_split(video_cache)
    uuid = await _playing(broker, queues, 'song', file_path='queue/song.pcm')
    winner = CacheManifest(url='https://example.com/song', audio_key='cache/0123456789abcdef/other.pcm')

    with patch(f'{S3}.get_file_async', side_effect=lambda bucket, key, path: Path(path).write_bytes(b'pcm')), \
            patch(f'{S3}.upload_file_async'), patch(f'{S3}.write_manifest', return_value=False), \
            patch(f'{S3}.read_manifest', return_value=winner), patch(f'{S3}.delete_file_async') as delete_file:
        await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
        await queues.wait_for_retired()

    assert [call.args for call in delete_file.call_args_list] == [(CACHE_BUCKET, _cache_key('song')),
                                                                  (BUCKET, 'queue/song.pcm')]
    video_cache.touch_link.assert_awaited_once_with(GUILD, 'cache/0123456789abcdef/other.pcm', None)


@pytest.mark.asyncio
@pytest.mark.parametrize('winner', [None, 'same'], ids=['gone', 'same-audio'])
async def test_promote_that_loses_the_race_keeps_audio_the_winner_shares(winner):
    """The same bytes make the same key, so deleting this copy would delete the winner's: it stays."""
    video_cache = _catalog()
    broker, queues = _make_split(video_cache)
    uuid = await _playing(broker, queues, 'song', file_path='queue/song.pcm')
    manifest = CacheManifest(url='https://example.com/song', audio_key=_cache_key('song')) if winner else None

    with patch(f'{S3}.get_file_async', side_effect=lambda bucket, key, path: Path(path).write_bytes(b'pcm')), \
            patch(f'{S3}.upload_file_async'), patch(f'{S3}.write_manifest', return_value=False), \
            patch(f'{S3}.read_manifest', return_value=manifest), patch(f'{S3}.delete_file_async') as delete_file:
        await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
        await queues.wait_for_retired()

    assert [call.args for call in delete_file.call_args_list] == [(BUCKET, 'queue/song.pcm')]
    video_cache.touch_link.assert_awaited_once_with(GUILD, _cache_key('song'), None)


@pytest.mark.asyncio
async def test_retire_does_nothing_without_split_buckets():
    """With one bucket the object is the cache entry and is never touched here."""
    broker, queues = _make()
    uuid = await _playing(broker, queues, 'song', file_path='queue/song.pcm')

    with patch(f'{S3}.delete_file_async') as delete_file:
        await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
        await queues.wait_for_retired()

    delete_file.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('split,file_path', [(False, 'queue/song.pcm'), (True, None), (True, 'song.pcm')])
async def test_retire_download_ignores_what_is_not_a_queue_object(split, file_path):
    """No cache bucket, no file path, or a key outside queue/ (from before the split) is none of retire_download's business."""
    broker, _ = _make_split(_catalog()) if split else _make()
    download = _download(_request(), 'song', file_path=file_path)

    with patch(f'{S3}.delete_file_async') as delete_file, patch(f'{S3}.get_file_async') as get_file:
        await broker.retire_download(download, played=True)
        await broker.retire_download(None, played=True)

    delete_file.assert_not_called()
    get_file.assert_not_called()


@pytest.mark.asyncio
async def test_close_and_clear_delete_queue_objects_without_caching():
    """Tracks dropped before they play (cleared or the guild closed) lose their queue object and are not cached."""
    video_cache = _catalog()
    broker, queues = _make_split(video_cache)
    await _queued_split(broker, queues, 'one', 'two')

    with patch(f'{S3}.delete_file_async') as delete_file, patch(f'{S3}.get_file_async') as get_file:
        assert await queues.clear(GUILD) == 2
        await queues.wait_for_retired()
    assert sorted(call.args for call in delete_file.call_args_list) == [
        (BUCKET, 'queue/one.pcm'), (BUCKET, 'queue/two.pcm')]
    get_file.assert_not_called()

    await _queued_split(broker, queues, 'three')
    with patch(f'{S3}.delete_file_async') as delete_file:
        await queues.close(GUILD)
        await queues.wait_for_retired()
    delete_file.assert_called_once_with(BUCKET, 'queue/three.pcm')
    video_cache.touch_link.assert_not_awaited()


async def _queued_split(broker: RedisBroker, queues: GuildQueueBroker, *titles: str) -> list[str]:
    uuids = []
    for title in titles:
        uuid = await _available(broker, title, file_path=f'queue/{title}.pcm')
        assert await queues.enqueue(GUILD, uuid) == ENQUEUE_OK
        uuids.append(uuid)
    return uuids


@pytest.mark.asyncio
async def test_discard_deletes_only_a_queue_object_when_split():
    """A download that could not be enqueued loses its queue object but never a cached one."""
    broker, _ = _make_split(_catalog())
    queued = await _available(broker, 'queued', file_path='queue/queued.pcm')
    cached = await _available(broker, 'cached', file_path='cache/cached.pcm', cache_hit=True)

    with patch(f'{S3}.delete_file_async') as delete_file:
        await broker.discard(queued)
        await broker.discard(cached)

    delete_file.assert_called_once_with(BUCKET, 'queue/queued.pcm')


@pytest.mark.asyncio
@pytest.mark.parametrize('fails', [False, True], ids=['retired', 'failed'])
async def test_retiring_a_queue_object_is_a_span_of_its_own_linked_to_the_request(mocker, fails):
    """The clean-up outlives the request that ended the entry, so it is a root with a link back, ERROR on a failure."""
    exporter = record_spans(mocker)
    tracer = mocker.patch('discord_broker.workers.guild_queue.capture_span_context',
                          return_value={'trace_id': 0x0AF7651916CD43DD8448EB211C80319C,
                                        'span_id': 0xB7AD6B7169203331, 'trace_flags': 1})
    video_cache = _catalog()
    broker, queues = _make_split(video_cache)
    uuid = await _playing(broker, queues, 'song', file_path='queue/song.pcm')
    failure = ObjectStorageException('boom') if fails else None
    with patch(f'{S3}.get_file_async', side_effect=failure), patch(f'{S3}.upload_file_async'), \
            patch(f'{S3}.write_manifest', return_value=True), patch(f'{S3}.delete_file_async'):
        await queues.finish(GUILD, uuid, skipped=False, history_cap=5)
        await queues.wait_for_retired()
    tracer.assert_called()
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'broker.retire_download']
    assert span.kind is SpanKind.INTERNAL
    assert span.parent is None
    assert [link.context.span_id for link in span.links] == [0xB7AD6B7169203331]
    assert (span.status.status_code is StatusCode.ERROR) is fails
