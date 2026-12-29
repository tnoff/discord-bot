'''
Unit tests for RedisDownloadWorker.

Single-instance coverage of the Redis queue surface: key schema, submit/routing,
round-robin pops, the per-egress YouTube backoff claim, and the shared failure
ZSETs.  Cross-pod coherency lives in test_redis_download_worker_multipod.py.
'''
# White-box tests: they drive the worker's protected pop/backoff internals and
# inspect its Redis client directly, so protected-access is expected here.
# pylint: disable=protected-access
import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import fakeredis.aioredis
import pytest
from redis.exceptions import RedisError
from opentelemetry.instrumentation.redis import RedisInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import ExitEarlyException
from discord_core.types.download import DownloadErrorType, DownloadResult, DownloadStatus

from discord_core.types.queue import PutsBlocked

from discord_downloader.workers.redis_download_worker import (
    RedisDownloadWorker, DirectItemAvailableException,
    DEFERRED_RETRIES_KEY, FAILURES_DIRECT_KEY, GUILDS_DIRECT_KEY, GUILDS_YOUTUBE_KEY,
    IDLE_WAIT_MINIMUM_SECONDS, IDLE_WAIT_SECONDS, PROBE_DOWN_HOLD_SECONDS, WAKE_DIRECT_KEY, WAKE_KEY,
    probe_failures_key, youtube_failures_key, youtube_wait_until_key,
)

from testing.fakes.worker_requests import queue_request
from testing.guild_queue_worker_suite import GuildQueueWorkerSuite, spy_redis_writes


def _manager() -> RedisManager:
    return RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))


def _worker(manager=None, *, egress='default', wait_min=10, variance=2, park=0, probe_limit=3,
            suppress_download_readiness_auto_instrumentation=True):
    worker = RedisDownloadWorker(
        None, Path('/tmp'),
        redis_manager=manager or _manager(),
        youtube_egress_key=egress,
        failure_park_seconds=park,
        probe_failure_limit=probe_limit,
        wait_period_minimum=wait_min,
        wait_period_max_variance=variance,
        retry_cadence=[30],
        suppress_download_readiness_auto_instrumentation=(
            suppress_download_readiness_auto_instrumentation),
    )
    # Disable the cold-start floor so pops aren't blocked unless a test sets one.
    worker._startup_wait_until = 0.0
    worker._wait_timestamp = None
    return worker


def _pool_worker(manager=None, *, exits=('us-lax-wg-001', 'us-nyc-wg-301'), wait_min=10):
    '''A worker in pool (socks5) egress mode fanning out across the given exits.'''
    worker = RedisDownloadWorker(
        None, Path('/tmp'),
        redis_manager=manager or _manager(),
        wait_period_minimum=wait_min, wait_period_max_variance=2, retry_cadence=[30],
        egress_mode='mullvad-socks5', egress_exits=list(exits),
    )
    worker._startup_wait_until = 0.0
    worker._wait_timestamp = None
    return worker


def _result(media_request, *, success=True, error_type=None, extractor=None) -> DownloadResult:
    return DownloadResult(
        status=DownloadStatus(success=success, error_type=error_type,
                              error_detail=None if success else 'boom'),
        media_request=media_request,
        ytdlp_data={'extractor': extractor} if extractor else {},
        file_name=Path('/tmp/x.pcm') if success else None,
    )


class TestDownloadGuildQueue(GuildQueueWorkerSuite):
    '''The shared guild-queue cases, against the download worker.'''
    guilds_key = GUILDS_YOUTUBE_KEY

    def make_worker(self):
        return _worker()

    def make_request(self, guild_id=7):
        return queue_request(guild_id=guild_id)

    async def pop(self, worker):
        # A YouTube pop claims the pod's wait window, which would turn the next pop away.
        await worker._manager.client.delete(worker._youtube_wait_until_key)
        return await worker._merged_get_nowait()


# --------------------------------------------------------------------------- #
# Key / score helpers
# --------------------------------------------------------------------------- #

def test_key_helpers():
    w = _worker()
    assert w._request_key('abc') == 'discord_bot:download:request:abc'
    assert w._guild_queue_key(7, direct=False).endswith(':youtube')
    assert w._guild_queue_key(7, direct=True).endswith(':direct')
    assert w._guild_queue_key(7, direct=False) != w._guild_queue_key(7, direct=True)
    assert w._guild_blocked_key(7) != w._guild_blocked_key(8)
    assert w._guilds_zset_key(direct=False) == GUILDS_YOUTUBE_KEY
    assert w._guilds_zset_key(direct=True) == GUILDS_DIRECT_KEY
    assert w._failures_key(direct=True) == FAILURES_DIRECT_KEY
    assert w._failures_key(direct=False) == youtube_failures_key('default')
    assert w._is_direct(queue_request(direct=True)) is True
    assert w._is_direct(queue_request(direct=False)) is False


def test_default_egress_key_preserves_legacy_schema():
    w = _worker()
    assert w._youtube_wait_until_key == youtube_wait_until_key('default')
    assert w._youtube_wait_until_key.endswith(':default')
    assert w._youtube_failures_key.endswith(':default')


def test_build_score_priority_then_timestamp():
    w = _worker()
    low = w._build_score(5, 5.0)
    high = w._build_score(10, 5.0)
    default = w._build_score(None, 5.0)  # bucket 100
    assert low < high < default
    assert low == 5.0 * 1_000_000_000 + 5.0
    # Within a priority bucket, the earlier queued_at sorts first.
    assert w._build_score(5, 1.0) < w._build_score(5, 9.0)


@pytest.mark.asyncio
async def test_enqueue_stamps_queue_order_once_and_preserves_on_requeue():
    '''queue_order is stamped on first enqueue and reused on re-enqueue, so a
    re-queued (retry / pool-contention bounce) request keeps its ZSET score and
    thus its queue position instead of jumping to the back.'''
    w = _worker()
    now = [100.0]
    w._now_seconds = lambda: now[0]
    mr = queue_request()
    key = w._guild_queue_key(7, direct=False)
    await w._enqueue_request(7, mr)
    assert mr.queue_order == 100.0
    score1 = await w._manager.client.zscore(key, str(mr.uuid))
    now[0] = 500.0  # time advances before the bounce
    await w._enqueue_request(7, mr)
    assert mr.queue_order == 100.0  # not re-stamped
    assert await w._manager.client.zscore(key, str(mr.uuid)) == score1  # position held


def test_startup_floor_armed_by_default():
    w = _worker()
    w._startup_wait_until = 1000.0
    w._now_seconds = lambda: 990.0
    assert w.backoff_seconds_remaining is None  # cache not yet refreshed


# --------------------------------------------------------------------------- #
# submit / routing
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_submit_routes_search_to_youtube_pool():
    w = _worker()
    await w.submit(7, queue_request(guild_id=7, direct=False))
    client = w._manager.client
    assert await client.zcard(w._guild_queue_key(7, direct=False)) == 1
    assert await client.zcard(w._guild_queue_key(7, direct=True)) == 0
    assert await client.zrange(GUILDS_YOUTUBE_KEY, 0, -1) == ['7']


@pytest.mark.asyncio
async def test_submit_routes_direct_to_direct_pool_and_sets_cache():
    w = _worker()
    await w.submit(7, queue_request(guild_id=7, direct=True))
    client = w._manager.client
    assert await client.zcard(w._guild_queue_key(7, direct=True)) == 1
    assert await client.zrange(GUILDS_DIRECT_KEY, 0, -1) == ['7']
    assert w.has_direct_pending is True


@pytest.mark.asyncio
async def test_submit_priority_orders_lower_first():
    w = _worker()
    high = queue_request(guild_id=7)
    low = queue_request(guild_id=7)
    await w.submit(7, high, priority=10)
    await w.submit(7, low, priority=5)
    ordered = await w._manager.client.zrange(w._guild_queue_key(7, direct=False), 0, -1)
    assert ordered == [str(low.uuid), str(high.uuid)]


@pytest.mark.asyncio
async def test_submit_zadd_nx_keeps_round_robin_position():
    w = _worker()
    w._now_seconds = lambda: 100.0
    await w.submit(7, queue_request(guild_id=7))
    w._now_seconds = lambda: 200.0
    await w.submit(7, queue_request(guild_id=7))
    score = await w._manager.client.zscore(GUILDS_YOUTUBE_KEY, '7')
    assert score == 100.0  # NX left the original last-popped position


# --------------------------------------------------------------------------- #
# clear_guild_queue / block_guild / queue_size
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_clear_guild_queue_drops_all_and_empties_tracker():
    w = _worker()
    await w.submit(7, queue_request(guild_id=7))
    await w.submit(7, queue_request(guild_id=7, direct=True))
    dropped = await w.clear_guild_queue(7)
    assert len(dropped) == 2
    client = w._manager.client
    assert await w.queue_size(7) == 0
    assert await client.zrange(GUILDS_YOUTUBE_KEY, 0, -1) == []
    assert await client.zrange(GUILDS_DIRECT_KEY, 0, -1) == []


@pytest.mark.asyncio
async def test_block_guild_sets_marker():
    w = _worker()
    assert await w.block_guild(7) is True
    assert await w._manager.client.get(w._guild_blocked_key(7)) == '1'


@pytest.mark.asyncio
async def test_queue_size_sums_both_pools():
    w = _worker()
    await w.submit(7, queue_request(guild_id=7))
    await w.submit(7, queue_request(guild_id=7))
    await w.submit(7, queue_request(guild_id=7, direct=True))
    assert await w.queue_size(7) == 3
    assert await w.queue_size(99) == 0


# --------------------------------------------------------------------------- #
# pops
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_dequeue_direct_empty_raises_queue_empty():
    w = _worker()
    with pytest.raises(asyncio.QueueEmpty):
        await w._dequeue_direct()
    assert w.has_direct_pending is False


@pytest.mark.asyncio
async def test_dequeue_direct_returns_request():
    w = _worker()
    mr = queue_request(guild_id=7, direct=True)
    await w.submit(7, mr)
    got = await w._dequeue_direct()
    assert str(got.uuid) == str(mr.uuid)


@pytest.mark.asyncio
async def test_merged_get_prefers_direct():
    w = _worker()
    direct = queue_request(guild_id=7, direct=True)
    await w.submit(7, queue_request(guild_id=7, direct=False))
    await w.submit(7, direct)
    got = await w._merged_get_nowait()
    assert str(got.uuid) == str(direct.uuid)


@pytest.mark.asyncio
async def test_merged_get_youtube_when_no_direct():
    w = _worker()
    yt = queue_request(guild_id=7, direct=False)
    await w.submit(7, yt)
    got = await w._merged_get_nowait()
    assert str(got.uuid) == str(yt.uuid)


@pytest.mark.asyncio
async def test_merged_get_empty_raises():
    w = _worker()
    with pytest.raises(asyncio.QueueEmpty):
        await w._merged_get_nowait()


@pytest.mark.asyncio
async def test_merged_get_youtube_backoff_refreshes_cache_and_raises():
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w.submit(7, queue_request(guild_id=7))
    # Arm the shared window in the future so the pop bails.
    await w._manager.client.set(w._youtube_wait_until_key, '1030.0')
    with pytest.raises(asyncio.QueueEmpty):
        await w._merged_get_nowait()
    assert w._wait_timestamp == 1030.0


@pytest.mark.asyncio
async def test_youtube_pop_claims_window_with_ttl():
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w.submit(7, queue_request(guild_id=7))
    got = await w._merged_get_nowait()
    assert got is not None
    client = w._manager.client
    assert float(await client.get(w._youtube_wait_until_key)) == 1010.0
    ttl = await client.ttl(w._youtube_wait_until_key)
    assert 0 < ttl <= w._wait_period_minimum * 4


@pytest.mark.asyncio
async def test_round_robin_rotates_across_guilds_direct():
    w = _worker()
    await w.submit(7, queue_request(guild_id=7, direct=True))
    await w.submit(8, queue_request(guild_id=8, direct=True))
    first = await w._dequeue_direct()
    second = await w._dequeue_direct()
    assert {first.guild_id, second.guild_id} == {7, 8}


@pytest.mark.asyncio
async def test_round_robin_pop_skips_empty_guild_entry():
    w = _worker()
    # A guild listed in the tracker but with no queued request (stale entry).
    await w._manager.client.zadd(GUILDS_DIRECT_KEY, {'7': 1.0})
    assert await w._round_robin_pop(direct=True) is None
    assert await w._manager.client.zrange(GUILDS_DIRECT_KEY, 0, -1) == []


@pytest.mark.asyncio
async def test_youtube_pop_with_stale_guild_entry_returns_none_and_claims_no_window():
    w = _worker()
    w._now_seconds = lambda: 1000.0
    # The pool's ZSET is non-empty, so the lock-free check passes, but the guild has no request.
    await w._manager.client.zadd(GUILDS_YOUTUBE_KEY, {'7': 1.0})
    assert await w._atomic_pop_youtube() is None
    assert await w._manager.client.get(w._youtube_wait_until_key) is None


# --------------------------------------------------------------------------- #
# backoff_wait
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_backoff_wait_raises_on_shutdown():
    w = _worker()
    ev = asyncio.Event()
    ev.set()
    with pytest.raises(ExitEarlyException):
        await w.backoff_wait(ev)


@pytest.mark.asyncio
async def test_backoff_wait_interrupts_on_direct_arrival():
    w = _worker()
    w._startup_wait_until = w._now_seconds() + 100  # long window
    await w.submit(7, queue_request(guild_id=7, direct=True))
    with pytest.raises(DirectItemAvailableException):
        await w.backoff_wait(asyncio.Event())
    assert w.has_direct_pending is True


@pytest.mark.asyncio
async def test_backoff_wait_returns_when_elapsed():
    w = _worker()
    # No window and no direct items -> returns immediately.
    await w.backoff_wait(asyncio.Event())


@pytest.mark.asyncio
async def test_backoff_wait_shutdown_mid_wait():
    w = _worker()
    w._startup_wait_until = w._now_seconds() + 100
    ev = asyncio.Event()
    waiter = asyncio.create_task(w.backoff_wait(ev))
    await asyncio.sleep(0.05)
    assert not waiter.done()
    ev.set()
    with pytest.raises(ExitEarlyException):
        await asyncio.wait_for(waiter, 1.0)


@pytest.mark.asyncio
async def test_backoff_wait_is_woken_by_a_direct_arrival_not_a_poll():
    '''A DIRECT item queued mid-backoff ends the wait at once, not on the next poll.'''
    w = _worker()
    w._startup_wait_until = w._now_seconds() + 100
    waiter = asyncio.create_task(w.backoff_wait(asyncio.Event()))
    await asyncio.sleep(0.05)
    assert not waiter.done()
    await w.submit(7, queue_request(guild_id=7, direct=True))
    with pytest.raises(DirectItemAvailableException):
        await asyncio.wait_for(waiter, 1.0)


@pytest.mark.asyncio
async def test_backoff_wait_is_not_woken_by_a_youtube_arrival():
    '''A YouTube item leaves the DIRECT wake list alone, so it cannot end a backoff early.'''
    w = _worker()
    w._startup_wait_until = w._now_seconds() + 100
    await w.submit(7, queue_request(guild_id=7))
    assert await w._manager.client.llen(WAKE_DIRECT_KEY) == 0
    assert await w._manager.client.llen(WAKE_KEY) == 1


# --------------------------------------------------------------------------- #
# backoff / failure state
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_effective_backoff_remaining_none_when_unset():
    w = _worker()
    assert await w._effective_backoff_remaining() == 0
    assert w.backoff_seconds_remaining is None


@pytest.mark.asyncio
async def test_effective_backoff_remaining_reads_redis():
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w._manager.client.set(w._youtube_wait_until_key, '1030.0')
    assert await w._effective_backoff_remaining() == 30


@pytest.mark.asyncio
async def test_effective_backoff_remaining_uses_startup_floor():
    w = _worker()
    w._now_seconds = lambda: 1000.0
    w._startup_wait_until = 1050.0
    await w._manager.client.set(w._youtube_wait_until_key, '1010.0')
    assert await w._effective_backoff_remaining() == 50


@pytest.mark.asyncio
async def test_extend_wait_until_sets_window():
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w._extend_wait_until()
    stamp = float(await w._manager.client.get(w._youtube_wait_until_key))
    assert 1010.0 <= stamp <= 1015.0


@pytest.mark.asyncio
async def test_extend_wait_until_multiplier():
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w._extend_wait_until(multiplier=4)
    stamp = float(await w._manager.client.get(w._youtube_wait_until_key))
    assert stamp >= 1040.0


@pytest.mark.asyncio
async def test_extend_wait_until_max_extends_only():
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w._manager.client.set(w._youtube_wait_until_key, '5000.0')
    await w._extend_wait_until()
    assert float(await w._manager.client.get(w._youtube_wait_until_key)) == 5000.0


# --------------------------------------------------------------------------- #
# Per-exit YouTube window (pool mode)
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_reserve_youtube_exit_claims_free_window():
    '''Reserving a free exit SET-NX-seeds its per-exit window and returns True.'''
    w = _worker()
    w._now_seconds = lambda: 1000.0
    assert await w._reserve_youtube_exit('us-lax-wg-001') is True
    stamp = float(await w._manager.client.get(youtube_wait_until_key('us-lax-wg-001')))
    assert stamp >= 1000.0 + w._wait_period_minimum


@pytest.mark.asyncio
async def test_reserve_youtube_exit_fails_when_already_claimed():
    '''An exit whose window is already claimed can't be reserved; a sibling can —
    the claim is per-exit, not pod-wide.'''
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w._manager.client.set(youtube_wait_until_key('us-lax-wg-001'), '1030.0')
    assert await w._reserve_youtube_exit('us-lax-wg-001') is False
    assert await w._reserve_youtube_exit('us-nyc-wg-301') is True


@pytest.mark.asyncio
async def test_reserve_youtube_exit_sets_expiring_ttl():
    '''The reserved window carries a TTL so the exit frees when spacing elapses —
    key-existence, not a value read, is the SET NX gate.'''
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w._reserve_youtube_exit('us-lax-wg-001')
    ttl = await w._manager.client.ttl(youtube_wait_until_key('us-lax-wg-001'))
    assert 0 < ttl <= w._wait_period_minimum + 1


@pytest.mark.asyncio
async def test_pool_mode_pop_does_not_claim_global_window():
    '''Pool mode pops a YouTube item without touching the pod-global :default window
    — that's what lets concurrent drivers pop in parallel instead of serialising.'''
    w = _pool_worker(exits=('us-lax-wg-001', 'us-lax-wg-002'))
    w._now_seconds = lambda: 1000.0
    await w._enqueue_request(7, queue_request())
    popped = await w._atomic_pop_youtube()
    assert popped is not None and popped[0] != 'wait' and len(popped) == 3
    assert await w._manager.client.get(w._youtube_wait_until_key) is None


@pytest.mark.asyncio
async def test_soonest_exit_free_zero_when_any_exit_free():
    '''With any exit free the pod can pop now, so the backoff gate is 0.'''
    w = _pool_worker(exits=('us-lax-wg-001', 'us-lax-wg-002'))
    w._now_seconds = lambda: 1000.0
    await w._manager.client.set(youtube_wait_until_key('us-lax-wg-001'), '1030.0')  # lax-001 busy, lax-002 free
    assert await w._soonest_exit_free_seconds() == 0
    assert await w._effective_backoff_remaining() == 0


@pytest.mark.asyncio
async def test_soonest_exit_free_is_min_when_all_busy():
    '''When every exit is busy, the gate is the soonest one to free.'''
    w = _pool_worker(exits=('us-lax-wg-001', 'us-lax-wg-002'))
    w._now_seconds = lambda: 1000.0
    await w._manager.client.set(youtube_wait_until_key('us-lax-wg-001'), '1050.0')
    await w._manager.client.set(youtube_wait_until_key('us-lax-wg-002'), '1020.0')
    assert await w._soonest_exit_free_seconds() == 20  # lax-002 frees first
    assert await w._effective_backoff_remaining() == 20


@pytest.mark.asyncio
async def test_update_youtube_tracking_failure_keys_by_exit():
    '''A failed pool download extends the leased exit's window + failure ZSET,
    leaving the default bucket and other exits untouched.'''
    w = _worker()
    w._now_seconds = lambda: 1000.0
    result = _result(queue_request(), success=False, error_type=DownloadErrorType.RETRYABLE)
    await w._update_youtube_tracking(result, 'us-lax-wg-001')
    client = w._manager.client
    assert float(await client.get(youtube_wait_until_key('us-lax-wg-001'))) > 1000.0
    assert await client.zcard(youtube_failures_key('us-lax-wg-001')) == 1
    # Default bucket + a sibling exit are untouched.
    assert await client.get(w._youtube_wait_until_key) is None
    assert await client.zcard(youtube_failures_key('us-nyc-wg-301')) == 0


@pytest.mark.asyncio
async def test_failed_exit_is_parked_for_the_floor_when_it_exceeds_the_backoff():
    """A failed download parks its exit for at least failure_park_seconds, not just 2**n windows."""
    w = _worker(park=1200)
    w._now_seconds = lambda: 1000.0
    result = _result(queue_request(), success=False, error_type=DownloadErrorType.BOT_FLAGGED)
    await w._update_youtube_tracking(result, 'us-lax-wg-001')
    stamp = float(await w._manager.client.get(youtube_wait_until_key('us-lax-wg-001')))
    assert stamp >= 1000.0 + 1200


@pytest.mark.asyncio
async def test_failed_exit_keeps_the_longer_exponential_backoff_over_a_short_floor():
    """The floor never shortens the exponential backoff: 2**n windows still wins when it is longer."""
    w = _worker(park=5)
    w._now_seconds = lambda: 1000.0
    result = _result(queue_request(), success=False, error_type=DownloadErrorType.RETRYABLE)
    await w._update_youtube_tracking(result, 'us-lax-wg-001')
    stamp = float(await w._manager.client.get(youtube_wait_until_key('us-lax-wg-001')))
    assert stamp >= 1000.0 + 20  # 2 windows of 10s
    assert stamp < 1000.0 + 30


@pytest.mark.asyncio
async def test_success_is_not_parked():
    """A success only spaces the exit by one window; the floor applies to failures."""
    w = _worker(park=1200)
    w._now_seconds = lambda: 1000.0
    await w._update_youtube_tracking(_result(queue_request(), success=True, extractor='youtube'),
                                     'us-sea-wg-001')
    stamp = float(await w._manager.client.get(youtube_wait_until_key('us-sea-wg-001')))
    assert stamp < 1000.0 + 30


@pytest.mark.asyncio
async def test_update_youtube_tracking_success_spaces_leased_exit():
    '''A successful pool download spaces its exit by seeding that exit's window, so
    the exit can't immediately be reserved again.'''
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w._update_youtube_tracking(_result(queue_request(), success=True, extractor='youtube'),
                                     'us-sea-wg-001')
    assert await w._reserve_youtube_exit('us-sea-wg-001') is False


@pytest.mark.asyncio
async def test_update_youtube_tracking_exitless_uses_default_bucket():
    '''Fixed http-proxy mode (exit_name=None) keeps the legacy default bucket.'''
    w = _worker()
    w._now_seconds = lambda: 1000.0
    result = _result(queue_request(), success=False, error_type=DownloadErrorType.RETRYABLE)
    await w._update_youtube_tracking(result, None)
    assert float(await w._manager.client.get(w._youtube_wait_until_key)) > 1000.0


@pytest.mark.asyncio
async def test_failures_key_selects_per_exit_bucket():
    '''_failures_key routes YouTube to the per-exit bucket when given an exit.'''
    w = _worker()
    assert w._failures_key(direct=False, exit_name='us-lax-wg-001') == \
        youtube_failures_key('us-lax-wg-001')
    assert w._failures_key(direct=False) == w._youtube_failures_key
    assert w._failures_key(direct=True, exit_name='us-lax-wg-001') == FAILURES_DIRECT_KEY


@pytest.mark.asyncio
async def test_record_failure_and_success_counts():
    w = _worker()
    assert await w._record_failure(direct=False) == 1
    assert await w._record_failure(direct=False) == 2
    assert await w._manager.client.zcard(w._youtube_failures_key) == 2
    await w._record_success(direct=False)
    assert await w._manager.client.zcard(w._youtube_failures_key) == 1


@pytest.mark.asyncio
async def test_record_failure_trims_expired():
    w = _worker()
    w._now_seconds = lambda: 10_000.0
    # Seed an ancient failure below the cutoff (now - 600).
    await w._manager.client.zadd(w._youtube_failures_key, {'old': 1.0})
    assert await w._record_failure(direct=False) == 1  # old trimmed, new added


@pytest.mark.asyncio
async def test_failure_summary_default_and_refresh():
    w = _worker()
    assert w.failure_summary == '0 failures in queue'
    await w._record_failure(direct=False)
    await w._refresh_failure_summary()
    assert w.failure_summary == '1 failures in queue'


@pytest.mark.asyncio
async def test_direct_failures_independent_of_youtube():
    w = _worker()
    await w._record_failure(direct=True)
    await w._refresh_failure_summary()
    assert w.failure_summary == '0 failures in queue'  # youtube pool empty
    assert await w._manager.client.zcard(FAILURES_DIRECT_KEY) == 1


# --------------------------------------------------------------------------- #
# update_tracking dispatch
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_update_tracking_youtube_success_extends_and_pops_failure():
    w = _worker()
    await w._record_failure(direct=False)
    await w.update_tracking(_result(queue_request(direct=False), success=True, extractor='youtube'))
    assert await w._manager.client.zcard(w._youtube_failures_key) == 0
    assert await w._manager.client.get(w._youtube_wait_until_key) is not None


@pytest.mark.asyncio
async def test_update_tracking_non_youtube_success_no_backoff():
    w = _worker()
    await w.update_tracking(_result(queue_request(direct=False), success=True, extractor='soundcloud'))
    assert await w._manager.client.get(w._youtube_wait_until_key) is None


@pytest.mark.asyncio
async def test_update_tracking_retryable_failure_extends_by_exponent():
    w = _worker()
    w._now_seconds = lambda: 1000.0
    await w.update_tracking(_result(queue_request(direct=False), success=False,
                                    error_type=DownloadErrorType.RETRYABLE))
    # count==1 -> multiplier 2**1 -> >= now + wait_min*2
    assert float(await w._manager.client.get(w._youtube_wait_until_key)) >= 1020.0


@pytest.mark.asyncio
async def test_update_tracking_terminal_failure_no_failure_recorded():
    w = _worker()
    await w.update_tracking(_result(queue_request(direct=False), success=False,
                                    error_type=DownloadErrorType.PRIVATE_VIDEO))
    assert await w._manager.client.zcard(w._youtube_failures_key) == 0
    assert await w._manager.client.get(w._youtube_wait_until_key) is not None


@pytest.mark.asyncio
async def test_update_tracking_direct_uses_direct_pool():
    w = _worker()
    await w.update_tracking(_result(queue_request(direct=True), success=False,
                                    error_type=DownloadErrorType.RETRYABLE))
    assert await w._manager.client.zcard(FAILURES_DIRECT_KEY) == 1
    # DIRECT never touches the youtube backoff window.
    assert await w._manager.client.get(w._youtube_wait_until_key) is None


@pytest.mark.asyncio
async def test_update_tracking_direct_success_pops_direct_failure():
    w = _worker()
    await w._record_failure(direct=True)
    await w.update_tracking(_result(queue_request(direct=True), success=True))
    assert await w._manager.client.zcard(FAILURES_DIRECT_KEY) == 0


# --------------------------------------------------------------------------- #
# _parse_raw / lock edges
# --------------------------------------------------------------------------- #

def test_parse_raw_missing_raises():
    with pytest.raises(asyncio.QueueEmpty):
        RedisDownloadWorker._parse_raw(None)


@pytest.mark.asyncio
async def test_pop_lock_falls_through_on_contention(monkeypatch):
    w = _worker()
    # Lock always contested -> the acquire loop should time out and fall through
    # (token=None) rather than deadlock, and skip the release.
    monkeypatch.setattr(
        'discord_core.workers.redis_guild_queue.POP_LOCK_WAIT_SECONDS', 0.0)
    w._manager.client.set = AsyncMock(return_value=None)
    async with w._pop_lock(direct=True):
        pass  # no exception == fell through cleanly


# --------------------------------------------------------------------------- #
# status_snapshot (download HTTP server's /downloads/status source)
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_status_snapshot_reports_per_guild_sizes_and_defaults():
    w = _worker()
    await w.submit(7, queue_request(guild_id=7, direct=False))
    await w.submit(7, queue_request(guild_id=7, direct=True))
    await w.submit(8, queue_request(guild_id=8, direct=False))
    snapshot = await w.status_snapshot()
    # Guild 7 has one youtube + one direct item; guild 8 has one youtube item.
    assert snapshot['queue_sizes'] == {'7': 2, '8': 1}
    assert snapshot['failure_summary'] == '0 failures in queue'
    assert snapshot['failure_count'] == 0
    # Startup floor disabled in _worker() and no backoff claimed -> None.
    assert snapshot['backoff_seconds_remaining'] is None


@pytest.mark.asyncio
async def test_the_oldest_waiting_age_spans_both_pools_and_every_priority():
    '''The queue time is under each score's priority, so a low-priority request is aged from when it was queued.'''
    w = _worker()
    assert await w.oldest_waiting_age() == 0.0
    w._now_seconds = lambda: 1000.0  # pylint: disable=protected-access
    await w.submit(7, queue_request(guild_id=7, direct=False), priority=5)
    w._now_seconds = lambda: 1060.0  # pylint: disable=protected-access
    await w.submit(8, queue_request(guild_id=8, direct=True))
    w._now_seconds = lambda: 1100.0  # pylint: disable=protected-access
    assert await w.oldest_waiting_age() == pytest.approx(100.0)


@pytest.mark.asyncio
async def test_status_snapshot_reports_backoff_and_failures():
    w = _worker()
    # A YouTube failure extends the shared wait window and grows the failure ZSET.
    await w.update_tracking(_result(queue_request(direct=False), success=False,
                                    error_type=DownloadErrorType.RETRYABLE))
    snapshot = await w.status_snapshot()
    assert snapshot['backoff_seconds_remaining'] is not None
    assert snapshot['backoff_seconds_remaining'] > 0
    assert snapshot['failure_summary'] == '1 failures in queue'
    assert snapshot['failure_count'] == 1


# --------------------------------------------------------------------------- #
# egress-exit failure log (prod YouTube-failure path)
# --------------------------------------------------------------------------- #

class _FakeExitProbe:
    '''Minimal ExitProbe stand-in exposing cached exit accessors.'''
    def __init__(self, hostname='us-lax-wg-101', ip='1.2.3.4'):
        self.exit_hostname = hostname
        self.exit_ip = ip


@pytest.mark.asyncio
async def test_youtube_failure_logs_egress_exit(mocker):
    '''Prod path: a YouTube failure logs the cached egress exit hostname.'''
    w = _worker()
    w.set_exit_probe(_FakeExitProbe())
    logger = mocker.patch.object(w, 'logger')
    result = _result(queue_request(direct=False), success=False, error_type=DownloadErrorType.RETRYABLE)
    await w.update_tracking(result)
    logger.warning.assert_called_once()
    assert 'us-lax-wg-101' in logger.warning.call_args.args


@pytest.mark.asyncio
async def test_direct_failure_does_not_log_egress(mocker):
    '''DIRECT failures don't go through the YouTube path, so nothing is logged there.'''
    w = _worker()
    w.set_exit_probe(_FakeExitProbe())
    log_exit = mocker.patch.object(w, '_log_exit_failure')
    result = _result(queue_request(direct=True), success=False, error_type=DownloadErrorType.RETRYABLE)
    await w.update_tracking(result)
    log_exit.assert_not_called()


@pytest.mark.asyncio
async def test_youtube_success_does_not_log_egress(mocker):
    '''A successful YouTube result never emits the by-exit failure log.'''
    w = _worker()
    w.set_exit_probe(_FakeExitProbe())
    log_exit = mocker.patch.object(w, '_log_exit_failure')
    result = _result(queue_request(direct=False), success=True, extractor='youtube')
    await w.update_tracking(result)
    log_exit.assert_not_called()


# --------------------------------------------------------------------------- #
# Idle-poll cost
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_pool_is_empty_tracks_the_round_robin_zset():
    '''_pool_is_empty reads the same per-pool ZSET _round_robin_pop pops from, so an
    "empty" answer means the pop would have found nothing anyway.'''
    w = _worker()
    assert await w._pool_is_empty(direct=True) is True
    assert await w._pool_is_empty(direct=False) is True
    await w._enqueue_request(7, queue_request(direct=True))
    assert await w._pool_is_empty(direct=True) is False
    # The pools are independent — a DIRECT item leaves the YouTube pool empty.
    assert await w._pool_is_empty(direct=False) is True


@pytest.mark.asyncio
async def test_idle_pop_takes_no_lock():
    '''An idle poll must not burn a SET NX + GET + DEL lock cycle per pool just to
    discover an empty queue. Pool mode runs a driver per egress exit and every driver
    polls on the idle interval, so that cycle was the pod's dominant redis traffic.'''
    w = _worker()
    writes = spy_redis_writes(w)

    assert await w._atomic_pop_direct() is None
    assert await w._atomic_pop_youtube() is None
    assert not writes


@pytest.mark.asyncio
async def test_idle_peek_emits_no_spans():
    '''The idle peek suppresses client instrumentation end to end: polling an empty
    queue emits no redis spans, while the same read outside the peek still does.
    Those idle spans were ~98% of the downloader's span volume in pool mode, at a
    rate set by the poll interval rather than by anything actually happening.'''
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    instrumentor = RedisInstrumentor()
    instrumentor.instrument(tracer_provider=provider)
    try:
        w = _worker()
        # Baseline: the same queue read is traced when it isn't the idle peek.
        with pytest.raises(asyncio.QueueEmpty):
            await w._merged_get_nowait()
        assert [s.name for s in exporter.get_finished_spans()]
        exporter.clear()

        with pytest.raises(asyncio.QueueEmpty):
            await w._peek_next_request()
        assert not exporter.get_finished_spans()
    finally:
        instrumentor.uninstrument()


@pytest.mark.asyncio
async def test_idle_peek_emits_spans_when_suppression_is_turned_off():
    '''The mirror of the test above: the peek is traced again when configured to be.

    This is the assertion that makes
    monitoring.tracing.suppress_download_readiness_auto_instrumentation a real
    control rather than an accepted-and-ignored key. The suppressed case alone
    would pass identically if the flag were never consulted, since suppression is
    the default.

    Same instrument as the test above -- a real RedisInstrumentor against an
    in-memory exporter -- because the claim is about spans reaching an exporter,
    not about the value of a flag.
    '''
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    instrumentor = RedisInstrumentor()
    instrumentor.instrument(tracer_provider=provider)
    try:
        w = _worker(suppress_download_readiness_auto_instrumentation=False)

        with pytest.raises(asyncio.QueueEmpty):
            await w._peek_next_request()
        assert [s.name for s in exporter.get_finished_spans()], \
            'the peek should be traced once suppression is off'
    finally:
        instrumentor.uninstrument()


# --------------------------------------------------------------------------- #
# Deferred retries
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_deferred_retry_is_withheld_until_ready():
    '''A deferred retry is not poppable, then is once its hold-off has passed.

    This is the pacing the pool migration lost: per-exit backoff rotates exits
    but does not hold a single request back at all, so a retry re-queued
    instantly just leases the next free exit and burns it.
    '''
    w = _worker()
    request = queue_request()
    await w._enqueue_deferred_request(request.guild_id, request,
                                      w._now_seconds() + 3600)
    # Parked: nothing on the guild queue, so the consumer loop sees an empty pool.
    await w._promote_ready_retries()
    with pytest.raises(asyncio.QueueEmpty):
        await w._merged_get_nowait()

    # Same request, now due.
    await w._manager.client.zadd(
        DEFERRED_RETRIES_KEY,
        {w._deferred_member(request.guild_id, str(request.uuid)): w._now_seconds() - 1})
    await w._promote_ready_retries()
    popped = await w._merged_get_nowait()
    assert str(popped.uuid) == str(request.uuid)
    # The claim is consumed — a second sweep must not re-queue it.
    await w._promote_ready_retries()
    with pytest.raises(asyncio.QueueEmpty):
        await w._merged_get_nowait()


@pytest.mark.asyncio
async def test_promote_ready_retries_drops_expired_payload():
    '''A deferred entry whose request payload TTL'd away is discarded, not raised.'''
    w = _worker()
    request = queue_request()
    await w._enqueue_deferred_request(request.guild_id, request, w._now_seconds() - 1)
    await w._manager.client.delete(w._request_key(str(request.uuid)))

    await w._promote_ready_retries()

    assert await w._manager.client.zcard(DEFERRED_RETRIES_KEY) == 0
    with pytest.raises(asyncio.QueueEmpty):
        await w._merged_get_nowait()


@pytest.mark.asyncio
async def test_deferred_retry_claimed_once_across_pods():
    '''Two pods sharing the ZSET promote a due retry exactly once.

    Both sweep the same second; the ZREM decides. Without it each would enqueue
    the request and the video would download twice.
    '''
    manager = _manager()
    pod_a, pod_b = _worker(manager), _worker(manager)
    request = queue_request()
    await pod_a._enqueue_deferred_request(request.guild_id, request,
                                          pod_a._now_seconds() - 1)

    await pod_a._promote_ready_retries()
    await pod_b._promote_ready_retries()

    assert await pod_a.queue_size(request.guild_id) == 1


@pytest.mark.asyncio
async def test_deferred_retry_counts_toward_queue_size():
    '''A guild waiting only on a deferred retry does not report an empty queue —
    a caller reading 0 concludes the guild has drained.'''
    w = _worker()
    request = queue_request(guild_id=11)
    await w._enqueue_deferred_request(11, request, w._now_seconds() + 3600)
    assert await w.queue_size(11) == 1
    # Scoped to the guild that owns it.
    assert await w.queue_size(12) == 0


@pytest.mark.asyncio
async def test_clear_guild_queue_drops_deferred_retries():
    '''Clearing a guild takes its parked retries with it — otherwise a cleared
    request reappears minutes later when its hold-off elapses.'''
    w = _worker()
    mine, theirs = queue_request(guild_id=11), queue_request(guild_id=12)
    await w._enqueue_deferred_request(11, mine, w._now_seconds() + 3600)
    await w._enqueue_deferred_request(12, theirs, w._now_seconds() + 3600)

    dropped = await w.clear_guild_queue(11)

    assert [str(r.uuid) for r in dropped] == [str(mine.uuid)]
    assert await w.queue_size(11) == 0
    assert await w.queue_size(12) == 1
    # The payload is gone too, not just the ZSET entry.
    assert await w._manager.client.get(w._request_key(str(mine.uuid))) is None


@pytest.mark.asyncio
async def test_clear_guild_queue_honours_preserve_predicate_for_deferred():
    '''A preserved deferred retry survives the clear and stays parked.'''
    w = _worker()
    request = queue_request(guild_id=11)
    await w._enqueue_deferred_request(11, request, w._now_seconds() + 3600)

    dropped = await w.clear_guild_queue(11, preserve_predicate=lambda _r: True)

    assert not dropped
    assert await w.queue_size(11) == 1


@pytest.mark.asyncio
async def test_promote_ready_retries_skips_member_another_pod_claimed(mocker):
    '''Losing the ZREM race means another pod owns the promotion — skip it.

    The window is between this pod's ZRANGEBYSCORE and its ZREM; enqueueing
    anyway would download the same request on two pods.
    '''
    w = _worker()
    request = queue_request()
    await w._enqueue_deferred_request(request.guild_id, request, w._now_seconds() - 1)
    mocker.patch.object(w._manager.client, 'zrem', AsyncMock(return_value=0))

    await w._promote_ready_retries()

    with pytest.raises(asyncio.QueueEmpty):
        await w._merged_get_nowait()


@pytest.mark.asyncio
async def test_clear_guild_queue_prunes_deferred_with_expired_payload():
    '''A deferred entry whose payload TTL'd away is pruned by a clear, not returned.'''
    w = _worker()
    request = queue_request(guild_id=11)
    await w._enqueue_deferred_request(11, request, w._now_seconds() + 3600)
    await w._manager.client.delete(w._request_key(str(request.uuid)))

    dropped = await w.clear_guild_queue(11)

    assert not dropped
    assert await w.queue_size(11) == 0


# ---------------------------------------------------------------------------
# Guild block enforcement
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_clear_stale_guild_blocks_drops_legacy_download_blocks():
    '''
    The download tier carries the same pre-TTL leftovers as the search tier.

    Search fails first in the play path, so fixing only that side would just move
    the wedge one hop downstream to the downloader.
    '''
    w = _worker()
    await w._manager.client.set(w._guild_blocked_key(7), '1')  # legacy: no ex=
    with pytest.raises(PutsBlocked):
        await w.submit(7, queue_request(guild_id=7))

    assert await w.clear_stale_guild_blocks() == 1

    await w.submit(7, queue_request(guild_id=7))
    assert await w.queue_size(7) == 1


@pytest.mark.asyncio
async def test_clear_stale_guild_blocks_spares_the_queue_keys():
    '''
    The download prefix also carries :youtube and :direct queue keys.

    Those have no expiry either, so a sweep matching on the prefix alone rather
    than the :blocked suffix would delete a guild's queued work.
    '''
    w = _worker()
    await w.submit(7, queue_request(guild_id=7))
    await w.submit(7, queue_request(guild_id=7, direct=True))

    assert await w.clear_stale_guild_blocks() == 0
    assert await w.queue_size(7) == 2


@pytest.mark.asyncio
async def test_internal_requeue_is_not_blocked():
    '''Only new submissions are blocked.  The worker's own retry /
    no-exit-available / deferred-promotion re-queues are work already accepted;
    they run on the consumer loop with no PutsBlocked handler above them, so
    raising there would take the loop down rather than shed one request.'''
    w = _worker()
    await w.block_guild(7)
    await w._enqueue_request(7, queue_request(guild_id=7))
    assert await w.queue_size(7) == 1


async def _cancel_a_hanging_download(w, mocker, *, block_guild):
    started = asyncio.Event()

    async def hang(*_args, **_kwargs):
        started.set()
        await asyncio.Event().wait()
    mocker.patch.object(w, 'create_source', hang)
    await w.submit(7, queue_request(guild_id=7))
    task = asyncio.create_task(w.run(asyncio.Event()))
    await started.wait()
    if block_guild:
        await w.block_guild(7)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_a_download_cancelled_at_shutdown_goes_back_into_redis(mocker):
    '''The pop GET+DELs the payload, so without the re-enqueue the request would be in no key.'''
    w = _worker()
    await _cancel_a_hanging_download(w, mocker, block_guild=False)
    assert await w.queue_size(7) == 1


@pytest.mark.asyncio
async def test_a_cancelled_download_is_dropped_when_its_guild_was_torn_down(mocker):
    '''The cancel path resubmits through submit(), so a teardown that ran meanwhile stays in force.'''
    w = _worker()
    await _cancel_a_hanging_download(w, mocker, block_guild=True)
    assert await w.queue_size(7) == 0


# --------------------------------------------------------------------------- #
# wake signal (#1355)
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_enqueue_leaves_a_wake_token_and_direct_leaves_both():
    '''Every queued request wakes an idle driver; a DIRECT one also wakes a backoff_wait.'''
    w = _worker()
    client = w._manager.client
    await w.submit(7, queue_request(guild_id=7))
    assert (await client.llen(WAKE_KEY), await client.llen(WAKE_DIRECT_KEY)) == (1, 0)
    await w.submit(7, queue_request(guild_id=7, direct=True))
    assert (await client.llen(WAKE_KEY), await client.llen(WAKE_DIRECT_KEY)) == (2, 1)


@pytest.mark.asyncio
async def test_a_retry_put_back_on_the_queue_wakes_a_driver():
    '''A request re-queued without a free exit, a promoted retry or a cancelled one all go through
    _enqueue_request, so each hands the item to another idle driver.'''
    w = _worker()
    request = queue_request(guild_id=7)
    await w._enqueue_request(7, request)
    await w._manager.client.delete(WAKE_KEY)
    await w._enqueue_deferred_request(7, request, w._now_seconds() - 1)
    assert await w._manager.client.llen(WAKE_KEY) == 0  # parking it is not ready work
    await w._promote_ready_retries()
    assert await w._manager.client.llen(WAKE_KEY) == 1


@pytest.mark.asyncio
async def test_enqueue_still_queues_when_the_wake_token_cannot_be_left(mocker):
    '''The token is a hint: a Redis error leaving it must not fail the enqueue.'''
    w = _worker()
    mocker.patch.object(w._wake, 'notify', side_effect=RedisError('connection lost'))
    await w.submit(7, queue_request(guild_id=7))
    assert await w.queue_size(7) == 1


@pytest.mark.asyncio
async def test_wait_for_work_returns_at_once_for_a_waiting_token():
    w = _worker()
    await w.submit(7, queue_request(guild_id=7))
    await asyncio.wait_for(w._wait_for_work(asyncio.Event()), 1.0)
    assert await w._manager.client.llen(WAKE_KEY) == 0


@pytest.mark.asyncio
async def test_wait_for_work_is_woken_by_a_submit_and_by_shutdown():
    w = _worker()
    waiter = asyncio.create_task(w._wait_for_work(asyncio.Event()))
    await asyncio.sleep(0.05)
    assert not waiter.done()
    await w.submit(7, queue_request(guild_id=7))
    await asyncio.wait_for(waiter, 1.0)
    stop = asyncio.Event()
    waiter = asyncio.create_task(w._wait_for_work(stop))
    await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(waiter, 1.0)


@pytest.mark.asyncio
async def test_idle_wait_is_capped_and_cut_to_the_next_thing_due_by_time():
    '''Nothing pending waits IDLE_WAIT_SECONDS; a retry coming due or a backoff window ending shortens it,
    and nothing already due makes it shorter than the minimum.'''
    w = _worker()
    w._now_seconds = lambda: 1000.0
    assert await w._idle_wait_seconds() == IDLE_WAIT_SECONDS
    await w._manager.client.zadd(DEFERRED_RETRIES_KEY, {'7:late': 1003.0})
    assert await w._idle_wait_seconds() == 3.0
    await w._manager.client.zadd(DEFERRED_RETRIES_KEY, {'7:soon': 1001.5})
    assert await w._idle_wait_seconds() == 1.5
    await w._manager.client.zadd(DEFERRED_RETRIES_KEY, {'7:due': 990.0})
    assert await w._idle_wait_seconds() == IDLE_WAIT_MINIMUM_SECONDS
    await w._manager.client.delete(DEFERRED_RETRIES_KEY)
    w._wait_timestamp = 1002.0
    assert await w._idle_wait_seconds() == 2.0
    w._wait_timestamp = 900.0  # a window that already ended is not a reason to wake
    assert await w._idle_wait_seconds() == IDLE_WAIT_SECONDS


@pytest.mark.asyncio
async def test_run_on_an_empty_queue_blocks_until_a_submit_wakes_it():
    '''The consumer loop no longer sleeps a second and looks again: it returns as soon as work is queued.'''
    w = _worker()
    idle = asyncio.create_task(w.run(asyncio.Event()))
    await asyncio.sleep(0.05)
    assert not idle.done()
    await w.submit(7, queue_request(guild_id=7))
    await asyncio.wait_for(idle, 1.0)
    assert await w.queue_size(7) == 1


# --------------------------------------------------------------------------- #
# Exits whose probes keep failing
# --------------------------------------------------------------------------- #

async def _hold_remaining(worker, exit_name):
    raw = await worker._manager.client.get(youtube_wait_until_key(exit_name))
    return None if raw is None else float(raw) - worker._now_seconds()


@pytest.mark.asyncio
async def test_failed_probes_below_the_limit_leave_the_exit_in_rotation():
    """Two failed probes in a row are a blip: the exit is still leasable."""
    w = _worker(probe_limit=3)
    for _ in range(2):
        await w._on_probe_result('us-lax-wg-001', False)
    assert await _hold_remaining(w, 'us-lax-wg-001') is None
    assert await w._manager.client.get(probe_failures_key('us-lax-wg-001')) == '2'


@pytest.mark.asyncio
async def test_an_exit_whose_probes_keep_failing_is_held_out():
    """The limit-th failed probe in a row writes the exit's wait key, which leasing already honours."""
    w = _worker(probe_limit=3)
    for _ in range(3):
        await w._on_probe_result('us-lax-wg-001', False)
    assert await _hold_remaining(w, 'us-lax-wg-001') >= PROBE_DOWN_HOLD_SECONDS - 1
    assert await w._reserve_youtube_exit('us-lax-wg-001') is False
    assert await w._reserve_youtube_exit('us-nyc-wg-301') is True


@pytest.mark.asyncio
async def test_a_passing_probe_resets_the_count():
    """Failures have to be consecutive: a pass in between starts the count again."""
    w = _worker(probe_limit=3)
    await w._on_probe_result('us-lax-wg-001', False)
    await w._on_probe_result('us-lax-wg-001', False)
    await w._on_probe_result('us-lax-wg-001', True)
    await w._on_probe_result('us-lax-wg-001', False)
    assert await _hold_remaining(w, 'us-lax-wg-001') is None
    assert await w._manager.client.get(probe_failures_key('us-lax-wg-001')) == '1'


@pytest.mark.asyncio
async def test_each_further_failed_probe_renews_the_hold_and_a_pass_lets_it_lapse():
    """A failing exit stays held while it keeps failing; after a pass the hold just runs out."""
    w = _worker(probe_limit=2)
    w._now_seconds = lambda: 1000.0
    for _ in range(2):
        await w._on_probe_result('us-lax-wg-001', False)
    first = float(await w._manager.client.get(youtube_wait_until_key('us-lax-wg-001')))
    w._now_seconds = lambda: 1300.0
    await w._on_probe_result('us-lax-wg-001', False)
    assert float(await w._manager.client.get(youtube_wait_until_key('us-lax-wg-001'))) > first
    await w._on_probe_result('us-lax-wg-001', True)
    assert await w._manager.client.get(probe_failures_key('us-lax-wg-001')) is None
    assert await _hold_remaining(w, 'us-lax-wg-001') > 0


@pytest.mark.asyncio
async def test_probe_failures_are_shared_between_pods():
    """The count lives in Redis, so a second pod's failed probe adds to the first one's."""
    manager = _manager()
    first, second = _worker(manager, probe_limit=2), _worker(manager, probe_limit=2)
    await first._on_probe_result('us-lax-wg-001', False)
    await second._on_probe_result('us-lax-wg-001', False)
    assert await _hold_remaining(second, 'us-lax-wg-001') > 0


@pytest.mark.asyncio
async def test_a_probe_limit_of_zero_never_holds_an_exit_out():
    """0 turns the feature off: nothing is counted and nothing is held."""
    w = _worker(probe_limit=0)
    for _ in range(5):
        await w._on_probe_result('us-lax-wg-001', False)
    assert await _hold_remaining(w, 'us-lax-wg-001') is None
    assert await w._manager.client.get(probe_failures_key('us-lax-wg-001')) is None
