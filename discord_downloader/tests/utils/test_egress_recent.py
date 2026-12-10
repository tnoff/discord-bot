'''Tests for the capped per-exit, per-city and pool-wide recent-outcome lists.'''
import asyncio

import fakeredis.aioredis
import pytest

from discord_downloader.utils import egress_recent
from discord_downloader.utils.egress_recent import (
    ATTEMPTS_KEY, CITY_CAP, EXIT_CAP, POOL_CAP, POOL_KEY, PROBE_CAP, RECENT_TTL_SECONDS, RecentOutcomes, city_key,
    attempts_total, exit_key, parse_entry, probe_key, read_outcomes,
)


class _Manager:
    '''Like RedisManager: ``client`` raises until started.'''
    def __init__(self, client):
        self._client = client
        self.started = True

    @property
    def client(self):
        if not self.started:
            raise RuntimeError('RedisManager has not been started')
        return self._client


@pytest.fixture(name='client')
def fixture_client():
    '''A fake Redis with decoded responses, as the downloader's RedisManager has.'''
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


@pytest.fixture(name='recent')
def fixture_recent(client):
    '''A recorder on a manual clock, so entries have predictable stamps.'''
    clock = iter(range(1000, 100000))
    return RecentOutcomes(_Manager(client), clock=lambda: float(next(clock)))


def test_parse_entry():
    '''The stamp is a float and the outcome keeps any colon-free name intact.'''
    assert parse_entry('1796776873.5:bot_flagged') == (1796776873.5, 'bot_flagged')


@pytest.mark.asyncio
async def test_an_attempt_lands_on_the_exit_city_and_pool_lists_newest_first(client, recent):
    '''One outcome is written to all three lists, and the newest is at the front.'''
    recent.record('us-atl-wg-001', 'success')
    recent.record('us-atl-wg-002', 'bot_flagged')
    assert await recent.flush() is True
    assert await read_outcomes(client, exit_key('us-atl-wg-001')) == [(1000.0, 'success')]
    assert await read_outcomes(client, city_key('us-atl')) == [(1001.0, 'bot_flagged'), (1000.0, 'success')]
    assert [outcome for _, outcome in await read_outcomes(client, POOL_KEY)] == ['bot_flagged', 'success']
    assert 0 < await client.ttl(POOL_KEY) <= RECENT_TTL_SECONDS
    assert RECENT_TTL_SECONDS == 14 * 24 * 3600


@pytest.mark.asyncio
async def test_each_list_is_capped_at_its_own_size(client, recent):
    '''Only the last N attempts are kept: the point of judging by attempts, not time.'''
    for _ in range(POOL_CAP + 30):
        recent.record('us-atl-wg-001', 'success')
    await recent.flush()
    assert await client.llen(exit_key('us-atl-wg-001')) == EXIT_CAP
    assert await client.llen(city_key('us-atl')) == CITY_CAP
    assert await client.llen(POOL_KEY) == POOL_CAP


@pytest.mark.asyncio
async def test_probe_failures_are_kept_apart_from_attempts(client, recent):
    '''A probe failure is not an attempt: it never touches the exit, city or pool lists.'''
    for _ in range(PROBE_CAP + 3):
        recent.record('us-atl-wg-001', 'probe_failed')
    await recent.flush()
    assert await client.llen(probe_key('us-atl-wg-001')) == PROBE_CAP
    assert not await client.exists(exit_key('us-atl-wg-001'), city_key('us-atl'), POOL_KEY)


@pytest.mark.asyncio
async def test_nothing_is_written_without_an_exit_or_outcome(client, recent):
    '''The fixed proxy has no exit name, and an attempt that says nothing about the exit has no outcome.'''
    recent.record(None, 'success')
    recent.record('us-atl-wg-001', None)
    assert await recent.flush() is True
    assert not await client.keys('*')


@pytest.mark.asyncio
async def test_a_failed_write_keeps_the_outcomes_for_the_next_flush(client, recent):
    '''A Redis blip loses nothing, and the outcomes stay in order ahead of newer ones.'''
    recent.record('us-atl-wg-001', 'success')
    recent.record('us-atl-wg-001', 'bot_flagged')
    manager = recent._manager  # pylint: disable=protected-access
    manager.started = False
    assert await recent.flush() is False
    recent.record('us-atl-wg-001', 'timed_out')
    manager.started = True
    assert await recent.flush() is True
    assert [outcome for _, outcome in await read_outcomes(client, exit_key('us-atl-wg-001'))] == [
        'timed_out', 'bot_flagged', 'success']


@pytest.mark.asyncio
async def test_a_long_outage_drops_the_oldest_buffered_outcomes(client, monkeypatch):
    '''The buffer is bounded, so an outage cannot grow memory without limit.'''
    monkeypatch.setattr(egress_recent, 'MAX_BUFFERED', 3)
    bounded = RecentOutcomes(_Manager(client), clock=iter(range(10)).__next__)
    for _ in range(5):
        bounded.record('us-atl-wg-001', 'success')
    await bounded.flush()
    assert await client.llen(exit_key('us-atl-wg-001')) == 3


@pytest.mark.asyncio
async def test_run_flushes_on_the_interval_and_once_more_on_stop(client, recent):
    '''A shutdown still writes what was buffered, so a drained pod loses nothing.'''
    stop = asyncio.Event()
    task = asyncio.create_task(recent.run(stop, interval=0.01))
    recent.record('us-atl-wg-001', 'success')
    await asyncio.sleep(0.05)
    assert await client.llen(exit_key('us-atl-wg-001')) == 1
    recent.record('us-atl-wg-001', 'bot_flagged')
    stop.set()
    await asyncio.wait_for(task, timeout=2)
    assert await client.llen(exit_key('us-atl-wg-001')) == 2


@pytest.mark.asyncio
async def test_the_attempt_counter_counts_attempts_and_not_probes(client, recent):
    '''The clock ejections run on: every attempt moves it, a failed probe does not, and it has no TTL.'''
    assert await attempts_total(client) == 0
    recent.record('us-atl-wg-001', 'success')
    recent.record('us-atl-wg-002', 'bot_flagged')
    recent.record('us-atl-wg-002', 'probe_failed')
    await recent.flush()
    assert await attempts_total(client) == 2
    recent.record('us-atl-wg-001', 'probe_failed')
    await recent.flush()
    assert await attempts_total(client) == 2
    assert await client.ttl(ATTEMPTS_KEY) == -1
