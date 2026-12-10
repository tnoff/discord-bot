'''Tests for enforcing an ejection: the Redis keys the downloaders already honour, and cooldowns counted in downloads.'''
import json

import fakeredis.aioredis
import pytest

from discord_downloader.utils.egress_ejection import (
    COOLDOWN_DOWNLOADS, EJECTED_KEY, LEGACY_STRIKE_DECAY_SECONDS, SAFETY_TTL_SECONDS, STRIKE_DECAY_ATTEMPTS,
    currently_ejected, eject, enforce, readmit,
)
from discord_downloader.utils.egress_recent import ATTEMPTS_KEY
from discord_downloader.workers.redis_download_worker import youtube_wait_until_key

NOW = 1_000_000.0


@pytest.fixture(name='client')
def fixture_client():
    '''A fake Redis with decoded responses, as the downloader's RedisManager has.'''
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


async def _downloads(client, count):
    '''Pretend ``count`` more downloads happened pool-wide.'''
    await client.incrby(ATTEMPTS_KEY, count)


@pytest.mark.asyncio
async def test_eject_writes_the_key_the_downloaders_honour(client):
    '''The exit's wait-until key is what reserve() trips over, so ejecting needs no downloader change.'''
    await _downloads(client, 40)
    record = await eject(client, 'us-atl-wg-001', 'dead', NOW)
    assert record['strikes'] == 1 and record['cooldown_downloads'] == COOLDOWN_DOWNLOADS[0]
    assert record['counted_from'] == 40 and record['until_count'] == 40 + COOLDOWN_DOWNLOADS[0]
    key = youtube_wait_until_key('us-atl-wg-001')
    assert float(await client.get(key)) == NOW + SAFETY_TTL_SECONDS
    assert 0 < await client.ttl(key) <= SAFETY_TTL_SECONDS + 1
    assert json.loads(await client.hget(EJECTED_KEY, 'us-atl-wg-001'))['reason'] == 'dead'


@pytest.mark.asyncio
async def test_a_repeat_ejection_escalates_then_stops_at_the_last_cooldown(client):
    '''100, 300, 1000 downloads, and 1000 from then on.'''
    cooldowns = []
    for _ in range(5):
        record = await eject(client, 'x', 'dead', NOW)
        cooldowns.append(record['cooldown_downloads'])
        await _downloads(client, record['cooldown_downloads'])
    assert cooldowns == [100, 300, 1000, 1000, 1000]


@pytest.mark.asyncio
async def test_strikes_are_forgotten_after_enough_downloads(client):
    '''An exit that has been fine for a couple of thousand downloads starts over at the first cooldown.'''
    first = await eject(client, 'x', 'dead', NOW)
    await _downloads(client, first['cooldown_downloads'] + STRIKE_DECAY_ATTEMPTS)
    assert (await eject(client, 'x', 'dead', NOW))['strikes'] == 1


@pytest.mark.asyncio
async def test_strikes_are_not_forgotten_by_idle_time(client):
    '''No downloads, no decay: a week of silence changes nothing.'''
    await eject(client, 'x', 'dead', NOW)
    assert (await eject(client, 'x', 'dead', NOW + 30 * 24 * 3600))['strikes'] == 2


@pytest.mark.asyncio
async def test_a_longer_existing_window_is_not_shortened(client):
    '''An exit already backed off for longer than the safety window keeps its window.'''
    key = youtube_wait_until_key('x')
    await client.set(key, str(NOW + 99_999_999))
    await eject(client, 'x', 'dead', NOW)
    assert float(await client.get(key)) == NOW + 99_999_999


@pytest.mark.asyncio
async def test_currently_ejected_follows_the_download_count(client):
    '''Out until its downloads are served, however much time passes.'''
    await eject(client, 'out', 'dead', NOW)
    assert set(await currently_ejected(client, NOW + 3600)) == {'out'}
    await _downloads(client, COOLDOWN_DOWNLOADS[0] - 1)
    assert set(await currently_ejected(client, NOW + 3600)) == {'out'}
    await _downloads(client, 1)
    assert await currently_ejected(client, NOW + 3600) == {}


@pytest.mark.asyncio
async def test_an_ejection_ends_when_the_safety_window_runs_out(client):
    '''A stalled count (or a dead sweep) cannot hold an exit forever.'''
    await eject(client, 'x', 'dead', NOW)
    assert await currently_ejected(client, NOW + SAFETY_TTL_SECONDS - 1)
    assert await currently_ejected(client, NOW + SAFETY_TTL_SECONDS) == {}


@pytest.mark.asyncio
async def test_a_counter_that_went_backwards_releases_the_exit(client):
    '''If Redis lost the counter, the due count is meaningless and the exit comes back.'''
    await _downloads(client, 500)
    await eject(client, 'x', 'dead', NOW)
    await client.delete(ATTEMPTS_KEY)
    assert await currently_ejected(client, NOW) == {}
    assert (await eject(client, 'x', 'dead', NOW))['strikes'] == 1


@pytest.mark.asyncio
async def test_readmit_deletes_the_key_once_the_downloads_are_served(client):
    '''The sweep's re-admission: wait key gone, strikes kept.'''
    await eject(client, 'x', 'dead', NOW)
    assert await readmit(client, NOW) == []
    assert await client.get(youtube_wait_until_key('x')) is not None
    await _downloads(client, COOLDOWN_DOWNLOADS[0])
    assert await readmit(client, NOW) == ['x']
    assert await client.get(youtube_wait_until_key('x')) is None
    assert await client.hexists(EJECTED_KEY, 'x')
    assert await readmit(client, NOW) == []


@pytest.mark.asyncio
async def test_readmit_leaves_a_longer_window_someone_else_set(client):
    '''A YouTube backoff pushed past ours is not ours to delete.'''
    await eject(client, 'x', 'dead', NOW)
    key = youtube_wait_until_key('x')
    await client.set(key, str(NOW + 99_999_999))
    await _downloads(client, COOLDOWN_DOWNLOADS[0])
    assert await readmit(client, NOW) == []
    assert await client.get(key) is not None


@pytest.mark.asyncio
async def test_readmit_skips_an_exit_whose_key_is_already_gone(client):
    '''A key that expired or was deleted by hand is not an error.'''
    await eject(client, 'x', 'dead', NOW)
    await client.delete(youtube_wait_until_key('x'))
    await _downloads(client, COOLDOWN_DOWNLOADS[0])
    assert await readmit(client, NOW) == []


@pytest.mark.asyncio
async def test_a_record_from_before_counted_ejections_still_works(client):
    '''The first ejections were timed: only ``until``.  They are honoured on that basis, not crashed on.'''
    old = {'reason': 'dead', 'strikes': 2, 'cooldown_seconds': 21600, 'until': NOW + 100}
    await client.hset(EJECTED_KEY, 'old', json.dumps(old))
    await client.set(youtube_wait_until_key('old'), str(NOW + 100))
    assert set(await currently_ejected(client, NOW)) == {'old'}
    assert await currently_ejected(client, NOW + 100) == {}
    assert await readmit(client, NOW + 100) == ['old']
    assert (await eject(client, 'old', 'dead', NOW + 100))['strikes'] == 3


@pytest.mark.asyncio
async def test_an_old_timed_strike_is_forgotten_after_its_week(client):
    '''Legacy strikes still decay, by time, since they have no count to go by.'''
    old = {'reason': 'dead', 'strikes': 2, 'cooldown_seconds': 21600, 'until': NOW}
    await client.hset(EJECTED_KEY, 'old', json.dumps(old))
    assert (await eject(client, 'old', 'dead', NOW + LEGACY_STRIKE_DECAY_SECONDS))['strikes'] == 1


@pytest.mark.asyncio
async def test_enforce_only_ejects_the_kinds_enabled(client):
    '''Dead exits, flagged exits and cities are switched on separately.'''
    verdict = {'would_eject': [{'exit': 'd', 'reason': 'dead'}, {'exit': 'f', 'reason': 'flagged'}],
               'would_eject_cities': [{'city': 'us-atl', 'exits': ['us-atl-wg-001', 'us-atl-wg-002']}]}
    assert [r['exit'] for r in await enforce(client, verdict, ('dead',), NOW)] == ['d']
    assert [r['exit'] for r in await enforce(client, verdict, ('flagged', 'cities'), NOW)] == [
        'f', 'us-atl-wg-001', 'us-atl-wg-002']
    assert json.loads(await client.hget(EJECTED_KEY, 'us-atl-wg-001'))['reason'] == 'city us-atl'
    assert await enforce(client, verdict, (), NOW) == []
