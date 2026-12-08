'''Tests for enforcing an ejection: the Redis keys the downloaders already honour, and the cooldowns.'''
import json

import fakeredis.aioredis
import pytest

from discord_downloader.utils.egress_ejection import (
    COOLDOWNS_SECONDS, EJECTED_KEY, STRIKE_DECAY_SECONDS, currently_ejected, eject, enforce,
)
from discord_downloader.workers.redis_download_worker import youtube_wait_until_key

NOW = 1_000_000.0


@pytest.fixture(name='client')
def fixture_client():
    '''A fake Redis with decoded responses, as the downloader's RedisManager has.'''
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


@pytest.mark.asyncio
async def test_eject_writes_the_window_the_downloaders_honour(client):
    '''The exit's wait-until key is what reserve() trips over, so ejecting needs no downloader change.'''
    record = await eject(client, 'us-atl-wg-001', 'dead', NOW)
    assert record['strikes'] == 1 and record['cooldown_seconds'] == COOLDOWNS_SECONDS[0]
    key = youtube_wait_until_key('us-atl-wg-001')
    assert float(await client.get(key)) == NOW + COOLDOWNS_SECONDS[0]
    assert 0 < await client.ttl(key) <= COOLDOWNS_SECONDS[0] + 1
    assert json.loads(await client.hget(EJECTED_KEY, 'us-atl-wg-001'))['reason'] == 'dead'


@pytest.mark.asyncio
async def test_a_repeat_ejection_escalates_then_stops_at_the_last_cooldown(client):
    '''1h, 6h, 24h, and 24h from then on.'''
    cooldowns = []
    for strike in range(5):
        record = await eject(client, 'x', 'dead', NOW + strike * 1000)
        cooldowns.append(record['cooldown_seconds'])
    assert cooldowns == [3600, 21600, 86400, 86400, 86400]


@pytest.mark.asyncio
async def test_strikes_are_forgotten_after_the_decay_period(client):
    '''An exit that has been fine for a week starts over at the first cooldown.'''
    first = await eject(client, 'x', 'dead', NOW)
    later = await eject(client, 'x', 'dead', first['until'] + STRIKE_DECAY_SECONDS + 1)
    assert later['strikes'] == 1


@pytest.mark.asyncio
async def test_a_longer_existing_window_is_not_shortened(client):
    '''An exit already backed off for longer than the cooldown keeps its window.'''
    key = youtube_wait_until_key('x')
    await client.set(key, str(NOW + 999_999))
    await eject(client, 'x', 'dead', NOW)
    assert float(await client.get(key)) == NOW + 999_999


@pytest.mark.asyncio
async def test_currently_ejected_drops_exits_that_have_come_back(client):
    '''Only ejections still running count.'''
    await eject(client, 'out', 'dead', NOW)
    await eject(client, 'back', 'dead', NOW - 2 * COOLDOWNS_SECONDS[0])
    assert set(await currently_ejected(client, NOW)) == {'out'}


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
