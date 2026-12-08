'''Tests for the dry-run ejection sweep: the verdict, the window read, and the recorded result.'''
import json
from collections import Counter
from datetime import datetime, timezone

import fakeredis.aioredis
import pytest

from discord_core.exceptions import DiscordBotException
from testing.fake_stats_bucket import FakeStatsBucket

from discord_downloader.utils.egress_ejection import EJECTED_KEY
from discord_downloader.utils.egress_sweep import SweepConfig, decide, load_window, run_sweep

NOW = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)
BUCKET = 'stats'
CONFIG = SweepConfig()


def _counts(**per_exit):
    '''_counts(a={'success': 3, 'bot_flagged': 1}) -> {exit: Counter}; names use '_' for '-'.'''
    return {name.replace('_', '-'): Counter(outcomes) for name, outcomes in per_exit.items()}


def _pool(size, *named):
    '''A pool of ``size`` exits: the named ones plus padding in cities of their own.'''
    return [*named, *(f'pad-{i}-wg-001' for i in range(size - len(named)))]


def _ejected(verdict):
    return {item['exit']: item['reason'] for item in verdict['would_eject']}


def test_dead_exit_has_no_successes_and_enough_signals():
    '''Unreachable or probe-failing with nothing succeeding is dead; one success clears it.'''
    verdict = decide(_counts(
        a={'network_unreachable': 2, 'probe_failed': 1},
        b={'network_unreachable': 2, 'success': 1},
        c={'network_unreachable': 2},
        d={'success': 40}), _pool(20), CONFIG)
    assert _ejected(verdict) == {'a': 'dead'}


def test_flagged_exit_is_much_worse_than_the_pool():
    '''A high failure rate over enough attempts, and well above the pool's, qualifies.'''
    verdict = decide(_counts(
        a={'bot_flagged': 9, 'success': 1},
        b={'bot_flagged': 3, 'success': 2},
        c={'success': 200}), _pool(20), CONFIG)
    assert _ejected(verdict) == {'a': 'flagged'}
    assert verdict['would_eject'][0]['failure_rate'] == 0.9


def test_flagged_needs_enough_attempts_and_margin():
    '''Few attempts say nothing, and an exit no worse than a bad pool is not singled out.'''
    assert not decide(_counts(a={'bot_flagged': 4}, b={'success': 100}), _pool(20), CONFIG)['would_eject']
    config = SweepConfig(pool_failing_rate=0.95)
    bad_pool = _counts(a={'bot_flagged': 9, 'success': 1}, b={'bot_flagged': 8, 'success': 2})
    assert not decide(bad_pool, _pool(20), config)['would_eject']


def test_pool_wide_failure_ejects_nothing():
    '''When most downloads fail the exits are not the problem, so nothing qualifies.'''
    verdict = decide(_counts(a={'network_unreachable': 5}, b={'network_unreachable': 5},
                             c={'success': 2}), _pool(20), CONFIG)
    assert verdict['pool_wide_failure'] is True
    assert not verdict['would_eject'] and not verdict['would_eject_cities'] and verdict['over_cap'] == 0


def test_cap_keeps_the_worst_and_counts_the_rest():
    '''A quarter of a 8-exit pool is 2: dead exits first, then the worst flagged, the rest counted.'''
    verdict = decide(_counts(
        dead_a={'network_unreachable': 3}, dead_b={'probe_failed': 9},
        flag_a={'bot_flagged': 10}, flag_b={'bot_flagged': 9, 'success': 1},
        ok={'success': 400}), _pool(8), CONFIG)
    assert [i['exit'] for i in verdict['would_eject']] == ['dead-b', 'dead-a']
    assert verdict['over_cap'] == 2


DAL = ['us-dal-wg-001', 'us-dal-wg-002', 'us-dal-wg-003', 'us-dal-wg-004']


def _dal_flagged(**extra):
    '''Four dallas exits with three attempts each (too few to judge alone), 9 of 12 flagged, among healthy exits.'''
    counts = {name: Counter(bot_flagged=2, success=1) if i else Counter(bot_flagged=3)
              for i, name in enumerate(DAL)}
    counts['us-sea-wg-001'] = Counter(success=200)
    counts.update(extra)
    return counts


def test_flagged_city_ejects_all_its_pool_exits():
    '''Exits too thin to judge alone add up: the city is flagged and every pool exit in it would go.'''
    pool = _pool(20, *DAL, 'us-dal-wg-009')
    verdict = decide(_dal_flagged(), pool, CONFIG)
    assert not verdict['would_eject']
    assert len(verdict['would_eject_cities']) == 1
    city = verdict['would_eject_cities'][0]
    assert city['city'] == 'us-dal' and city['attempts'] == 12 and city['failure_rate'] == 0.75
    assert city['exits'] == [*DAL, 'us-dal-wg-009']


def test_city_needs_attempts_rate_and_margin():
    '''Too few pooled attempts, a rate under the bar, or a city no worse than a bad pool is left alone.'''
    pool = _pool(20, *DAL)
    thin = {name: Counter(bot_flagged=1) for name in DAL[:2]}
    assert not decide({**thin, 'us-sea-wg-001': Counter(success=50)}, pool, CONFIG)['would_eject_cities']
    mild = {name: Counter(bot_flagged=1, success=2) for name in DAL}
    assert not decide({**mild, 'us-sea-wg-001': Counter(success=50)}, pool, CONFIG)['would_eject_cities']
    bad_pool = _dal_flagged(**{'us-sea-wg-001': Counter(bot_flagged=70, success=30)})
    assert not decide(bad_pool, pool, SweepConfig(pool_failing_rate=0.95))['would_eject_cities']


def test_dead_exit_is_taken_first_and_not_repeated_under_its_city():
    '''A dead exit is ejected as itself; its city lists only the other exits.'''
    counts = _dal_flagged(**{'us-dal-wg-009': Counter(probe_failed=5)})
    verdict = decide(counts, _pool(20, *DAL, 'us-dal-wg-009'), CONFIG)
    assert _ejected(verdict) == {'us-dal-wg-009': 'dead'}
    assert verdict['would_eject_cities'][0]['exits'] == DAL


def test_flagged_exit_inside_an_ejected_city_is_not_listed_again():
    '''An exit that would be flagged on its own is covered by its city.'''
    counts = _dal_flagged(**{'us-dal-wg-001': Counter(bot_flagged=9, success=1)})
    verdict = decide(counts, _pool(20, *DAL), CONFIG)
    assert verdict['would_eject_cities'] and not verdict['would_eject']


def test_city_that_does_not_fit_the_cap_is_counted_not_split():
    '''A quarter of an 8-exit pool is 2 and the city has 4: nothing partial, one over the cap.'''
    verdict = decide(_dal_flagged(), _pool(8, *DAL), CONFIG)
    assert not verdict['would_eject_cities'] and verdict['over_cap'] == 1


def test_cap_applies_to_dead_exits_too():
    '''More dead exits than the budget: the worst fit, the rest are counted.'''
    counts = {'a-x-wg-001': Counter(probe_failed=9), 'a-y-wg-001': Counter(probe_failed=4),
              'a-z-wg-001': Counter(probe_failed=3), 'ok-c-wg-001': Counter(success=300)}
    verdict = decide(counts, _pool(8), CONFIG)
    assert [i['exit'] for i in verdict['would_eject']] == ['a-x-wg-001', 'a-y-wg-001']
    assert verdict['over_cap'] == 1


def test_cap_over_flagged_exits_after_cities():
    '''Flagged exits outside any ejected city only get what the budget has left.'''
    counts = {'x-a-wg-001': Counter(bot_flagged=9, success=1), 'x-b-wg-001': Counter(bot_flagged=8, success=2),
              'ok-c-wg-001': Counter(success=300)}
    verdict = decide(counts, _pool(4), CONFIG)
    assert [i['exit'] for i in verdict['would_eject']] == ['x-a-wg-001'] and verdict['over_cap'] == 1


def test_empty_window_has_no_rate():
    '''No traffic is not a failure: no pool rate, nothing ejected.'''
    verdict = decide({}, _pool(10), CONFIG)
    assert verdict['pool_failure_rate'] is None and verdict['pool_wide_failure'] is False
    assert not verdict['would_eject']


def test_config_validation():
    '''Unknown keys and a window longer than the raw stats survive are rejected.'''
    assert SweepConfig.from_dict({'window_hours': 2}).window_hours == 2
    with pytest.raises(DiscordBotException, match='Unknown.*typo'):
        SweepConfig.from_dict({'typo': 1})
    with pytest.raises(DiscordBotException, match='window_hours'):
        SweepConfig.from_dict({'window_hours': 7})
    with pytest.raises(DiscordBotException, match='window_hours'):
        SweepConfig.from_dict({'window_hours': 0})


@pytest.fixture(name='bucket')
def fixture_bucket(mocker):
    return FakeStatsBucket(mocker, BUCKET)


@pytest.mark.asyncio
async def test_load_window_reads_only_recent_objects(bucket, tmp_path):
    '''Objects flushed before the window, and keys that are not stats objects, are skipped.'''
    bucket.add_raw('2026-12-20', 'a-090000', ('x', 'success', 2))
    bucket.add_raw('2026-12-20', 'b-095500', ('x', 'success', 1), ('y', 'bot_flagged', 4))
    bucket.add_raw('2026-12-19', 'a-235500', ('x', 'success', 50))   # yesterday, before the window
    bucket.add_raw('2026-12-20', 'a-030000', ('x', 'success', 70))   # 7h ago: outside a 6h window
    bucket.objects['egress-stats/readme.txt'] = 'hi'
    counts = await load_window(BUCKET, datetime(2026, 12, 20, 4, 0, tzinfo=timezone.utc), tmp_path)
    assert counts == {'x': Counter(success=3), 'y': Counter(bot_flagged=4)}


@pytest.mark.asyncio
async def test_run_sweep_records_a_dry_run_verdict(bucket, caplog):
    '''The verdict is written under sweeps/<date>/ and logged; the stats objects are untouched.'''
    bucket.add_raw('2026-12-20', 'a-095000', ('us-dal-wg-002', 'network_unreachable', 4),
                   ('us-sea-wg-001', 'success', 30))
    with caplog.at_level('INFO'):
        record = await run_sweep(BUCKET, CONFIG, pool_exits=_pool(8), now=NOW)
    assert json.loads(bucket.objects['sweeps/2026-12-20/100000.json']) == record
    assert record['dry_run'] is True and record['pool_size'] == 8
    assert [i['exit'] for i in record['would_eject']] == ['us-dal-wg-002']
    assert 'would eject us-dal-wg-002 (dead' in caplog.text
    assert 'egress-stats/2026-12-20/a-095000.jsonl' in bucket.objects


@pytest.mark.asyncio
async def test_run_sweep_logs_flagged_cities(bucket, caplog):
    '''A flagged city is in the record and the log.'''
    bucket.add_raw('2026-12-20', 'a-095000', ('us-dal-wg-001', 'bot_flagged', 6), ('us-dal-wg-002', 'bot_flagged', 5),
                   ('us-sea-wg-001', 'success', 80))
    with caplog.at_level('INFO'):
        record = await run_sweep(BUCKET, CONFIG, pool_exits=_pool(12, 'us-dal-wg-001', 'us-dal-wg-002'), now=NOW)
    assert record['would_eject_cities'][0]['city'] == 'us-dal'
    assert 'would eject city us-dal (2 exits, 11 attempts' in caplog.text
    assert '2 of 12 exits would be ejected' in caplog.text


@pytest.mark.asyncio
async def test_run_sweep_defaults_pool_size_and_logs_pool_wide_failure(bucket, caplog):
    '''Without a configured pool the exits seen stand in; a pool-wide failure is called out in the log.'''
    bucket.add_raw('2026-12-20', 'a-095000', ('x', 'network_unreachable', 9), ('y', 'success', 1))
    with caplog.at_level('INFO'):
        record = await run_sweep(BUCKET, CONFIG, now=NOW)
    assert record['pool_size'] == 2 and not record['would_eject']
    assert 'pool-wide failure' in caplog.text


@pytest.mark.asyncio
async def test_run_sweep_defaults_to_the_current_time(bucket):
    '''No explicit clock: the record is timestamped now and still written.'''
    record = await run_sweep(BUCKET, CONFIG)
    assert record['exits_seen'] == 0
    assert any(key.startswith('sweeps/') for key in bucket.objects)


# --------------------------------------------------------------------------- #
# Enforcement
# --------------------------------------------------------------------------- #

def test_enforce_config_is_validated():
    '''enforce takes a list of known kinds; anything else fails the job.'''
    assert SweepConfig.from_dict({'enforce': ['dead', 'cities']}).enforce == ('dead', 'cities')
    assert not SweepConfig.from_dict({}).enforce
    with pytest.raises(DiscordBotException, match='unknown nope'):
        SweepConfig.from_dict({'enforce': ['dead', 'nope']})


def test_exits_still_out_are_not_chosen_again_and_use_up_the_cap():
    '''A pool of 8 allows 2 ejections; one is still serving, so one more at most.'''
    counts = _counts(a={'network_unreachable': 4}, b={'network_unreachable': 4}, c={'network_unreachable': 4},
                     ok={'success': 90})
    verdict = decide(counts, _pool(8, 'a', 'b', 'c'), CONFIG, already_out=frozenset({'a'}))
    assert _ejected(verdict) == {'b': 'dead'} and verdict['over_cap'] == 1


def test_a_city_that_is_already_out_is_skipped():
    '''Nothing is left to eject from a city whose exits are all still serving.'''
    verdict = decide(_dal_flagged(), _pool(30, *DAL), CONFIG, already_out=frozenset(DAL))
    assert not verdict['would_eject_cities']


@pytest.mark.asyncio
async def test_run_sweep_enforcing_ejects_and_records(bucket, caplog):
    '''With enforce set, the dead exit gets its window in Redis and the record says so.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    bucket.add_raw('2026-12-20', 'a-095000', ('us-dal-wg-002', 'network_unreachable', 4),
                   ('us-sea-wg-001', 'success', 30))
    config = SweepConfig(enforce=('dead',))
    with caplog.at_level('INFO'):
        record = await run_sweep(BUCKET, config, pool_exits=_pool(8), now=NOW, redis_client=client)
    assert record['dry_run'] is False and [e['exit'] for e in record['ejected']] == ['us-dal-wg-002']
    assert await client.hexists(EJECTED_KEY, 'us-dal-wg-002')
    assert 'enforcing dead' in caplog.text and 'EJECTED us-dal-wg-002 for 3600s' in caplog.text
    again = await run_sweep(BUCKET, config, pool_exits=_pool(8), now=NOW, redis_client=client)
    assert again['already_out'] == ['us-dal-wg-002'] and not again['ejected'] and not again['would_eject']


@pytest.mark.asyncio
async def test_run_sweep_dry_run_never_touches_redis(bucket):
    '''Without enforce the record shows nothing ejected, even when a client is passed.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    bucket.add_raw('2026-12-20', 'a-095000', ('us-dal-wg-002', 'network_unreachable', 4))
    record = await run_sweep(BUCKET, CONFIG, pool_exits=_pool(8), now=NOW, redis_client=client)
    assert record['dry_run'] is True and record['ejected'] == [] and not await client.hlen(EJECTED_KEY)


@pytest.mark.asyncio
@pytest.mark.usefixtures('bucket')
async def test_run_sweep_enforcing_needs_redis():
    '''Enforcing without a Redis client is a configuration error, not a quiet dry run.'''
    with pytest.raises(DiscordBotException, match='needs Redis'):
        await run_sweep(BUCKET, SweepConfig(enforce=('dead',)), now=NOW)
