'''Tests for the ejection sweep: the verdict, the attempt windows read from Redis, and the recorded result.'''
import json
from collections import Counter
from datetime import datetime, timezone

import fakeredis.aioredis
import pytest

from discord_core.exceptions import DiscordBotException
from testing.fake_stats_bucket import FakeStatsBucket

from discord_downloader.utils.egress_ejection import COOLDOWN_DOWNLOADS, EJECTED_KEY
from discord_downloader.utils.egress_recent import (
    ATTEMPTS_KEY, EXIT_CAP, RecentOutcomes, city_key, exit_key, probe_key,
)
from discord_downloader.utils.egress_report import city_of
from discord_downloader.utils.egress_stats import OUTCOME_PROBE_FAILED
from discord_downloader.utils.egress_sweep import (
    Evidence, SweepConfig, decide as decide_evidence, load_evidence, run_sweep,
)

NOW = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)
BUCKET = 'stats'
CONFIG = SweepConfig()
POOL8 = ['us-dal-wg-002', 'us-sea-wg-001', *(f'pad-{i}-wg-001' for i in range(6))]


def _counts(**per_exit):
    '''_counts(a={'success': 3, 'bot_flagged': 1}) -> {exit: Counter}; names use '_' for '-'.'''
    return {name.replace('_', '-'): Counter(outcomes) for name, outcomes in per_exit.items()}


def _evidence(counts):
    '''Evidence as if every exit's outcomes were all inside its window, folded up by city and pool.'''
    cities, pool = {}, Counter()
    for name, outcomes in counts.items():
        cities.setdefault(city_of(name), Counter()).update(
            {outcome: n for outcome, n in outcomes.items() if outcome != OUTCOME_PROBE_FAILED})
        pool.update({outcome: n for outcome, n in outcomes.items() if outcome != OUTCOME_PROBE_FAILED})
    return Evidence(exits=counts, cities=cities, pool=pool)


def decide(counts, pool_exits, config, already_out=frozenset()):
    '''The verdict for per-exit ``counts`` that all fall inside their windows.'''
    return decide_evidence(_evidence(counts), pool_exits, config, already_out)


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


def test_no_evidence_has_no_rate():
    '''No traffic is not a failure: no pool rate, nothing ejected.'''
    verdict = decide({}, _pool(10), CONFIG)
    assert verdict['pool_failure_rate'] is None and verdict['pool_wide_failure'] is False
    assert not verdict['would_eject']


def test_config_validation():
    '''Unknown keys (the old window_hours among them) and an attempt window below one are rejected.'''
    assert SweepConfig.from_dict({'exit_attempts': 4}).exit_attempts == 4
    with pytest.raises(DiscordBotException, match='Unknown.*typo'):
        SweepConfig.from_dict({'typo': 1})
    with pytest.raises(DiscordBotException, match='Unknown.*window_hours'):
        SweepConfig.from_dict({'window_hours': 2})
    for name in ('exit_attempts', 'city_min_attempts', 'pool_attempts'):
        with pytest.raises(DiscordBotException, match=f'{name} must be at least 1'):
            SweepConfig.from_dict({name: 0})


@pytest.fixture(name='bucket')
def fixture_bucket(mocker):
    return FakeStatsBucket(mocker, BUCKET)


@pytest.fixture(name='client')
def fixture_client():
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


class _Manager:
    def __init__(self, client):
        self.client = client


async def _seed(client, *attempts):
    '''Write ``(exit, outcome)`` pairs, oldest first, the way the downloaders do.'''
    clock = iter(range(1000, 100000))
    recent = RecentOutcomes(_Manager(client), clock=lambda: float(next(clock)))
    for exit_name, outcome in attempts:
        recent.record(exit_name, outcome)
    await recent.flush()


@pytest.mark.asyncio
async def test_load_evidence_judges_each_entity_on_its_own_last_attempts(client):
    '''Only the newest N of each list count, and the age of an attempt never matters.'''
    old = [('us-atl-wg-001', 'bot_flagged')] * 12
    new = [('us-atl-wg-001', 'success')] * 3
    await _seed(client, *old, *new)
    evidence = await load_evidence(client, SweepConfig(exit_attempts=5, city_min_attempts=4, pool_attempts=6))
    assert evidence.exits['us-atl-wg-001'] == Counter(success=3, bot_flagged=2)
    assert evidence.cities['us-atl'] == Counter(success=3, bot_flagged=1)
    assert evidence.pool == Counter(success=3, bot_flagged=3)


@pytest.mark.asyncio
async def test_load_evidence_counts_probe_failures_apart_from_attempts(client):
    '''A failed probe is a dead signal for the exit, never an attempt in the city or pool.'''
    await _seed(client, ('us-dal-wg-002', OUTCOME_PROBE_FAILED), ('us-dal-wg-002', OUTCOME_PROBE_FAILED),
                ('us-sea-wg-001', 'success'))
    evidence = await load_evidence(client, CONFIG)
    assert evidence.exits['us-dal-wg-002'] == Counter({OUTCOME_PROBE_FAILED: 2})
    assert 'us-dal' not in evidence.cities and evidence.pool == Counter(success=1)


@pytest.mark.asyncio
async def test_load_evidence_leaves_out_exits_that_left_the_pool(client):
    '''An exit denylisted since it was recorded is not judged, nor is a city with no exit in the pool.'''
    await _seed(client, ('us-atl-wg-001', 'bot_flagged'), ('us-sea-wg-001', 'success'))
    evidence = await load_evidence(client, CONFIG, ['us-sea-wg-001'])
    assert set(evidence.exits) == {'us-sea-wg-001'} and set(evidence.cities) == {'us-sea'}


@pytest.mark.asyncio
@pytest.mark.usefixtures('bucket')
async def test_the_verdict_does_not_change_while_the_bot_is_idle(client):
    '''No new attempts, no new verdict, however long ago the last ones were: time plays no part.'''
    await _seed(client, *[('us-dal-wg-002', 'network_unreachable')] * 4, *[('us-sea-wg-001', 'success')] * 30)
    first = await run_sweep(BUCKET, CONFIG, client, pool_exits=POOL8, now=NOW)
    later = await run_sweep(BUCKET, CONFIG, client, pool_exits=POOL8, now=NOW.replace(day=27))
    for key in ('would_eject', 'would_eject_cities', 'attempts', 'pool_failure_rate'):
        assert later[key] == first[key]
    assert [i['exit'] for i in first['would_eject']] == ['us-dal-wg-002']


@pytest.mark.asyncio
async def test_run_sweep_records_a_dry_run_verdict(bucket, client, caplog):
    '''The verdict is written under sweeps/<date>/ and logged, and a dry run only reads.'''
    await _seed(client, *[('us-dal-wg-002', 'network_unreachable')] * 4, *[('us-sea-wg-001', 'success')] * 30)
    with caplog.at_level('INFO'):
        record = await run_sweep(BUCKET, CONFIG, client, pool_exits=POOL8, now=NOW)
    assert json.loads(bucket.objects['sweeps/2026-12-20/100000.json']) == record
    assert record['dry_run'] is True and record['pool_size'] == 8 and 'window_start' not in record
    assert [i['exit'] for i in record['would_eject']] == ['us-dal-wg-002']
    assert 'would eject us-dal-wg-002 (dead' in caplog.text
    assert record['ejected'] == [] and not await client.hlen(EJECTED_KEY)
    assert await client.exists(exit_key('us-dal-wg-002'))


@pytest.mark.asyncio
@pytest.mark.usefixtures('bucket')
async def test_run_sweep_logs_flagged_cities(client, caplog):
    '''A flagged city is in the record and the log.'''
    await _seed(client, *[('us-dal-wg-001', 'bot_flagged')] * 6, *[('us-dal-wg-002', 'bot_flagged')] * 5,
                *[('us-sea-wg-001', 'success')] * 80)
    with caplog.at_level('INFO'):
        record = await run_sweep(BUCKET, CONFIG, client, pool_exits=_pool(12, 'us-dal-wg-001', 'us-dal-wg-002', 'us-sea-wg-001'), now=NOW)
    assert record['would_eject_cities'][0]['city'] == 'us-dal'
    assert 'would eject city us-dal (2 exits, 10 attempts' in caplog.text
    assert '2 of 12 exits would be ejected' in caplog.text


@pytest.mark.asyncio
@pytest.mark.usefixtures('bucket')
async def test_run_sweep_defaults_pool_size_and_logs_pool_wide_failure(client, caplog):
    '''Without a configured pool the exits seen stand in; a pool-wide failure is called out in the log.'''
    await _seed(client, *[('x-a-wg-001', 'network_unreachable')] * 9, ('y-b-wg-001', 'success'))
    with caplog.at_level('INFO'):
        record = await run_sweep(BUCKET, CONFIG, client, now=NOW)
    assert record['pool_size'] == 2 and not record['would_eject']
    assert 'pool-wide failure' in caplog.text


@pytest.mark.asyncio
async def test_run_sweep_defaults_to_the_current_time(bucket, client):
    '''No explicit clock: the record is timestamped now and still written.'''
    record = await run_sweep(BUCKET, CONFIG, client)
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
@pytest.mark.usefixtures('bucket')
async def test_run_sweep_enforcing_ejects_records_and_clears_the_evidence(client, caplog):
    '''The dead exit gets its window in Redis and the record says so; its evidence is wiped with it.'''
    await _seed(client, *[('us-dal-wg-002', 'network_unreachable')] * 4, ('us-dal-wg-002', OUTCOME_PROBE_FAILED),
                *[('us-sea-wg-001', 'success')] * 30)
    config = SweepConfig(enforce=('dead',))
    with caplog.at_level('INFO'):
        record = await run_sweep(BUCKET, config, client, pool_exits=POOL8, now=NOW)
    assert record['dry_run'] is False and [e['exit'] for e in record['ejected']] == ['us-dal-wg-002']
    assert await client.hexists(EJECTED_KEY, 'us-dal-wg-002')
    assert 'enforcing dead' in caplog.text and 'EJECTED us-dal-wg-002 for 100 downloads' in caplog.text
    assert not await client.exists(exit_key('us-dal-wg-002'), probe_key('us-dal-wg-002'))
    assert await client.exists(exit_key('us-sea-wg-001'))
    again = await run_sweep(BUCKET, config, client, pool_exits=POOL8, now=NOW)
    assert again['already_out'] == ['us-dal-wg-002'] and not again['ejected'] and not again['would_eject']
    assert again['readmitted'] == []


@pytest.mark.asyncio
@pytest.mark.usefixtures('bucket')
async def test_an_exit_that_comes_back_is_judged_on_new_attempts_only(client, caplog):
    '''
    After the cooldown the exit is not re-flagged on the failures that put it out (no strike 2 without
    new evidence); fresh failures do flag it, and then it is strike 2.
    '''
    config = SweepConfig(enforce=('dead',))
    await _seed(client, *[('us-dal-wg-002', 'network_unreachable')] * 4, *[('us-sea-wg-001', 'success')] * 30)
    first = await run_sweep(BUCKET, config, client, pool_exits=POOL8, now=NOW)
    assert first['ejected'][0]['strikes'] == 1
    back = NOW.replace(day=21)
    still_out = await run_sweep(BUCKET, config, client, pool_exits=POOL8, now=back)
    assert still_out['already_out'] == ['us-dal-wg-002'] and still_out['readmitted'] == []
    await client.incrby(ATTEMPTS_KEY, COOLDOWN_DOWNLOADS[0])
    with caplog.at_level('INFO'):
        quiet = await run_sweep(BUCKET, config, client, pool_exits=POOL8, now=back)
    assert 're-admitted 1 exit(s): us-dal-wg-002' in caplog.text
    assert quiet['readmitted'] == ['us-dal-wg-002'] and quiet['already_out'] == []
    assert not quiet['would_eject'] and not quiet['ejected']
    await _seed(client, *[('us-dal-wg-002', 'network_unreachable')] * 3)
    second = await run_sweep(BUCKET, config, client, pool_exits=POOL8, now=back)
    assert second['ejected'][0]['strikes'] == 2


@pytest.mark.asyncio
@pytest.mark.usefixtures('bucket')
async def test_ejecting_a_city_clears_its_pooled_evidence_too(client):
    '''A city that is ejected has to earn a new verdict as a whole.'''
    await _seed(client, *[('us-dal-wg-001', 'bot_flagged')] * 6, *[('us-dal-wg-002', 'bot_flagged')] * 5,
                *[('us-sea-wg-001', 'success')] * 80)
    config = SweepConfig(enforce=('cities',))
    record = await run_sweep(BUCKET, config, client, pool_exits=_pool(12, 'us-dal-wg-001', 'us-dal-wg-002', 'us-sea-wg-001'), now=NOW)
    assert {e['exit'] for e in record['ejected']} == {'us-dal-wg-001', 'us-dal-wg-002'}
    assert not await client.exists(city_key('us-dal'), exit_key('us-dal-wg-001'), exit_key('us-dal-wg-002'))


def test_the_exit_list_cap_is_what_the_exit_window_reads_from():
    '''The default exit window fits inside what the downloaders keep per exit.'''
    assert SweepConfig().exit_attempts <= EXIT_CAP
