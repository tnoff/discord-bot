'''Tests for the dry-run ejection sweep: the verdict, the window read, and the recorded result.'''
import json
from collections import Counter
from datetime import datetime, timezone

import pytest

from discord_core.exceptions import DiscordBotException

from discord_downloader.utils import egress_report
from discord_downloader.utils.egress_sweep import SweepConfig, decide, load_window, run_sweep

NOW = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)
BUCKET = 'stats'
CONFIG = SweepConfig()


def _counts(**per_exit):
    '''_counts(a={'success': 3, 'bot_flagged': 1}) -> {exit: Counter}; names use '_' for '-'.'''
    return {name.replace('_', '-'): Counter(outcomes) for name, outcomes in per_exit.items()}


def _ejected(verdict):
    return {item['exit']: item['reason'] for item in verdict['would_eject']}


def test_dead_exit_has_no_successes_and_enough_signals():
    '''Unreachable or probe-failing with nothing succeeding is dead; one success clears it.'''
    verdict = decide(_counts(
        a={'network_unreachable': 2, 'probe_failed': 1},
        b={'network_unreachable': 2, 'success': 1},
        c={'network_unreachable': 2},
        d={'success': 40}), 20, CONFIG)
    assert _ejected(verdict) == {'a': 'dead'}


def test_flagged_exit_is_much_worse_than_the_pool():
    '''A high failure rate over enough attempts, and well above the pool's, qualifies.'''
    verdict = decide(_counts(
        a={'bot_flagged': 9, 'success': 1},
        b={'bot_flagged': 3, 'success': 2},
        c={'success': 200}), 20, CONFIG)
    assert _ejected(verdict) == {'a': 'flagged'}
    assert verdict['would_eject'][0]['failure_rate'] == 0.9


def test_flagged_needs_enough_attempts_and_margin():
    '''Few attempts say nothing, and an exit no worse than a bad pool is not singled out.'''
    assert not decide(_counts(a={'bot_flagged': 4}, b={'success': 100}), 20, CONFIG)['would_eject']
    config = SweepConfig(pool_failing_rate=0.95)
    bad_pool = _counts(a={'bot_flagged': 9, 'success': 1}, b={'bot_flagged': 8, 'success': 2})
    assert not decide(bad_pool, 20, config)['would_eject']


def test_pool_wide_failure_ejects_nothing():
    '''When most downloads fail the exits are not the problem, so nothing qualifies.'''
    verdict = decide(_counts(a={'network_unreachable': 5}, b={'network_unreachable': 5},
                             c={'success': 2}), 20, CONFIG)
    assert verdict['pool_wide_failure'] is True
    assert not verdict['would_eject'] and verdict['over_cap'] == 0


def test_cap_keeps_the_worst_and_counts_the_rest():
    '''A quarter of a 8-exit pool is 2: dead exits first, then the worst flagged, the rest counted.'''
    verdict = decide(_counts(
        dead_a={'network_unreachable': 3}, dead_b={'probe_failed': 9},
        flag_a={'bot_flagged': 10}, flag_b={'bot_flagged': 9, 'success': 1},
        ok={'success': 400}), 8, CONFIG)
    assert [i['exit'] for i in verdict['would_eject']] == ['dead-b', 'dead-a']
    assert verdict['over_cap'] == 2


def test_empty_window_has_no_rate():
    '''No traffic is not a failure: no pool rate, nothing ejected.'''
    verdict = decide({}, 10, CONFIG)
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


class FakeBucket:
    '''In-memory stand-in for the S3 calls the sweep makes (through egress_report's helpers).'''

    def __init__(self, mocker):
        self.objects: dict[str, str] = {}
        mocker.patch.object(egress_report, 'list_objects_async', self.list)
        mocker.patch.object(egress_report, 'get_file_async', self.get)
        mocker.patch.object(egress_report, 'upload_file_async', self.upload)

    async def list(self, bucket, prefix):
        assert bucket == BUCKET
        return [{'key': key} for key in sorted(self.objects) if key.startswith(prefix)]

    async def get(self, bucket, key, path):
        assert bucket == BUCKET
        path.write_text(self.objects[key], encoding='utf-8')
        return True

    async def upload(self, bucket, path, key):
        assert bucket == BUCKET
        self.objects[key] = path.read_text(encoding='utf-8')
        return True

    def add_raw(self, key_suffix, *entries):
        self.objects[f'egress-stats/{key_suffix}.jsonl'] = ''.join(
            json.dumps({'exit': e, 'outcome': o, 'count': c}) + '\n' for e, o, c in entries)


@pytest.fixture(name='bucket')
def fixture_bucket(mocker):
    return FakeBucket(mocker)


@pytest.mark.asyncio
async def test_load_window_reads_only_recent_objects(bucket, tmp_path):
    '''Objects flushed before the window, and keys that are not stats objects, are skipped.'''
    bucket.add_raw('2026-12-20/a-090000', ('x', 'success', 2))
    bucket.add_raw('2026-12-20/b-095500', ('x', 'success', 1), ('y', 'bot_flagged', 4))
    bucket.add_raw('2026-12-19/a-235500', ('x', 'success', 50))   # yesterday, still in a 24h-ago window only
    bucket.add_raw('2026-12-20/a-030000', ('x', 'success', 70))   # 7h ago: outside a 6h window
    bucket.objects['egress-stats/readme.txt'] = 'hi'
    counts = await load_window(BUCKET, datetime(2026, 12, 20, 4, 0, tzinfo=timezone.utc), tmp_path)
    assert counts == {'x': Counter(success=3), 'y': Counter(bot_flagged=4)}


@pytest.mark.asyncio
async def test_run_sweep_records_a_dry_run_verdict(bucket, caplog):
    '''The verdict is written under sweeps/<date>/ and logged; the stats objects are untouched.'''
    bucket.add_raw('2026-12-20/a-095000', ('us-dal-wg-002', 'network_unreachable', 4),
                   ('us-sea-wg-001', 'success', 30))
    with caplog.at_level('INFO'):
        record = await run_sweep(BUCKET, CONFIG, pool_size=8, now=NOW)
    assert json.loads(bucket.objects['sweeps/2026-12-20/100000.json']) == record
    assert record['dry_run'] is True and record['pool_size'] == 8
    assert [i['exit'] for i in record['would_eject']] == ['us-dal-wg-002']
    assert 'would eject us-dal-wg-002 (dead' in caplog.text
    assert 'egress-stats/2026-12-20/a-095000.jsonl' in bucket.objects


@pytest.mark.asyncio
async def test_run_sweep_defaults_pool_size_and_logs_pool_wide_failure(bucket, caplog):
    '''Without a configured pool the exits seen stand in; a pool-wide failure is called out in the log.'''
    bucket.add_raw('2026-12-20/a-095000', ('x', 'network_unreachable', 9), ('y', 'success', 1))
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
