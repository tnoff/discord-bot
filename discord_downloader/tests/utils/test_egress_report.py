'''Tests for the daily egress report: rollup, report rows, summary, webhook post.'''
import json
from datetime import date, datetime, timezone

import pytest

from discord_core.exceptions import DiscordBotException

from discord_downloader.utils import egress_report
from discord_downloader.utils.egress_report import (
    build_rows, build_summary, city_of, csv_text, load_daily, post_report, rollup_day, rollup_finished_days,
    run_report,
)

TODAY = date(2026, 12, 20)
BUCKET = 'stats'


class FakeBucket:
    '''In-memory stand-in for the four S3 calls the report makes.'''

    def __init__(self, mocker):
        self.objects: dict[str, str] = {}
        self.deleted: list[str] = []
        mocker.patch.object(egress_report, 'list_objects_async', self.list)
        mocker.patch.object(egress_report, 'get_file_async', self.get)
        mocker.patch.object(egress_report, 'upload_file_async', self.upload)
        mocker.patch.object(egress_report, 'delete_file_async', self.delete)

    async def list(self, bucket, prefix):
        assert bucket == BUCKET
        return [{'key': key, 'last_modified': datetime.now(timezone.utc)}
                for key in sorted(self.objects) if key.startswith(prefix)]

    async def get(self, bucket, key, path):
        assert bucket == BUCKET
        path.write_text(self.objects[key], encoding='utf-8')
        return True

    async def upload(self, bucket, path, key):
        assert bucket == BUCKET
        self.objects[key] = path.read_text(encoding='utf-8')
        return True

    async def delete(self, bucket, key):
        assert bucket == BUCKET
        self.deleted.append(key)
        del self.objects[key]
        return True

    def add_raw(self, day, name, *entries):
        '''entries: (exit, outcome, count)'''
        self.objects[f'egress-stats/{day}/{name}.jsonl'] = ''.join(
            json.dumps({'exit': e, 'outcome': o, 'count': c}) + '\n' for e, o, c in entries)

    def add_daily(self, day, *entries, folded=()):
        lines = [json.dumps({'folded_keys': list(folded)})]
        lines += [json.dumps({'exit': e, 'outcome': o, 'count': c}) for e, o, c in entries]
        self.objects[f'daily/{day}.jsonl'] = '\n'.join(lines) + '\n'


@pytest.fixture(name='bucket')
def fixture_bucket(mocker):
    return FakeBucket(mocker)


@pytest.mark.asyncio
async def test_rollup_sums_raw_objects_and_deletes_them(bucket, tmp_path):
    '''Raw objects for a day fold into one daily file and are removed.'''
    bucket.add_raw('2026-12-18', 'a-1', ('x', 'success', 3), ('x', 'bot_flagged', 1))
    bucket.add_raw('2026-12-18', 'b-1', ('x', 'success', 2), ('y', 'timed_out', 4))
    raw = [k for k in bucket.objects if k.startswith('egress-stats/')]
    await rollup_day(BUCKET, date(2026, 12, 18), raw, tmp_path)
    lines = [json.loads(l) for l in bucket.objects['daily/2026-12-18.jsonl'].splitlines()]
    assert sorted(lines[0]['folded_keys']) == sorted(raw)
    assert {(l['exit'], l['outcome']): l['count'] for l in lines[1:]} == {
        ('x', 'success'): 5, ('x', 'bot_flagged'): 1, ('y', 'timed_out'): 4}
    assert not [k for k in bucket.objects if k.startswith('egress-stats/')]


@pytest.mark.asyncio
async def test_rollup_rerun_does_not_double_count(bucket, tmp_path):
    '''A daily file that already lists a raw key only has that key deleted, not recounted.'''
    bucket.add_raw('2026-12-18', 'a-1', ('x', 'success', 3))
    key = 'egress-stats/2026-12-18/a-1.jsonl'
    bucket.add_daily('2026-12-18', ('x', 'success', 3), folded=[key])
    await rollup_day(BUCKET, date(2026, 12, 18), [key], tmp_path)
    assert bucket.deleted == [key]
    assert json.loads(bucket.objects['daily/2026-12-18.jsonl'].splitlines()[1])['count'] == 3


@pytest.mark.asyncio
async def test_rollup_merges_late_object_into_existing_daily(bucket, tmp_path):
    '''A new raw object for an already-rolled day is added to that day's counts.'''
    bucket.add_daily('2026-12-18', ('x', 'success', 3), folded=['old'])
    bucket.add_raw('2026-12-18', 'late', ('x', 'success', 2))
    await rollup_day(BUCKET, date(2026, 12, 18), ['egress-stats/2026-12-18/late.jsonl'], tmp_path)
    lines = [json.loads(l) for l in bucket.objects['daily/2026-12-18.jsonl'].splitlines()]
    assert sorted(lines[0]['folded_keys']) == ['egress-stats/2026-12-18/late.jsonl', 'old']
    assert lines[1]['count'] == 5


@pytest.mark.asyncio
async def test_rollup_finished_days_skips_today_and_odd_keys(bucket, tmp_path):
    '''Only days before today roll up; keys without a date are ignored.'''
    bucket.add_raw('2026-12-19', 'a', ('x', 'success', 1))
    bucket.add_raw('2026-12-20', 'a', ('x', 'success', 1))
    bucket.objects['egress-stats/readme.txt'] = 'hi'
    assert await rollup_finished_days(BUCKET, TODAY, tmp_path) == 1
    assert 'daily/2026-12-19.jsonl' in bucket.objects
    assert 'egress-stats/2026-12-20/a.jsonl' in bucket.objects
    assert 'egress-stats/readme.txt' in bucket.objects


@pytest.mark.asyncio
async def test_load_daily_limits_to_the_90_day_window(bucket, tmp_path):
    '''Days outside the window, today and unparseable names are not loaded.'''
    bucket.add_daily('2026-12-19', ('x', 'success', 1))
    bucket.add_daily('2026-12-20', ('x', 'success', 1))
    bucket.add_daily('2026-01-01', ('x', 'success', 1))
    bucket.objects['daily/notes.jsonl'] = ''
    assert list(await load_daily(BUCKET, TODAY, tmp_path)) == [date(2026, 12, 19)]


def _days():
    return {
        date(2026, 12, 19): {('a', 'success'): 60, ('a', 'bot_flagged'): 40, ('a', 'probe_failed'): 2,
                             ('b', 'success'): 10},
        date(2026, 12, 8): {('a', 'success'): 100, ('b', 'timed_out'): 5},
        date(2026, 12, 1): {('c', 'success'): 4},
        date(2026, 11, 1): {('d', 'success'): 2},
    }


def test_build_rows_windows_and_ordering():
    '''Rates per window, the previous-week rate, probe failures kept out of attempts.'''
    rows = {r['exit']: r for r in build_rows(_days(), TODAY)}
    assert rows['a']['attempts_7d'] == 100 and rows['a']['failure_rate_7d'] == 0.4
    assert rows['a']['probe_failed_7d'] == 2
    assert rows['a']['attempts_30d'] == 200 and rows['a']['failure_rate_30d'] == 0.2
    assert rows['a']['failure_rate_prev_7d'] == 0.0
    assert rows['b']['failure_rate_prev_7d'] == 1.0
    assert rows['c']['attempts_7d'] == 0 and rows['c']['failure_rate_7d'] is None
    assert rows['c']['attempts_90d'] == 4 and rows['d']['attempts_30d'] == 0
    assert [r['exit'] for r in build_rows(_days(), TODAY)] == ['a', 'b', 'c', 'd']


def test_build_rows_previous_week():
    '''The previous 7 days are days 8-14 back.'''
    days = {date(2026, 12, 8): {('a', 'success'): 3, ('a', 'timed_out'): 1}}
    row = build_rows(days, TODAY)[0]
    assert row['failure_rate_prev_7d'] == 0.25
    assert row['attempts_7d'] == 0


def test_csv_text_formats_rates():
    '''Rates print to four places; missing rates are blank.'''
    lines = csv_text(build_rows(_days(), TODAY)).splitlines()
    assert lines[0].startswith('exit,attempts_7d,failure_rate_7d')
    assert lines[1].startswith('a,100,0.4000,')
    assert lines[3].startswith('c,0,,')


def test_city_of():
    '''The country and city are the first two parts of the exit name.'''
    assert city_of('us-dal-wg-002') == 'us-dal'
    assert city_of('plain') == 'plain'


def test_city_rows_fold_exits_together():
    '''Exits in one city share a row, so a city is judged on all of its attempts.'''
    days = {date(2026, 12, 19): {('us-dal-wg-001', 'success'): 3, ('us-dal-wg-002', 'bot_flagged'): 1,
                                  ('us-lax-wg-001', 'success'): 2, ('us-dal-wg-001', 'probe_failed'): 4}}
    rows = {r['city']: r for r in build_rows(days, TODAY, group=city_of, key='city')}
    assert rows['us-dal']['attempts_7d'] == 4 and rows['us-dal']['failure_rate_7d'] == 0.25
    assert rows['us-dal']['probe_failed_7d'] == 4
    assert rows['us-lax']['failure_rate_7d'] == 0.0
    header = csv_text(list(rows.values()), key='city').splitlines()[0]
    assert header.startswith('city,attempts_7d')


def _summary(threshold=0.2, rows=None):
    rows = rows if rows is not None else build_rows(_days(), TODAY)
    return build_summary(rows, build_rows(_days(), TODAY, group=city_of, key='city'), TODAY,
                         date(2026, 11, 1), threshold, 50)


def test_summary_flags_exits_and_cities():
    '''Exits and cities over the threshold are listed; the idle exits are counted.'''
    text = _summary()
    assert 'through 2026-12-19' in text
    assert '4 exits in 4 cities' in text
    assert 'Exits over 20% failures in 7d' in text and '- `a` 40% of 100' in text
    assert 'Cities over 20% failures in 7d' in text
    assert 'Highest 7d failure rates, cities' in text and 'Highest 7d failure rates, exits' in text
    assert 'Had attempts' not in text
    assert '2 of 4 exits had no attempts in 7d.' in text


def test_summary_lists_the_worst_exits_under_a_flagged_city():
    '''A flagged city shows its worst servers (idle ones skipped), so one bad server stands out.'''
    days = {date(2026, 12, 19): {
        ('us-dal-wg-001', 'bot_flagged'): 80, ('us-dal-wg-001', 'success'): 20,
        ('us-dal-wg-002', 'success'): 100, ('us-dal-wg-003', 'bot_flagged'): 1,
        ('us-dal-wg-004', 'probe_failed'): 3,
        ('us-sea-wg-001', 'success'): 100}}
    rows = build_rows(days, TODAY)
    text = build_summary(rows, build_rows(days, TODAY, group=city_of, key='city'), TODAY, TODAY, 0.2, 50)
    block = text.split('Cities over')[1].split('Highest')[0]
    assert '- `us-dal` 40% of 201' in block
    assert '  - `us-dal-wg-001` 80% of 100' in block
    assert '  - `us-dal-wg-002` 0% of 100' in block
    assert 'wg-004' not in block and 'us-sea' not in block


def test_summary_when_nothing_flagged():
    '''Below the threshold, or too few attempts, nothing is flagged.'''
    text = _summary(threshold=0.9)
    assert 'No exit over 90% failures' in text and 'No city over 90% failures' in text


def test_summary_skips_rates_over_too_few_attempts():
    '''A one-attempt exit at 100% is not ranked.'''
    days = {date(2026, 12, 19): {('x-a-wg-1', 'bot_flagged'): 1}}
    rows = build_rows(days, TODAY)
    text = build_summary(rows, build_rows(days, TODAY, group=city_of, key='city'), TODAY, TODAY, 0.2, 50)
    assert 'Highest' not in text


def test_summary_without_data_and_truncation():
    '''No data posts a warning rather than staying silent; long text is cut to Discord's limit.'''
    assert 'No download outcomes' in build_summary([], [], TODAY, None, 0.2, 50)
    rows = [{'exit': 'e' * 100, 'attempts_7d': 100, 'attempts_30d': 100, 'failure_rate_7d': 0.5,
             'failure_rate_prev_7d': None, 'failure_rate_30d': None, 'probe_failed_7d': 0}
            for _ in range(50)]
    assert len(build_summary(rows, [], TODAY, TODAY, 0.2, 50)) == 2000


class _Response:
    def __init__(self, status):
        self.status = status

    async def text(self):
        return 'nope'

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Session:
    def __init__(self, status, calls):
        self._status, self._calls = status, calls

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def post(self, url, data):
        self._calls.append((url, data))
        return _Response(self._status)


@pytest.mark.asyncio
async def test_post_report_sends_summary_and_csv(mocker):
    '''One multipart POST to the webhook.'''
    calls = []
    mocker.patch.object(egress_report.aiohttp, 'ClientSession', lambda: _Session(204, calls))
    await post_report('https://hook', 'hi', [('r.csv', 'a,b\n'), ('c.csv', 'c\n')])
    assert calls[0][0] == 'https://hook'
    assert calls[0][1].is_multipart


@pytest.mark.asyncio
async def test_post_report_raises_on_error_status(mocker):
    '''A rejected post fails the job.'''
    mocker.patch.object(egress_report.aiohttp, 'ClientSession', lambda: _Session(400, []))
    with pytest.raises(DiscordBotException, match='400'):
        await post_report('https://hook', 'hi', [('r.csv', 'a,b\n')])


@pytest.mark.asyncio
async def test_run_report_end_to_end(bucket, mocker):
    '''Rollup, report object and post, in one run; today's raw objects are left alone.'''
    bucket.add_raw('2026-12-19', 'a', ('x', 'success', 9), ('x', 'timed_out', 1))
    bucket.add_raw('2026-12-20', 'a', ('x', 'success', 5))
    post = mocker.AsyncMock()
    mocker.patch.object(egress_report, 'post_report', post)
    await run_report(BUCKET, 'https://hook', today=TODAY)
    assert 'reports/2026-12-20.csv' in bucket.objects
    assert 'egress-stats/2026-12-20/a.jsonl' in bucket.objects
    content, files = post.await_args.args[1:]
    assert 'through 2026-12-19' in content
    assert files == [('egress-report-2026-12-20.csv', bucket.objects['reports/2026-12-20.csv']),
                     ('egress-report-cities-2026-12-20.csv', bucket.objects['reports/2026-12-20-cities.csv'])]


@pytest.mark.asyncio
@pytest.mark.usefixtures('bucket')
async def test_run_report_with_no_data_still_posts(mocker):
    '''An empty bucket is reported, not skipped; today defaults to the current UTC date.'''
    post = mocker.AsyncMock()
    mocker.patch.object(egress_report, 'post_report', post)
    await run_report(BUCKET, 'https://hook')
    assert 'No download outcomes' in post.await_args.args[1]
