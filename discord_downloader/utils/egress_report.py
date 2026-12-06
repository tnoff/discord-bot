'''
Daily report on per-exit download outcomes (tnoff/discord-bot#1327).

``EgressStatsTracker`` leaves small write-once objects under ``egress-stats/<date>/``.  This job,
run once a day (``discord-downloader CONFIG --egress-report``):

1. rolls each finished UTC day up into ``daily/<date>.jsonl`` and deletes that day's raw objects;
2. computes per-exit attempts and failure rates over 7, 30 and 90 days from the daily files;
3. writes ``reports/<date>.csv`` (per exit) and ``reports/<date>-cities.csv`` (the same exits folded by
   country-city, because a big pool leaves each exit with too few attempts to judge alone) and posts a
   summary, with both CSVs attached, to a Discord webhook.

The first line of a daily file lists the raw keys already folded into it, so a run that died
between the upload and the deletes cannot count them twice when it is run again.  Today's partial
day is never included: the report is "through yesterday".

Failures are ``bot_flagged``, ``network_unreachable``, ``timed_out`` and ``other_error``.
``probe_failed`` is not a download attempt and is reported on its own.
'''
import asyncio
import csv
import io
import json
import logging
import tempfile
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import aiohttp
from s3_client.aio import delete_file_async, get_file_async, list_objects_async, upload_file_async

from discord_core.exceptions import DiscordBotException

from discord_downloader.utils.egress_stats import (
    KEY_PREFIX, OUTCOME_BOT_FLAGGED, OUTCOME_NETWORK_UNREACHABLE, OUTCOME_OTHER_ERROR,
    OUTCOME_PROBE_FAILED, OUTCOME_SUCCESS, OUTCOME_TIMED_OUT,
)

logger = logging.getLogger(__name__)

DAILY_PREFIX = 'daily'
REPORTS_PREFIX = 'reports'
WEBHOOK_ENV = 'EGRESS_REPORT_WEBHOOK_URL'

FAILURE_OUTCOMES = frozenset({
    OUTCOME_BOT_FLAGGED, OUTCOME_NETWORK_UNREACHABLE, OUTCOME_TIMED_OUT, OUTCOME_OTHER_ERROR,
})
ATTEMPT_OUTCOMES = FAILURE_OUTCOMES | {OUTCOME_SUCCESS}

WINDOWS = (7, 30, 90)
DEFAULT_FAILURE_THRESHOLD = 0.20
DEFAULT_MIN_ATTEMPTS = 50
WORST_SHOWN = 5
CITY_EXITS_SHOWN = 3  # worst exits listed under each flagged city
# A rate over fewer attempts than this says nothing (one failed attempt on a one-attempt exit is 100%),
# so the "highest rates" lists skip it.  The over-threshold lists use min_attempts instead.
MIN_ATTEMPTS_RANKED = 5
DISCORD_CONTENT_LIMIT = 2000
CSV_COLUMNS = (
    'exit', 'attempts_7d', 'failure_rate_7d', 'failure_rate_prev_7d',
    'attempts_30d', 'failure_rate_30d', 'attempts_90d', 'failure_rate_90d', 'probe_failed_7d',
)

# One day: {(exit, outcome): count}
DayCounts = Counter


def city_of(exit_name: str) -> str:
    '''``us-dal-wg-002`` -> ``us-dal``: the country and city, so a bad city shows up even when each of
    its exits has too few attempts to judge on its own.'''
    return '-'.join(exit_name.split('-')[:2])


def _regroup(days: dict[date, DayCounts], group) -> dict[date, DayCounts]:
    '''The same days with each exit's counts folded into ``group(exit)``.'''
    regrouped: dict[date, DayCounts] = {}
    for day, counts in days.items():
        folded: DayCounts = Counter()
        for (exit_name, outcome), count in counts.items():
            folded[(group(exit_name), outcome)] += count
        regrouped[day] = folded
    return regrouped


def _dated_keys(keys: list[str], prefix: str) -> dict[date, list[str]]:
    '''Group object keys named ``<prefix>/<yyyy-mm-dd>...`` by their date; others are ignored.'''
    grouped: dict[date, list[str]] = defaultdict(list)
    for key in keys:
        part = key[len(prefix) + 1:].split('/', 1)[0].removesuffix('.jsonl')
        try:
            grouped[date.fromisoformat(part)].append(key)
        except ValueError:
            logger.warning('egress report :: ignoring unexpected key %s', key)
    return grouped


async def list_keys(bucket_name: str, prefix: str) -> list[str]:
    '''The object keys under ``<prefix>/``.'''
    return [item['key'] for item in await list_objects_async(bucket_name, prefix + '/')]


async def read_lines(bucket_name: str, key: str, tmp_dir: Path) -> list[dict]:
    '''The JSON lines of one object.'''
    path = tmp_dir / 'object.jsonl'
    await get_file_async(bucket_name, key, path)
    text = await asyncio.to_thread(path.read_text, encoding='utf-8')
    await asyncio.to_thread(path.unlink)
    return [json.loads(line) for line in text.splitlines() if line.strip()]


async def upload_text(bucket_name: str, key: str, text: str, tmp_dir: Path) -> None:
    '''Write ``text`` to ``key``.'''
    path = tmp_dir / 'upload.tmp'
    await asyncio.to_thread(path.write_text, text, encoding='utf-8')
    await upload_file_async(bucket_name, path, key)
    await asyncio.to_thread(path.unlink)


def _daily_text(folded: list[str], counts: DayCounts) -> str:
    lines = [json.dumps({'folded_keys': sorted(folded)})]
    lines.extend(json.dumps({'exit': exit_name, 'outcome': outcome, 'count': count}, sort_keys=True)
                 for (exit_name, outcome), count in sorted(counts.items()))
    return '\n'.join(lines) + '\n'


def _parse_daily(lines: list[dict]) -> tuple[set[str], DayCounts]:
    folded: set[str] = set()
    counts: DayCounts = Counter()
    for line in lines:
        if 'folded_keys' in line:
            folded.update(line['folded_keys'])
        else:
            counts[(line['exit'], line['outcome'])] += line['count']
    return folded, counts


async def rollup_day(bucket_name: str, day: date, raw_keys: list[str], tmp_dir: Path) -> None:
    '''
    Fold one finished day's raw objects into ``daily/<day>.jsonl`` and delete them.

    Raw keys the daily file already lists (a previous run uploaded it but died before the
    deletes) are deleted without being counted again.  Nothing is deleted before the upload.
    '''
    daily_key = f'{DAILY_PREFIX}/{day.isoformat()}.jsonl'
    folded: set[str] = set()
    counts: DayCounts = Counter()
    if await list_objects_async(bucket_name, daily_key):
        folded, counts = _parse_daily(await read_lines(bucket_name, daily_key, tmp_dir))
    new_keys = [key for key in raw_keys if key not in folded]
    for key in new_keys:
        for line in await read_lines(bucket_name, key, tmp_dir):
            counts[(line['exit'], line['outcome'])] += line['count']
    if new_keys:
        await upload_text(bucket_name, daily_key, _daily_text(list(folded | set(new_keys)), counts),
                           tmp_dir)
    for key in raw_keys:
        await delete_file_async(bucket_name, key)
    logger.info('egress report :: rolled up %s (%d new objects, %d already folded)',
                day, len(new_keys), len(raw_keys) - len(new_keys))


async def rollup_finished_days(bucket_name: str, today: date, tmp_dir: Path) -> int:
    '''Roll up every day before ``today`` that still has raw objects.  Returns the day count.'''
    raw = _dated_keys(await list_keys(bucket_name, KEY_PREFIX), KEY_PREFIX)
    finished = sorted(day for day in raw if day < today)
    for day in finished:
        await rollup_day(bucket_name, day, raw[day], tmp_dir)
    return len(finished)


async def load_daily(bucket_name: str, today: date, tmp_dir: Path) -> dict[date, DayCounts]:
    '''The daily counts for the 90 days before ``today``.'''
    oldest = today - timedelta(days=max(WINDOWS))
    keys = _dated_keys(await list_keys(bucket_name, DAILY_PREFIX), DAILY_PREFIX)
    days: dict[date, DayCounts] = {}
    for day in sorted(keys):
        if oldest <= day < today:
            _, days[day] = _parse_daily(await read_lines(bucket_name, keys[day][0], tmp_dir))
    return days


def _window_totals(days: dict[date, DayCounts], start: date, end: date) -> dict[str, Counter]:
    '''Per exit, outcome counts for days in ``[start, end]``.'''
    totals: dict[str, Counter] = defaultdict(Counter)
    for day, counts in days.items():
        if start <= day <= end:
            for (exit_name, outcome), count in counts.items():
                totals[exit_name][outcome] += count
    return totals


def attempts_and_rate(outcomes: Counter) -> tuple[int, float | None]:
    '''Download attempts and the failure rate (None without attempts) for one outcome counter.'''
    attempts = sum(outcomes[outcome] for outcome in ATTEMPT_OUTCOMES)
    failures = sum(outcomes[outcome] for outcome in FAILURE_OUTCOMES)
    return attempts, (failures / attempts if attempts else None)


def build_rows(days: dict[date, DayCounts], today: date, group=None, key: str = 'exit') -> list[dict]:
    '''
    One row per exit seen in the last 90 days, matching ``CSV_COLUMNS``; worst 7-day rate first.
    With ``group`` (e.g. ``city_of``) the exits are folded into that grouping first and the first
    column is named ``key``.
    '''
    if group is not None:
        days = _regroup(days, group)
    yesterday = today - timedelta(days=1)
    windows = {n: _window_totals(days, today - timedelta(days=n), yesterday) for n in WINDOWS}
    previous = _window_totals(days, today - timedelta(days=14), today - timedelta(days=8))
    rows = []
    for exit_name in sorted(windows[max(WINDOWS)]):
        row: dict = {key: exit_name}
        for n in WINDOWS:
            attempts, rate = attempts_and_rate(windows[n].get(exit_name, Counter()))
            row[f'attempts_{n}d'] = attempts
            row[f'failure_rate_{n}d'] = rate
        row['failure_rate_prev_7d'] = attempts_and_rate(previous.get(exit_name, Counter()))[1]
        row['probe_failed_7d'] = windows[7].get(exit_name, Counter())[OUTCOME_PROBE_FAILED]
        rows.append(row)
    rows.sort(key=lambda r: (r['failure_rate_7d'] is None, -(r['failure_rate_7d'] or 0), r[key]))
    return rows


def _fmt_rate(rate: float | None) -> str:
    return '' if rate is None else f'{rate:.4f}'


def csv_text(rows: list[dict], key: str = 'exit') -> str:
    '''The report as CSV, one row per exit (or per ``key`` group).'''
    formatted = [{**row, **{col: _fmt_rate(row[col]) for col in row if col.startswith('failure_rate')}}
                 for row in rows]
    buffer = io.StringIO(newline='')
    writer = csv.DictWriter(buffer, fieldnames=(key, *CSV_COLUMNS[1:]), lineterminator='\n')
    writer.writeheader()
    writer.writerows(formatted)
    return buffer.getvalue()


def _pct(rate: float | None) -> str:
    return 'n/a' if rate is None else f'{rate * 100:.0f}%'


def _over_threshold(rows: list[dict], key: str, threshold: float, min_attempts: int,
                    detail=None) -> list[str]:
    '''Lines for rows over the threshold; ``detail(row)`` may add indented lines under each.'''
    lines = []
    for r in rows:
        if (r['failure_rate_7d'] is not None and r['attempts_7d'] >= min_attempts
                and r['failure_rate_7d'] > threshold):
            lines.append(f'- `{r[key]}` {_pct(r["failure_rate_7d"])} of {r["attempts_7d"]} '
                         f'(prev 7d {_pct(r["failure_rate_prev_7d"])})')
            if detail:
                lines.extend(detail(r))
    return lines


def _exits_in_city(exit_rows: list[dict]):
    '''A ``detail`` callback listing a flagged city's worst exits, so one bad server stands out from a bad city.'''
    def detail(city_row: dict) -> list[str]:
        members = [r for r in exit_rows if city_of(r['exit']) == city_row['city'] and r['attempts_7d']]
        return [f'  - `{r["exit"]}` {_pct(r["failure_rate_7d"])} of {r["attempts_7d"]}'
                for r in members[:CITY_EXITS_SHOWN]]
    return detail


def _highest(rows: list[dict], key: str) -> list[str]:
    ranked = [r for r in rows if r['attempts_7d'] >= MIN_ATTEMPTS_RANKED][:WORST_SHOWN]
    return [f'- `{r[key]}` {_pct(r["failure_rate_7d"])} of {r["attempts_7d"]}, '
            f'30d {_pct(r["failure_rate_30d"])}, probe failures {r["probe_failed_7d"]}' for r in ranked]


def build_summary(rows: list[dict], city_rows: list[dict], today: date, first_day: date | None,
                  threshold: float, min_attempts: int) -> str:
    '''
    The Discord message: exits and cities over the threshold, the highest rates of each, and how many
    exits saw no traffic (routine in a big pool, so a count rather than a list).  ``city_rows`` are the same exits folded by ``city_of``.
    '''
    through = today - timedelta(days=1)
    if not rows:
        return (f'**Egress report through {through}**\nNo download outcomes recorded in the last '
                f'{max(WINDOWS)} days. If the downloaders are running, check the stats writer.')
    lines = [f'**Egress report through {through}** ({len(rows)} exits in {len(city_rows)} cities, '
             f'data since {first_day})']
    for label, plural, group_rows, key in (('exit', 'Exits', rows, 'exit'),
                                           ('city', 'Cities', city_rows, 'city')):
        over = _over_threshold(group_rows, key, threshold, min_attempts,
                               _exits_in_city(rows) if key == 'city' else None)
        if over:
            lines.append(f'{plural} over {_pct(threshold)} failures in 7d '
                         f'(at least {min_attempts} attempts):')
            lines.extend(over)
        else:
            lines.append(f'No {label} over {_pct(threshold)} failures in 7d with at least '
                         f'{min_attempts} attempts.')
    for label, group_rows, key in (('cities', city_rows, 'city'), ('exits', rows, 'exit')):
        highest = _highest(group_rows, key)
        if highest:
            lines.append(f'Highest 7d failure rates, {label} (at least {MIN_ATTEMPTS_RANKED} attempts):')
            lines.extend(highest)
    idle = sum(1 for r in rows if not r['attempts_7d'])
    lines.append(f'{idle} of {len(rows)} exits had no attempts in 7d.')
    return '\n'.join(lines)[:DISCORD_CONTENT_LIMIT]


async def post_report(webhook_url: str, content: str, files: list[tuple[str, str]]) -> None:
    '''Post the summary with each ``(filename, csv body)`` attached.  Raises when Discord says no.'''
    form = aiohttp.FormData()
    form.add_field('payload_json', json.dumps({'content': content, 'allowed_mentions': {'parse': []}}),
                   content_type='application/json')
    for index, (filename, csv_body) in enumerate(files):
        form.add_field(f'files[{index}]', csv_body.encode('utf-8'), filename=filename,
                       content_type='text/csv')
    async with aiohttp.ClientSession() as session:
        async with session.post(webhook_url, data=form) as response:
            if response.status >= 300:
                body = (await response.text())[:200]
                raise DiscordBotException(f'Egress report webhook returned {response.status}: {body}')


async def run_report(bucket_name: str, webhook_url: str, threshold: float = DEFAULT_FAILURE_THRESHOLD,
                     min_attempts: int = DEFAULT_MIN_ATTEMPTS, today: date | None = None) -> None:
    '''Roll up finished days, write ``reports/<today>.csv`` (per exit) and ``reports/<today>-cities.csv``,
    and post the summary with both attached.'''
    today = today or datetime.now(timezone.utc).date()
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        await rollup_finished_days(bucket_name, today, tmp_dir)
        days = await load_daily(bucket_name, today, tmp_dir)
        rows = build_rows(days, today)
        city_rows = build_rows(days, today, group=city_of, key='city')
        exit_csv, city_csv = csv_text(rows), csv_text(city_rows, key='city')
        await upload_text(bucket_name, f'{REPORTS_PREFIX}/{today.isoformat()}.csv', exit_csv, tmp_dir)
        await upload_text(bucket_name, f'{REPORTS_PREFIX}/{today.isoformat()}-cities.csv', city_csv, tmp_dir)
    summary = build_summary(rows, city_rows, today, min(days) if days else None, threshold, min_attempts)
    await post_report(webhook_url, summary, [(f'egress-report-{today.isoformat()}.csv', exit_csv),
                                             (f'egress-report-cities-{today.isoformat()}.csv', city_csv)])
    logger.info('egress report :: posted %d exits in %d cities through %s', len(rows), len(city_rows),
                today - timedelta(days=1))
