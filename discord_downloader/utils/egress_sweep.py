'''
Dry-run sweep for automatic exit ejection (tnoff/discord-bot#1038).

Run every few minutes (``discord-downloader CONFIG --egress-sweep``), this looks at the last few
hours of per-exit outcomes in the stats bucket and decides which exits *would* be taken out of
rotation.  It only records the decision, as ``sweeps/<date>/<hhmmss>.json``, and logs it: nothing
is ejected yet.  The point is to see, from real traffic, whether the thresholds are sane (how many
exits qualify, how often the same ones come back, whether a pool-wide YouTube flagging trips them)
before anything is allowed to change what the downloaders do.

Two kinds of exit qualify:

- ``dead``: no successes in the window and at least ``dead_min_signals`` of ``network_unreachable``
  outcomes or failed probes.
- ``flagged``: at least ``flagged_min_attempts`` attempts, a failure rate of ``flagged_min_rate``
  or more, and at least ``flagged_margin`` worse than the pool as a whole.

Nothing qualifies while the pool as a whole is failing at ``pool_failing_rate`` or worse (YouTube
or the VPN is down, not the exits), and at most ``max_ejected_fraction`` of the pool is ever
chosen, worst first.

The window is capped at 6 hours because the daily report deletes yesterday's raw stats objects
at 06:00 UTC, so a longer window would silently lose data late in the morning.
'''
import json
import logging
import math
import re
import tempfile
from collections import Counter, defaultdict
from dataclasses import dataclass, fields
from datetime import datetime, timedelta, timezone
from pathlib import Path

from discord_core.exceptions import DiscordBotException

from discord_downloader.utils.egress_report import (
    FAILURE_OUTCOMES, attempts_and_rate, list_keys, read_lines, upload_text,
)
from discord_downloader.utils.egress_stats import (
    KEY_PREFIX, OUTCOME_NETWORK_UNREACHABLE, OUTCOME_PROBE_FAILED, OUTCOME_SUCCESS,
)

logger = logging.getLogger(__name__)

SWEEPS_PREFIX = 'sweeps'
MAX_WINDOW_HOURS = 6
REASON_DEAD = 'dead'
REASON_FLAGGED = 'flagged'

# egress-stats/<yyyy-mm-dd>/<instance>-<hhmmss>.jsonl: the flush time is the end of the object's window.
_KEY_TIME = re.compile(rf'^{KEY_PREFIX}/(\d{{4}}-\d{{2}}-\d{{2}})/.*-(\d{{6}})\.jsonl$')


@dataclass(frozen=True)
class SweepConfig:
    '''Thresholds, from ``music.download.egress_ejection``.  See the module docstring.'''
    window_hours: float = 6
    dead_min_signals: int = 3
    flagged_min_attempts: int = 5
    flagged_min_rate: float = 0.8
    flagged_margin: float = 0.3
    pool_failing_rate: float = 0.5
    max_ejected_fraction: float = 0.25

    @classmethod
    def from_dict(cls, raw: dict) -> 'SweepConfig':
        '''Build from config; unknown keys and an out-of-range window fail loudly.'''
        known = {f.name for f in fields(cls)}
        unknown = sorted(set(raw) - known)
        if unknown:
            raise DiscordBotException(f'Unknown music.download.egress_ejection keys: {", ".join(unknown)}')
        config = cls(**raw)
        if not 0 < config.window_hours <= MAX_WINDOW_HOURS:
            raise DiscordBotException(
                f'music.download.egress_ejection.window_hours must be in (0, {MAX_WINDOW_HOURS}]')
        return config


def _flush_time(key: str) -> datetime | None:
    match = _KEY_TIME.match(key)
    if not match:
        return None
    return datetime.strptime(f'{match.group(1)} {match.group(2)}', '%Y-%m-%d %H%M%S').replace(
        tzinfo=timezone.utc)


def decide(counts: dict[str, Counter], pool_size: int, config: SweepConfig) -> dict:
    '''
    The sweep's verdict for ``counts`` (``{exit: Counter(outcome -> n)}``) over a pool of
    ``pool_size`` exits: pool figures, whether the pool as a whole is failing, and the exits
    that would be ejected (worst first, capped), with how many more qualified past the cap.
    '''
    per_exit = {name: attempts_and_rate(outcomes) for name, outcomes in counts.items()}
    attempts = sum(a for a, _ in per_exit.values())
    failures = sum(outcomes[outcome] for outcomes in counts.values() for outcome in FAILURE_OUTCOMES)
    pool_rate = failures / attempts if attempts else None
    verdict = {
        'pool_size': pool_size, 'exits_seen': len(counts), 'attempts': attempts,
        'pool_failure_rate': None if pool_rate is None else round(pool_rate, 4),
        'pool_wide_failure': pool_rate is not None and pool_rate >= config.pool_failing_rate,
        'would_eject': [], 'over_cap': 0,
    }
    if verdict['pool_wide_failure']:
        return verdict
    candidates = []
    for name, outcomes in counts.items():
        exit_attempts, rate = per_exit[name]
        dead_signals = outcomes[OUTCOME_NETWORK_UNREACHABLE] + outcomes[OUTCOME_PROBE_FAILED]
        if not outcomes[OUTCOME_SUCCESS] and dead_signals >= config.dead_min_signals:
            candidates.append((0, -dead_signals, name, REASON_DEAD, exit_attempts, rate, dead_signals))
        elif (rate is not None and exit_attempts >= config.flagged_min_attempts
              and rate >= config.flagged_min_rate and rate >= (pool_rate or 0) + config.flagged_margin):
            candidates.append((1, -rate, name, REASON_FLAGGED, exit_attempts, rate, dead_signals))
    candidates.sort()
    cap = math.floor(config.max_ejected_fraction * pool_size)
    verdict['over_cap'] = max(0, len(candidates) - cap)
    verdict['would_eject'] = [
        {'exit': name, 'reason': reason, 'attempts': a, 'failure_rate': None if rate is None else round(rate, 4),
         'dead_signals': signals}
        for _, _, name, reason, a, rate, signals in candidates[:cap]]
    return verdict


async def load_window(bucket_name: str, start: datetime, tmp_dir: Path) -> dict[str, Counter]:
    '''Per-exit outcome counts from the raw stats objects flushed at or after ``start``.'''
    counts: dict[str, Counter] = defaultdict(Counter)
    for key in await list_keys(bucket_name, KEY_PREFIX):
        flushed = _flush_time(key)
        if flushed is None or flushed < start:
            continue
        for line in await read_lines(bucket_name, key, tmp_dir):
            counts[line['exit']][line['outcome']] += line['count']
    return counts


async def run_sweep(bucket_name: str, config: SweepConfig, pool_size: int = 0,
                    now: datetime | None = None) -> dict:
    '''
    One dry-run sweep: read the window, decide, write ``sweeps/<date>/<hhmmss>.json`` and log it.
    ``pool_size`` is the configured exit count; 0 means use the number of exits seen.
    Returns the record that was written.
    '''
    now = now or datetime.now(timezone.utc)
    start = now - timedelta(hours=config.window_hours)
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        counts = await load_window(bucket_name, start, tmp_dir)
        record = {'swept_at': now.isoformat(), 'window_start': start.isoformat(), 'dry_run': True,
                  **decide(counts, pool_size or len(counts), config)}
        await upload_text(bucket_name, f'{SWEEPS_PREFIX}/{now:%Y-%m-%d}/{now:%H%M%S}.json',
                          json.dumps(record, sort_keys=True) + '\n', tmp_dir)
    logger.info('egress sweep :: dry run, %d of %d exits would be ejected (%d more over the cap), '
                'pool failure rate %s%s', len(record['would_eject']), record['pool_size'],
                record['over_cap'], record['pool_failure_rate'],
                ', pool-wide failure so nothing qualifies' if record['pool_wide_failure'] else '')
    for item in record['would_eject']:
        logger.info('egress sweep :: would eject %s (%s, %d attempts, failure rate %s, %d dead signals)',
                    item['exit'], item['reason'], item['attempts'], item['failure_rate'], item['dead_signals'])
    return record
