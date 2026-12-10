'''
Sweep for automatic exit ejection (tnoff/discord-bot#1038).

Run every few minutes (``discord-downloader CONFIG --egress-sweep``), this reads the most recent
outcomes the downloaders keep in Redis (``egress_recent``) and decides which exits to take out of
rotation.  It judges by *attempts*, never by time: the bot sits idle for days and is busy for an
afternoon, so "the last six hours" is empty most of the time and one session otherwise.  Each exit is
judged on its last ``exit_attempts`` attempts, each city on its last ``city_min_attempts`` and the pool
on its last ``pool_attempts``; an idle bot leaves the evidence, and so the verdict, unchanged.  An
ejection clears the evidence it was based on (see ``egress_ejection``), so an exit that comes back
has to earn a new verdict from new attempts.

It records the decision, as ``sweeps/<date>/<hhmmss>.json``, and logs it.  By default that is all it
does: a dry run, to see from real traffic whether the thresholds are sane (how many exits qualify, how
often the same ones come back, whether a pool-wide YouTube flagging trips them).  ``enforce`` lists the
kinds to really eject (``dead``, ``flagged``, ``cities``); the ejection itself is in ``egress_ejection``.

Three things qualify:

- a ``dead`` exit: no successes in its recent attempts and at least ``dead_min_signals`` of
  ``network_unreachable`` outcomes or failed probes.
- a ``flagged`` exit: at least ``flagged_min_attempts`` recent attempts, a failure rate of
  ``flagged_min_rate`` or more, and at least ``flagged_margin`` worse than the pool as a whole.
- a ``flagged`` city (``us-dal``): the same test on the city's pooled outcomes, with
  ``city_min_attempts`` and ``city_min_rate``.  A rotating pool of ~200 exits leaves each exit
  about one attempt, so per-exit evidence rarely accumulates; Mullvad's flagging also tends to
  follow a datacenter.  Ejecting a city means all of its exits in the pool.

Nothing qualifies while the pool as a whole is failing at ``pool_failing_rate`` or worse (YouTube
or the VPN is down, not the exits), and at most ``max_ejected_fraction`` of the pool's exits are
ever chosen: dead exits first, then flagged cities, then flagged exits outside those cities, each
worst first.  A city whose exits would not fit in what is left is counted in ``over_cap``, not
partly ejected.  Exits still serving an earlier ejection count against that cap, so sweeps every
15 minutes cannot keep ejecting until the pool is empty.
'''

import json
import logging
import math
import tempfile
from collections import Counter
from dataclasses import dataclass, field, fields
from datetime import datetime, timezone
from pathlib import Path

from discord_core.exceptions import DiscordBotException

from discord_downloader.utils.egress_ejection import (
    ENFORCE_KINDS, KIND_DEAD, KIND_FLAGGED, currently_ejected, enforce, readmit,
)
from discord_downloader.utils.egress_recent import (
    CITY_PREFIX, EXIT_PREFIX, POOL_KEY, PROBE_PREFIX, read_outcomes,
)
from discord_downloader.utils.egress_report import attempts_and_rate, city_of, upload_text
from discord_downloader.utils.egress_stats import (
    OUTCOME_NETWORK_UNREACHABLE, OUTCOME_PROBE_FAILED, OUTCOME_SUCCESS,
)

logger = logging.getLogger(__name__)

SWEEPS_PREFIX = 'sweeps'
REASON_DEAD = KIND_DEAD
REASON_FLAGGED = KIND_FLAGGED


@dataclass(frozen=True)
class SweepConfig:
    '''Thresholds, from ``music.download.egress_ejection``.  See the module docstring.'''
    exit_attempts: int = 10
    pool_attempts: int = 100
    dead_min_signals: int = 3
    flagged_min_attempts: int = 5
    flagged_min_rate: float = 0.8
    flagged_margin: float = 0.3
    city_min_attempts: int = 10
    city_min_rate: float = 0.7
    pool_failing_rate: float = 0.5
    max_ejected_fraction: float = 0.25
    enforce: tuple = ()

    @classmethod
    def from_dict(cls, raw: dict) -> 'SweepConfig':
        '''Build from config; unknown keys and a non-positive attempt window fail loudly.'''
        known = {f.name for f in fields(cls)}
        unknown = sorted(set(raw) - known)
        if unknown:
            raise DiscordBotException(f'Unknown music.download.egress_ejection keys: {", ".join(unknown)}')
        raw = {**raw, 'enforce': tuple(raw.get('enforce') or ())}
        bad = sorted(set(raw['enforce']) - set(ENFORCE_KINDS))
        if bad:
            raise DiscordBotException(
                f'music.download.egress_ejection.enforce: unknown {", ".join(bad)}; known: {", ".join(ENFORCE_KINDS)}')
        config = cls(**raw)
        for name in ('exit_attempts', 'city_min_attempts', 'pool_attempts'):
            if getattr(config, name) < 1:
                raise DiscordBotException(f'music.download.egress_ejection.{name} must be at least 1')
        return config


@dataclass
class Evidence:
    '''
    What the sweep judges on, each already cut to its attempt window: outcome counts per exit (its
    last ``exit_attempts`` attempts, plus its recent failed probes), per city (its last
    ``city_min_attempts``) and for the pool as a whole (its last ``pool_attempts``).
    '''
    exits: dict[str, Counter] = field(default_factory=dict)
    cities: dict[str, Counter] = field(default_factory=dict)
    pool: Counter = field(default_factory=Counter)


def _rounded(rate: float | None) -> float | None:
    return None if rate is None else round(rate, 4)


def _exit_candidates(counts: dict[str, Counter], pool_rate: float | None, config: SweepConfig) -> list[tuple]:
    '''Dead and flagged exits as sortable ``(kind, severity, exit, reason, attempts, rate, dead_signals)``.'''
    candidates = []
    for name, outcomes in counts.items():
        attempts, rate = attempts_and_rate(outcomes)
        dead_signals = outcomes[OUTCOME_NETWORK_UNREACHABLE] + outcomes[OUTCOME_PROBE_FAILED]
        if not outcomes[OUTCOME_SUCCESS] and dead_signals >= config.dead_min_signals:
            candidates.append((0, -dead_signals, name, REASON_DEAD, attempts, rate, dead_signals))
        elif (rate is not None and attempts >= config.flagged_min_attempts
              and rate >= config.flagged_min_rate and rate >= (pool_rate or 0) + config.flagged_margin):
            candidates.append((2, -rate, name, REASON_FLAGGED, attempts, rate, dead_signals))
    return sorted(candidates)


def _exit_entry(candidate: tuple) -> dict:
    _, _, name, reason, attempts, rate, signals = candidate
    return {'exit': name, 'reason': reason, 'attempts': attempts, 'failure_rate': _rounded(rate),
            'dead_signals': signals}


def _city_candidates(cities: dict[str, Counter], pool_rate: float | None, config: SweepConfig) -> list[tuple]:
    '''Flagged cities as ``(attempts, rate, city)``, worst first, from the cities' recent outcomes.'''
    candidates = []
    for city, outcomes in cities.items():
        attempts, rate = attempts_and_rate(outcomes)
        if (rate is not None and attempts >= config.city_min_attempts and rate >= config.city_min_rate
                and rate >= (pool_rate or 0) + config.flagged_margin):
            candidates.append((rate, attempts, city))
    return [(attempts, rate, city) for rate, attempts, city in sorted(candidates, reverse=True)]


def decide(evidence: Evidence, pool_exits: list[str], config: SweepConfig,
           already_out: frozenset = frozenset()) -> dict:
    '''
    The sweep's verdict for ``evidence`` over the pool's ``pool_exits`` (empty: the exits seen stand
    in): pool figures, whether the pool as a whole is failing, the exits and cities that would be
    ejected, and how many more qualified past the cap.  ``already_out`` are exits still serving an
    earlier ejection: they are not chosen again, and they count against the cap, so repeated sweeps
    cannot keep ejecting until the pool is empty.
    '''
    counts = evidence.exits
    attempts, pool_rate = attempts_and_rate(evidence.pool)
    pool = list(pool_exits) or sorted(counts)
    verdict = {
        'pool_size': len(pool), 'exits_seen': len(counts), 'attempts': attempts,
        'pool_failure_rate': _rounded(pool_rate),
        'pool_wide_failure': pool_rate is not None and pool_rate >= config.pool_failing_rate,
        'would_eject': [], 'would_eject_cities': [], 'over_cap': 0,
    }
    if verdict['pool_wide_failure']:
        return verdict
    budget = max(0, math.floor(config.max_ejected_fraction * len(pool)) - len(already_out.intersection(pool)))
    taken: set[str] = set(already_out)
    exit_candidates = [c for c in _exit_candidates(counts, pool_rate, config) if c[2] not in already_out]
    for candidate in (c for c in exit_candidates if c[0] == 0):
        if budget > 0:
            verdict['would_eject'].append(_exit_entry(candidate))
            taken.add(candidate[2])
            budget -= 1
        else:
            verdict['over_cap'] += 1
    for a, rate, city in _city_candidates(evidence.cities, pool_rate, config):
        members = [name for name in pool if city_of(name) == city and name not in taken]
        if not members:
            continue
        if len(members) <= budget:
            verdict['would_eject_cities'].append({'city': city, 'attempts': a, 'failure_rate': _rounded(rate),
                                                  'exits': members})
            taken.update(members)
            budget -= len(members)
        else:
            verdict['over_cap'] += 1
    for candidate in (c for c in exit_candidates if c[0] == 2 and c[2] not in taken):
        if budget > 0:
            verdict['would_eject'].append(_exit_entry(candidate))
            budget -= 1
        else:
            verdict['over_cap'] += 1
    return verdict


async def _recent(client, prefix: str) -> dict[str, list[str]]:
    '''``{name: outcomes, newest first}`` for every list under ``prefix``.'''
    return {key[len(prefix):]: [outcome for _, outcome in await read_outcomes(client, key)]
            async for key in client.scan_iter(match=f'{prefix}*')}


async def load_evidence(client, config: SweepConfig, pool_exits: list[str] | None = None) -> Evidence:
    '''
    Read the downloaders' recent-outcome lists and cut each to its attempt window.  With ``pool_exits``,
    exits (and cities) outside the pool, such as ones since denylisted, are left out.
    '''
    exit_lists = await _recent(client, EXIT_PREFIX)
    probe_lists = await _recent(client, PROBE_PREFIX)
    city_lists = await _recent(client, CITY_PREFIX)
    pool_list = [outcome for _, outcome in await read_outcomes(client, POOL_KEY)]
    if pool_exits:
        pool_set = set(pool_exits)
        pool_cities = {city_of(name) for name in pool_set}
        exit_lists = {name: outcomes for name, outcomes in exit_lists.items() if name in pool_set}
        probe_lists = {name: outcomes for name, outcomes in probe_lists.items() if name in pool_set}
        city_lists = {city: outcomes for city, outcomes in city_lists.items() if city in pool_cities}
    exits = {name: Counter(exit_lists.get(name, [])[:config.exit_attempts]) for name in exit_lists.keys() | probe_lists.keys()}
    for name, probes in probe_lists.items():
        exits[name][OUTCOME_PROBE_FAILED] = len(probes)
    return Evidence(
        exits=exits,
        cities={city: Counter(outcomes[:config.city_min_attempts]) for city, outcomes in city_lists.items()},
        pool=Counter(pool_list[:config.pool_attempts]))


async def run_sweep(bucket_name: str, config: SweepConfig, redis_client, pool_exits: list[str] | None = None,
                    now: datetime | None = None) -> dict:
    '''
    One sweep: read the recent outcomes from Redis, decide, write ``sweeps/<date>/<hhmmss>.json`` and
    log it.  ``pool_exits`` is the configured exit list; without it the exits seen stand in for the pool.
    Every pass first re-admits exits whose ejection has run its downloads, enforcing or not.  Without
    ``config.enforce`` nothing new is ejected (a dry run); with it, the kinds listed are ejected through the
    same client after the verdict, and the record lists what was ejected and re-admitted.
    Returns the record that was written.
    '''
    now = now or datetime.now(timezone.utc)
    readmitted = await readmit(redis_client, now.timestamp())
    already_out = frozenset(await currently_ejected(redis_client, now.timestamp()))
    evidence = await load_evidence(redis_client, config, pool_exits)
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        verdict = decide(evidence, pool_exits or [], config, already_out)
        ejected = await enforce(redis_client, verdict, config.enforce, now.timestamp()) if config.enforce else []
        record = {'swept_at': now.isoformat(), 'dry_run': not config.enforce,
                  'enforce': list(config.enforce), 'already_out': sorted(already_out), 'readmitted': readmitted,
                  'ejected': ejected,
                  **verdict}
        await upload_text(bucket_name, f'{SWEEPS_PREFIX}/{now:%Y-%m-%d}/{now:%H%M%S}.json',
                          json.dumps(record, sort_keys=True) + '\n', tmp_dir)
    would_eject = len(record['would_eject']) + sum(len(c['exits']) for c in record['would_eject_cities'])
    logger.info('egress sweep :: %s, %d of %d exits would be ejected (%d more candidates over the cap), '
                'pool failure rate %s%s', 'dry run' if record['dry_run'] else 'enforcing ' + ','.join(config.enforce),
                would_eject, record['pool_size'],
                record['over_cap'], record['pool_failure_rate'],
                ', pool-wide failure so nothing qualifies' if record['pool_wide_failure'] else '')
    for item in record['would_eject_cities']:
        logger.info('egress sweep :: would eject city %s (%d exits, %d attempts, failure rate %s)',
                    item['city'], len(item['exits']), item['attempts'], item['failure_rate'])
    for item in record['would_eject']:
        logger.info('egress sweep :: would eject %s (%s, %d attempts, failure rate %s, %d dead signals)',
                    item['exit'], item['reason'], item['attempts'], item['failure_rate'], item['dead_signals'])
    if readmitted:
        logger.info('egress sweep :: re-admitted %d exit(s): %s', len(readmitted), ', '.join(readmitted))
    for item in record['ejected']:
        logger.info('egress sweep :: EJECTED %s for %d downloads (%s, strike %d)',
                    item['exit'], item['cooldown_downloads'], item['reason'], item['strikes'])
    return record
