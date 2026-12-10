'''
Enforcement half of automatic exit ejection (tnoff/discord-bot#1038).

The sweep (``egress_sweep``) decides which exits to take out of rotation; this module does it.  An
ejected exit is not a new kind of state for the downloaders to learn about: every downloader
already refuses to lease an exit whose per-exit YouTube window key
(``discord_bot:download:youtube_wait_until:<exit>``) exists in Redis, across pods, and the pool's
"soonest free exit" gate reads the same key.  Ejecting an exit therefore means writing that key,
and re-admitting it means deleting it.  Nothing in the downloader changes, and there is no per-pod
copy to keep fresh.

An ejection is measured in *downloads*, not time (the bot is used in bursts, so hours mean nothing
to it): the exit is out for the next ``COOLDOWN_DOWNLOADS`` download attempts counted pool-wide
(``egress_recent.attempts_total``), 100, then 300, then 1000 on repeat ejections.  The wait key
only carries a long safety TTL (``SAFETY_TTL_SECONDS``) so a dead sweep cannot strand an exit; the
real release is ``readmit``, which the sweep runs every pass and which deletes the key once the
count is reached.  An idle bot never moves the count, so it never spends an ejection.

``egress:ejected`` (a hash, exit -> JSON) is the bookkeeping: the counter value when the exit went
out and when it is due back, how many times it has been ejected, and why.  A repeat ejection
escalates; a strike is forgotten once ``STRIKE_DECAY_ATTEMPTS`` downloads have passed since the exit was
due back.  An ejection also clears the exit's (or city's) recent outcomes, so an exit that comes
back is judged on what it does next and not re-flagged on the failures that put it out.

Records written before ejections were counted in downloads carry only ``until`` (a time) and are
honoured on that basis.

Ejection is off unless ``music.download.egress_ejection.enforce`` lists what to enforce, so the
sweep stays a dry run until that is set (the kill switch is emptying the list; ejections already
written still run their course and are still re-admitted, or delete the keys by hand).
'''
import json

from discord_downloader.utils.egress_recent import attempts_total, clear
from discord_downloader.workers.redis_download_worker import youtube_wait_until_key

EJECTED_KEY = 'discord_bot:download:egress_ejected'

KIND_DEAD = 'dead'
KIND_FLAGGED = 'flagged'
KIND_CITIES = 'cities'
ENFORCE_KINDS = (KIND_DEAD, KIND_FLAGGED, KIND_CITIES)

# How many downloads (pool-wide attempts) an exit sits out, by strike: about one playlist round, three, ten.
COOLDOWN_DOWNLOADS = (100, 300, 1000)
# Strikes are forgotten once this many downloads have passed since the exit was due back.
STRIKE_DECAY_ATTEMPTS = 2000
# Backstop only: the wait key's lifetime if the sweep never re-admits (a time bound on a count-based
# ejection, so it is long: a bot used once a day must not see an exit come back half-rested).
SAFETY_TTL_SECONDS = 7 * 24 * 3600
# Legacy records (time-based) forget a strike after this long.
LEGACY_STRIKE_DECAY_SECONDS = 7 * 24 * 3600


def _released(record: dict, total: int, now: float) -> bool:
    '''
    True when the record's ejection is over: its downloads were served, the counter went backwards
    (Redis was flushed, so the due count means nothing), or the safety window ran out.  Records from
    before counted ejections only have ``until``.
    '''
    if 'until_count' not in record:
        return record['until'] <= now
    return total >= record['until_count'] or total < record['counted_from'] or record['until'] <= now


async def _records(client) -> dict[str, dict]:
    return {name: json.loads(raw) for name, raw in (await client.hgetall(EJECTED_KEY)).items()}


async def currently_ejected(client, now: float) -> dict[str, dict]:
    '''Exits whose ejection has not run out yet, ``{exit: record}``.'''
    total = await attempts_total(client)
    return {name: record for name, record in (await _records(client)).items()
            if not _released(record, total, now)}


async def readmit(client, now: float) -> list[str]:
    '''
    Bring back the exits whose ejection is over by deleting their wait key, and return their names.

    Only the key this module wrote is deleted: if something else has since pushed the exit's window
    further out (a YouTube backoff), that longer window is left alone.  The hash entry stays, since
    it holds the strikes.  Safe to run any number of times.
    '''
    total = await attempts_total(client)
    back = []
    for name, record in (await _records(client)).items():
        if not _released(record, total, now):
            continue
        key = youtube_wait_until_key(name)
        current = await client.get(key)
        if current is not None and float(current) == record['until']:
            await client.delete(key)
            back.append(name)
    return back


def _next_strike(prior: dict | None, total: int, now: float) -> int:
    '''The strike count for an ejection happening now, given the exit's previous record.'''
    if not prior:
        return 1
    if 'until_count' not in prior:
        return prior['strikes'] + 1 if now - prior['until'] < LEGACY_STRIKE_DECAY_SECONDS else 1
    if total < prior['counted_from']:
        return 1
    return prior['strikes'] + 1 if total - prior['until_count'] < STRIKE_DECAY_ATTEMPTS else 1


async def eject(client, exit_name: str, reason: str, now: float) -> dict:
    '''
    Take ``exit_name`` out of rotation for its next cooldown and return the record written.

    The cooldown, in downloads, escalates when the exit's previous ejection ended fewer than
    ``STRIKE_DECAY_ATTEMPTS`` downloads ago.  A longer window already on the exit (a backoff) is left
    alone.
    '''
    raw = await client.hget(EJECTED_KEY, exit_name)
    total = await attempts_total(client)
    strikes = _next_strike(json.loads(raw) if raw else None, total, now)
    downloads = COOLDOWN_DOWNLOADS[min(strikes, len(COOLDOWN_DOWNLOADS)) - 1]
    until = now + SAFETY_TTL_SECONDS
    wait_key = youtube_wait_until_key(exit_name)
    if until > float(await client.get(wait_key) or 0):
        await client.set(wait_key, str(until), ex=SAFETY_TTL_SECONDS + 1)
    record = {'reason': reason, 'strikes': strikes, 'cooldown_downloads': downloads, 'counted_from': total,
              'until_count': total + downloads, 'until': until}
    await client.hset(EJECTED_KEY, exit_name, json.dumps(record))
    return {'exit': exit_name, **record}


async def enforce(client, verdict: dict, kinds: tuple, now: float) -> list[dict]:
    '''
    Eject what ``verdict`` (from ``egress_sweep.decide``) chose, limited to the ``kinds`` enabled:
    dead exits, flagged exits, whole flagged cities.  Returns the records written.

    The evidence an ejection was based on is cleared with it (the exit's attempts and probes, and a
    city's pooled attempts), so the exit is judged afresh on what it does after it comes back, not
    re-flagged on the failures that put it out.
    '''
    targets = [(item['exit'], item['reason']) for item in verdict['would_eject'] if item['reason'] in kinds]
    cities = []
    if KIND_CITIES in kinds:
        targets += [(name, f'city {city["city"]}') for city in verdict['would_eject_cities']
                    for name in city['exits']]
        cities = [city['city'] for city in verdict['would_eject_cities']]
    records = [await eject(client, name, reason, now) for name, reason in targets]
    await clear(client, exits=[name for name, _ in targets], cities=cities)
    return records
