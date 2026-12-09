'''
Enforcement half of automatic exit ejection (tnoff/discord-bot#1038).

The sweep (``egress_sweep``) decides which exits to take out of rotation; this module does it.  An
ejected exit is not a new kind of state for the downloaders to learn about: every downloader
already refuses to lease an exit whose per-exit YouTube window key
(``discord_bot:download:youtube_wait_until:<exit>``) exists in Redis, across pods, and the pool's
"soonest free exit" gate reads the same key.  Ejecting an exit therefore means writing that key
with a long TTL, and re-admitting it means letting the TTL run out.  Nothing in the downloader
changes, and there is no per-pod copy to keep fresh.

``egress:ejected`` (a hash, exit -> JSON) is bookkeeping for the sweep and for humans: when the
exit comes back, how many times it has been ejected, and why.  Each ejection that follows a
recent one escalates (1h, 6h, then 24h); a strike is forgotten once the exit has been back
for ``STRIKE_DECAY_SECONDS``.  An ejection also clears the exit's (or city's) recent outcomes, so
an exit that comes back is judged on what it does next and not re-flagged on the failures that put
it out.

Ejection is off unless ``music.download.egress_ejection.enforce`` lists what to enforce, so the
sweep stays a dry run until that is set (the kill switch is emptying the list; keys already
written expire on their own, or delete them by hand).
'''
import json

from discord_downloader.utils.egress_recent import clear
from discord_downloader.workers.redis_download_worker import youtube_wait_until_key

EJECTED_KEY = 'discord_bot:download:egress_ejected'

KIND_DEAD = 'dead'
KIND_FLAGGED = 'flagged'
KIND_CITIES = 'cities'
ENFORCE_KINDS = (KIND_DEAD, KIND_FLAGGED, KIND_CITIES)

COOLDOWNS_SECONDS = (3600, 6 * 3600, 24 * 3600)
STRIKE_DECAY_SECONDS = 7 * 24 * 3600


async def currently_ejected(client, now: float) -> dict[str, dict]:
    '''Exits whose ejection has not run out yet, ``{exit: record}``.'''
    records = {name: json.loads(raw) for name, raw in (await client.hgetall(EJECTED_KEY)).items()}
    return {name: record for name, record in records.items() if record['until'] > now}


async def eject(client, exit_name: str, reason: str, now: float) -> dict:
    '''
    Take ``exit_name`` out of rotation for its next cooldown and return the record written.

    The cooldown escalates when the exit's previous ejection ended less than
    ``STRIKE_DECAY_SECONDS`` ago.  A longer window already on the exit (a backoff) is left alone.
    '''
    raw = await client.hget(EJECTED_KEY, exit_name)
    prior = json.loads(raw) if raw else None
    strikes = prior['strikes'] + 1 if prior and now - prior['until'] < STRIKE_DECAY_SECONDS else 1
    cooldown = COOLDOWNS_SECONDS[min(strikes, len(COOLDOWNS_SECONDS)) - 1]
    until = now + cooldown
    wait_key = youtube_wait_until_key(exit_name)
    if until > float(await client.get(wait_key) or 0):
        await client.set(wait_key, str(until), ex=cooldown + 1)
    record = {'reason': reason, 'strikes': strikes, 'cooldown_seconds': cooldown, 'until': until}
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
