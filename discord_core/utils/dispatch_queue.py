'''
Redis-backed work queue for MessageDispatcher in HTTP multi-pod mode.

Every guild has a queue of its own, a *lane*, shared across all dispatcher pods. A lane is served by one
worker at a time, so Discord sees one request in flight per guild however many workers and pods run, and
a slow or retrying guild holds up only itself.

Keys, for shard ``s`` and lane ``g`` (the guild id, or ``0`` for an item that names none), all under
``discord_bot:dispatch:``:

- ``lane:{s}:{g}``: the lane's work items, a sorted set. Score is ``priority * 10^12 + unix_ms``, so a lane
  serves its most urgent item first and the oldest first within a priority.
- ``ready:{s}``: the lanes with work and no worker, a sorted set scored by the lane's most urgent item, so
  the guild with the most urgent work is served next. A lane is in it only while nobody is serving it:
  popping a lane from here *is* the claim, and nothing else will serve that lane until it is put back.
- ``serving:{s}:{g}``: set while a worker holds the lane, to the *hold token* the take returned. It expires,
  so a worker that dies does not hold the lane forever, and a live one keeps it alive (``serving()``).
  Refreshing and releasing compare the token first, so a worker whose hold lapsed (a long stall, a Redis
  blip) cannot extend or delete the hold of whoever took the lane after it.
- ``inflight:{s}:{g}``: the item a worker has taken from the lane and not finished: its member, score and payload.
  A take is not destructive: if the worker is killed, its hold expires and ``recover()`` puts the item back, so a
  hard kill costs a repeat (at-least-once) rather than the item. The release deletes it. ``deliveries:{member}``
  counts the takes of an item that never finished, so one that kills its worker is dropped after
  ``_MAX_DELIVERIES`` instead of being retried for ever; ``poison:{s}`` lists the members dropped that way.
- ``executing:{bundle_key}``: the per-bundle execution lock, set to a token of its own and released the same way.
- ``tombstone:{bundle_key}`` and ``bundle_guild:{bundle_key}``: notes any pod can read (below).
- ``payload:{member}``, ``result:{request_id}``: as before.
- ``queue:{s}``: the one queue every guild used to share. Nothing is added to it any more; ``recover()``
  moves what a pod from before the change left in it.
'''
import asyncio
import contextlib
from contextvars import Context, ContextVar
import hashlib
import json
import logging
import time
import uuid

import redis.asyncio as aioredis

from discord_core.interfaces.dispatch_protocols import QueueStats

logger = logging.getLogger(__name__)

_PREFIX = 'discord_bot:dispatch'


def dispatch_request_id(params: dict) -> str:
    '''Stable SHA-256 hex digest of *params* — same params always yield the same ID.'''
    canonical = json.dumps(params, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


def lane_for(payload: dict) -> str:
    '''
    The lane a work item belongs to: its guild, or ``0`` for an item that does not name one.

    An item names its guild as ``guild_id``, or as ``params.guild_id`` for a guild-roles call.
    '''
    guild_id = payload.get('guild_id')
    if guild_id is None:
        guild_id = (payload.get('params') or {}).get('guild_id')
    return '0' if guild_id is None else str(int(guild_id))


_PAYLOAD_TTL = 86400  # 1 day — fallback expiry for orphaned payloads
_RESULT_TTL = 86400   # 1 day — fallback expiry for orphaned fetch results
_LOCK_TTL = 30        # seconds — execution lock for mutable bundle updates
_SERVING_TTL = 60     # seconds — how long a lane stays held after its worker stops refreshing it
_SERVING_REFRESH = 15  # seconds between refreshes while a worker holds a lane
_MAX_DELIVERIES = 3  # takes of one item that never finished, before it is dropped as one that kills its worker
_POISON_KEEP = 100  # members remembered in ``poison:{s}`` until recover() reports them
_TOMBSTONE_TTL = 300  # seconds — how long a removed bundle's key refuses a trailing update
_BUNDLE_GUILD_TTL = 3600  # seconds — how long the guild a bundle was last updated for is remembered
_MIGRATE_BATCH = 100
_SCAN_COUNT = 500
# Items of one guild's queue read to find the oldest wait: a guild with more than this waiting is far past
# what the age says, and reading all of a long backlog every poll would cost more than it tells.
_AGE_SAMPLE = 500

# Add an item to its lane, and the lane to ``ready`` unless a worker is serving it (that worker puts it back
# when it finishes). One step, so a lane with work is never left out of ``ready`` with nobody serving it.
# KEYS: payload, lane, ready, serving.  ARGV: member, payload json, payload ttl, score, unique, overwrite, lane.
_ENQUEUE = '''
if ARGV[6] == '1' then
    redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
else
    redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3], 'NX')
end
if ARGV[5] == '1' then
    redis.call('ZADD', KEYS[2], 'NX', ARGV[4], ARGV[1])
else
    redis.call('ZADD', KEYS[2], ARGV[4], ARGV[1])
end
if redis.call('EXISTS', KEYS[4]) == 0 then
    local head = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
    redis.call('ZADD', KEYS[3], head[2], ARGV[7])
end
return 1
'''

# Put the item a worker took and never finished back in its lane, unless it has already been taken
# ``_MAX_DELIVERIES`` times without finishing (then it is dropped and noted in the poison list). The payload and
# the lane entry are only added, never overwritten, so a newer update of the same member keeps its place.
# Returns 1 if put back, -1 if dropped, 0 if nothing was in flight.
_STRANDED = '''
local function requeue_stranded(inflight, lane, payload_prefix, ttl, deliveries_prefix, max, poison, keep)
    local member = redis.call('HGET', inflight, 'member')
    if not member then
        return 0
    end
    local payload = redis.call('HGET', inflight, 'payload')
    local score = redis.call('HGET', inflight, 'score')
    redis.call('DEL', inflight)
    if tonumber(redis.call('GET', deliveries_prefix .. member) or '0') >= tonumber(max) then
        redis.call('DEL', deliveries_prefix .. member)
        redis.call('LPUSH', poison, member)
        redis.call('LTRIM', poison, 0, keep - 1)
        redis.call('EXPIRE', poison, ttl)
        return -1
    end
    redis.call('SET', payload_prefix .. member, payload, 'EX', ttl, 'NX')
    redis.call('ZADD', lane, 'NX', score, member)
    return 1
end
'''

# Take the lane's most urgent item and mark the lane as served, in one step. The item is also recorded as in
# flight, so a worker that dies with it does not lose it. An item a previous holder left in flight (its hold
# lapsed and recover() has not run yet) goes back in the lane first, so this take does not overwrite it.
# A lane that is already served is not taken: the pop from ``ready`` and this take are two steps, and recover()
# can put the lane back in ``ready`` between them. The first take to run holds the lane, the other finds it held.
# KEYS: lane, serving, inflight, poison.
# ARGV: serving ttl, hold token, payload key prefix, in-flight ttl, deliveries key prefix, max deliveries, poison keep.
_TAKE = _STRANDED + '''
if redis.call('EXISTS', KEYS[2]) == 1 then
    return false
end
requeue_stranded(KEYS[3], KEYS[1], ARGV[3], ARGV[4], ARGV[5], ARGV[6], KEYS[4], ARGV[7])
local popped = redis.call('ZPOPMIN', KEYS[1])
if #popped == 0 then
    return false
end
redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[1])
local payload_key = ARGV[3] .. popped[1]
local raw = redis.call('GET', payload_key)
redis.call('DEL', payload_key)
if raw then
    redis.call('HSET', KEYS[3], 'member', popped[1], 'score', popped[2], 'payload', raw)
    redis.call('EXPIRE', KEYS[3], ARGV[4])
    redis.call('INCR', ARGV[5] .. popped[1])
    redis.call('EXPIRE', ARGV[5] .. popped[1], ARGV[4])
    return {popped[1], raw}
end
return {popped[1]}
'''

# Stop serving a lane, and put it back in ``ready`` if it has work. A lane another worker holds now (this
# worker's hold lapsed and the lane was taken) is left to that worker, which puts it back itself.
# The item the worker finished is no longer in flight, nor does it count a delivery.
# KEYS: lane, ready, serving, inflight.  ARGV: lane, hold token, deliveries key prefix.
_RELEASE = '''
local holder = redis.call('GET', KEYS[3])
if holder and holder ~= ARGV[2] then
    return 0
end
redis.call('DEL', KEYS[3])
local finished = redis.call('HGET', KEYS[4], 'member')
if finished then
    redis.call('DEL', ARGV[3] .. finished)
end
redis.call('DEL', KEYS[4])
local head = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
if #head > 0 then
    redis.call('ZADD', KEYS[2], head[2], ARGV[1])
    return 1
end
return 0
'''

# Put a lane with work, in ``ready`` or served by nobody, back in ``ready``.
# KEYS: lane, ready, serving.  ARGV: lane.
_REPAIR = '''
if redis.call('EXISTS', KEYS[3]) == 1 or redis.call('ZSCORE', KEYS[2], ARGV[1]) then
    return 0
end
local head = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
if #head == 0 then
    return 0
end
redis.call('ZADD', KEYS[2], head[2], ARGV[1])
return 1
'''

# Put back the item of a worker that is gone: one still in flight with nobody serving its lane.
# KEYS: inflight, serving, lane, ready, poison.
# ARGV: lane, payload key prefix, in-flight ttl, deliveries key prefix, max deliveries, poison keep.
_RECOVER_INFLIGHT = _STRANDED + '''
if redis.call('EXISTS', KEYS[2]) == 1 then
    return 0
end
local result = requeue_stranded(KEYS[1], KEYS[3], ARGV[2], ARGV[3], ARGV[4], ARGV[5], KEYS[5], ARGV[6])
if result == 1 then
    local head = redis.call('ZRANGE', KEYS[3], 0, 0, 'WITHSCORES')
    redis.call('ZADD', KEYS[4], head[2], ARGV[1])
end
return result
'''

# Keep a lane held while its worker is alive, without bringing back one it has already let go, and without
# extending the hold of the worker that took the lane after this one's lapsed.
# KEYS: serving.  ARGV: serving ttl, hold token.
_REFRESH = '''
if redis.call('GET', KEYS[1]) == ARGV[2] then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
    return 1
end
return 0
'''

# Delete a key only if it still holds this token.
# KEYS: key.  ARGV: token.
_DELETE_IF_HELD = '''
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
'''

# The tokens the current task holds, so ``serving`` and ``release_lock`` can present the one their take returned.
# A context variable rather than an attribute: workers share one queue object, and a worker whose hold lapsed
# must not pick up the token of whoever took the lane after it. The table is replaced, never changed in place,
# so a task started from a task that holds a token sees the table as it was and cannot change the parent's.
_HELD: ContextVar[dict[str, str]] = ContextVar('dispatch_queue_held_tokens', default={})


def _hold(key: str, token: str) -> None:
    '''Record, for the current task, the token that holds *key*.'''
    _HELD.set({**_HELD.get(), key: token})


def _drop(key: str) -> str | None:
    '''Forget the current task's token for *key* and return it.'''
    held = dict(_HELD.get())
    token = held.pop(key, None)
    _HELD.set(held)
    return token


class RedisDispatchQueue:
    '''
    Shared Redis work queue for cross-pod MessageDispatcher dispatch, one lane per guild.

    Lower score = higher urgency (priority HIGH=0 > NORMAL=1 > LOW=2).

    Fire-and-forget items (sends, deletes) use a UUID member so each is unique.
    Mutable bundle items use ``mutable:{bundle_key}`` so rapid updates collapse
    to one queue entry (ZADD NX) while the payload key always holds the latest
    content.

    A worker takes an item with ``dequeue`` and must hand the lane back with ``release`` (or run the item
    inside ``serving``, which does both that and the keep-alive), or the guild is not served again until the
    hold expires.
    '''

    def __init__(self, redis_client: aioredis.Redis, shard_id: int, pod_id: str):
        self._redis = redis_client
        self._shard_id = shard_id
        self._queue_key = f'{_PREFIX}:queue:{shard_id}'
        self._ready_key = f'{_PREFIX}:ready:{shard_id}'
        self._poison_key = f'{_PREFIX}:poison:{shard_id}'
        self._pod_id = pod_id
        self._last_tick = 0.0  # the last millisecond tick _score handed out

    def _new_token(self) -> str:
        '''A hold token no other take, in this pod or another, will repeat. The pod id is only there to read.'''
        return f'{self._pod_id}:{uuid.uuid4().hex}'

    # ------------------------------------------------------------------
    # Key helpers
    # ------------------------------------------------------------------

    @staticmethod
    def payload_key(member: str) -> str:
        '''Redis key for the JSON payload associated with a work item member.'''
        return f'{_PREFIX}:payload:{member}'

    @staticmethod
    def result_key(request_id: str) -> str:
        '''Redis key for the stored result of a completed fetch request.'''
        return f'{_PREFIX}:result:{request_id}'

    @staticmethod
    def lock_key(bundle_key: str) -> str:
        '''Redis key for the per-bundle execution lock.'''
        return f'{_PREFIX}:executing:{bundle_key}'

    def lane_key(self, lane: str) -> str:
        '''Redis key for a lane's sorted set of work items.'''
        return f'{_PREFIX}:lane:{self._shard_id}:{lane}'

    def serving_key(self, lane: str) -> str:
        '''Redis key held while a worker is serving the lane.'''
        return f'{_PREFIX}:serving:{self._shard_id}:{lane}'

    def _inflight_key(self, lane: str) -> str:
        '''Redis key holding the item a worker has taken from the lane and not finished.'''
        return f'{_PREFIX}:inflight:{self._shard_id}:{lane}'

    def _score(self, priority: int) -> float:
        '''Lower score = processed sooner; within a priority, the order this queue was asked in.

        A millisecond timestamp, pushed forward by a thousandth of one when the clock has not moved since the last
        score: two sends a command made inside one millisecond would otherwise tie, and a tie is ordered by the
        member name, which for a send is a random uuid -- the second message could be delivered first.'''
        now = int(time.time() * 1000)
        self._last_tick = max(now, self._last_tick + 0.001)
        return priority * 10 ** 12 + self._last_tick

    # ------------------------------------------------------------------
    # Enqueueing
    # ------------------------------------------------------------------

    async def _add(self, member: str, payload: dict, score: float, unique: bool, overwrite: bool) -> None:
        lane = lane_for(payload)
        await self._redis.eval(
            _ENQUEUE, 4, self.payload_key(member), self.lane_key(lane), self._ready_key, self.serving_key(lane),
            member, json.dumps(payload), _PAYLOAD_TTL, score, int(unique), int(overwrite), lane)

    async def enqueue_unique(self, member: str, payload: dict, priority: int,
                             overwrite: bool = True) -> None:
        '''
        Store payload and ZADD NX — queue entry only added if the member is not
        already present in its lane.

        Used for mutable bundle updates: rapid-fire calls collapse to one entry
        (same semantics as the in-memory sentinel dedup).

        ``overwrite`` controls the payload write so the newest content always wins:

        - True (default) — fresh updates ``SET`` the payload unconditionally.
        - False — the lock-retry re-enqueue path may be carrying a payload that is
          already stale (a newer update can land between ``dequeue`` deleting the
          payload and this re-enqueue). ``SET NX`` only restores the payload when
          none is stored, so a newer update is never clobbered.
        '''
        await self._add(member, payload, self._score(priority), unique=True, overwrite=overwrite)

    async def enqueue(self, member: str, payload: dict, priority: int) -> None:
        '''
        Store payload and ZADD — always adds a new entry.
        Used for unique items (sends, deletes, fetch requests).
        '''
        await self._add(member, payload, self._score(priority), unique=False, overwrite=True)

    # ------------------------------------------------------------------
    # Dequeueing
    # ------------------------------------------------------------------

    async def dequeue(self, timeout: float = 1.0) -> tuple[str, dict] | None:
        '''
        Take the most urgent item of the guild with the most urgent work that no worker is serving.
        Returns ``(member, payload)`` or ``None`` on timeout. The guild is held until ``release``.

        BZPOPMIN on ``ready`` is atomic, so two workers, in this pod or another, never get the same guild.
        '''
        popped = await self._redis.bzpopmin(self._ready_key, timeout=timeout)
        if popped is None:
            return None
        # popped: (ready_key, lane, score)
        lane = popped[1]
        token = self._new_token()
        taken = await self._redis.eval(
            _TAKE, 4, self.lane_key(lane), self.serving_key(lane), self._inflight_key(lane), self._poison_key,
            _SERVING_TTL, token, f'{_PREFIX}:payload:', _PAYLOAD_TTL, f'{_PREFIX}:deliveries:', _MAX_DELIVERIES,
            _POISON_KEEP)
        if not taken:
            # Nothing left in the lane (another pod emptied it), or another worker holds it already (recover() put it
            # back in ``ready`` while this worker was between its pop and its take): the holder puts it back itself.
            return None
        _hold(self.serving_key(lane), token)
        member = taken[0]
        if len(taken) < 2:
            # Payload expired or consumed by a concurrent pod (unlikely but safe)
            await self._release_lane(lane, token)
            return None
        return member, json.loads(taken[1])

    async def _release_lane(self, lane: str, token: str | None) -> None:
        '''Hand a lane back with the token its take returned. No token means this task holds nothing to hand back.'''
        _drop(self.serving_key(lane))
        if token is None:
            return
        await self._redis.eval(
            _RELEASE, 4, self.lane_key(lane), self._ready_key, self.serving_key(lane), self._inflight_key(lane),
            lane, token, f'{_PREFIX}:deliveries:')

    async def release(self, payload: dict) -> None:
        '''Let go of the guild an item was taken from, so its next item can be served.'''
        lane = lane_for(payload)
        await self._release_lane(lane, _HELD.get().get(self.serving_key(lane)))

    @contextlib.asynccontextmanager
    async def serving(self, payload: dict):
        '''
        Hold the item's guild for the length of the block, then release it.

        The hold expires after a minute without a refresh, so the refresh runs while the block does: a long
        item (a fetch with retries) keeps its guild, and a pod that dies loses it within the minute.
        '''
        lane = lane_for(payload)
        token = _HELD.get().get(self.serving_key(lane))
        keepalive = asyncio.create_task(self._keep_serving(lane, token), context=Context()) if token else None
        try:
            yield
        finally:
            if keepalive:
                keepalive.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await keepalive
            # Shielded: a cancelled worker must still hand its guild back.
            await asyncio.shield(self._release_lane(lane, token))

    async def _keep_serving(self, lane: str, token: str) -> None:
        '''Refresh the hold while it is this worker's. Once it is not (it lapsed), there is nothing left to keep.'''
        while True:
            await asyncio.sleep(_SERVING_REFRESH)
            if not await self._redis.eval(_REFRESH, 1, self.serving_key(lane), _SERVING_TTL, token):
                return

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------

    async def recover(self) -> int:
        '''
        Put back work that is not where a worker will find it, and return how many items or lanes were.

        - Items in the queue every guild used to share (a pod from before the change added them), moved to
          their guilds' lanes with their scores.
        - Lanes with work that are neither waiting nor held: a worker died between taking a guild and its item.
        '''
        moved = await self._migrate_shared_queue()
        async for key in self._redis.scan_iter(f'{_PREFIX}:lane:{self._shard_id}:*', count=_SCAN_COUNT):
            lane = key.rsplit(':', 1)[1]
            moved += await self._redis.eval(
                _REPAIR, 3, key, self._ready_key, self.serving_key(lane), lane)
        return moved + await self._recover_inflight()

    async def _recover_inflight(self) -> int:
        '''
        Put back the item of every lane whose worker is gone: in flight, with nobody serving the lane.

        An item taken ``_MAX_DELIVERIES`` times without finishing is dropped instead, and logged.
        '''
        put_back = 0
        async for key in self._redis.scan_iter(f'{_PREFIX}:inflight:{self._shard_id}:*', count=_SCAN_COUNT):
            lane = key.rsplit(':', 1)[1]
            outcome = await self._redis.eval(
                _RECOVER_INFLIGHT, 5, key, self.serving_key(lane), self.lane_key(lane), self._ready_key,
                self._poison_key, lane, f'{_PREFIX}:payload:', _PAYLOAD_TTL, f'{_PREFIX}:deliveries:',
                _MAX_DELIVERIES, _POISON_KEEP)
            put_back += max(outcome, 0)
        for member in await self._redis.lrange(self._poison_key, 0, -1):
            logger.error('DispatchQueue :: dropped %s, taken %d times without finishing', member, _MAX_DELIVERIES)
        await self._redis.delete(self._poison_key)
        return put_back

    async def _migrate_shared_queue(self) -> int:
        moved = 0
        while batch := await self._redis.zpopmin(self._queue_key, _MIGRATE_BATCH):
            for member, score in batch:
                raw = await self._redis.get(self.payload_key(member))
                if raw is None:
                    continue
                payload = json.loads(raw)
                # Unique, so a mutable bundle already queued in its lane stays one entry.
                await self._add(member, payload, score, unique=True, overwrite=False)
                moved += 1
        return moved

    # ------------------------------------------------------------------
    # Depth
    # ------------------------------------------------------------------

    async def stats(self) -> QueueStats:
        '''
        Count what the queue holds, across every guild and pod.

        ``waiting`` is every item in every guild's queue (and in the old shared queue, until it is
        drained); ``held`` is the guilds being served. The oldest wait is read from the first
        ``_AGE_SAMPLE`` items of each guild's queue: a score is ``priority * 10^12 + queued-at ms``, and
        the priority is whichever of 0, 1 and 2 puts the queued-at nearest now.
        '''
        now_ms = time.time() * 1000
        waiting = await self._redis.zcard(self._queue_key)
        oldest_ms = now_ms
        scored = await self._redis.zrange(self._queue_key, 0, _AGE_SAMPLE - 1, withscores=True)
        async for key in self._redis.scan_iter(f'{_PREFIX}:lane:{self._shard_id}:*', count=_SCAN_COUNT):
            waiting += await self._redis.zcard(key)
            scored.extend(await self._redis.zrange(key, 0, _AGE_SAMPLE - 1, withscores=True))
        for _member, score in scored:
            priority = round((score - now_ms) / 10 ** 12)
            oldest_ms = min(oldest_ms, score - priority * 10 ** 12)
        held = 0
        async for _key in self._redis.scan_iter(f'{_PREFIX}:serving:{self._shard_id}:*', count=_SCAN_COUNT):
            held += 1
        return QueueStats(waiting=waiting, held=held, oldest_wait_seconds=max(0.0, (now_ms - oldest_ms) / 1000))

    # ------------------------------------------------------------------
    # Execution lock (mutable bundles)
    # ------------------------------------------------------------------

    async def acquire_lock(self, bundle_key: str) -> bool:
        '''
        Try to acquire the per-bundle execution lock.
        Returns True if acquired; False if another pod holds it.
        '''
        token = self._new_token()
        acquired = bool(await self._redis.set(self.lock_key(bundle_key), token, nx=True, ex=_LOCK_TTL))
        if acquired:
            _hold(self.lock_key(bundle_key), token)
        return acquired

    async def release_lock(self, bundle_key: str) -> None:
        '''
        Release the per-bundle execution lock, if it is still this caller's.

        The lock expires after ``_LOCK_TTL``; a caller that ran longer finds it gone or someone else's, and
        must not delete the new holder's.
        '''
        token = _drop(self.lock_key(bundle_key))
        if token is not None:
            await self._redis.eval(_DELETE_IF_HELD, 1, self.lock_key(bundle_key), token)

    # ------------------------------------------------------------------
    # Notes any pod can read
    # ------------------------------------------------------------------

    async def tombstone(self, bundle_key: str) -> None:
        '''Record *bundle_key* as just removed, so a trailing update served by any pod cannot re-create it.'''
        await self._redis.set(f'{_PREFIX}:tombstone:{bundle_key}', '1', ex=_TOMBSTONE_TTL)

    async def is_tombstoned(self, bundle_key: str) -> bool:
        '''True if *bundle_key* was removed within the tombstone's lifetime, by any pod.'''
        return bool(await self._redis.exists(f'{_PREFIX}:tombstone:{bundle_key}'))

    async def note_bundle_guild(self, bundle_key: str, guild_id: int) -> None:
        '''Remember the guild *bundle_key* was last updated for, so any pod can route its removal.'''
        await self._redis.set(f'{_PREFIX}:bundle_guild:{bundle_key}', str(guild_id), ex=_BUNDLE_GUILD_TTL)

    async def take_bundle_guild(self, bundle_key: str) -> int | None:
        '''The guild noted for *bundle_key*, forgotten as it is read; None if nothing is noted.'''
        raw = await self._redis.getdel(f'{_PREFIX}:bundle_guild:{bundle_key}')
        return None if raw is None else int(raw)

    # ------------------------------------------------------------------
    # Fetch results
    # ------------------------------------------------------------------

    async def store_result(self, request_id: str, result: dict) -> None:
        '''Persist a fetch result in Redis so any pod can serve the poll.'''
        await self._redis.set(
            self.result_key(request_id), json.dumps(result), ex=_RESULT_TTL
        )

    async def get_result(self, request_id: str) -> dict | None:
        '''Return the stored result dict, or None if not yet ready.'''
        raw = await self._redis.get(self.result_key(request_id))
        return json.loads(raw) if raw else None
