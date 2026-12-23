'''
The commands pod's accepted work, kept in Redis until it has been handled (#1427).

``POST /commands/{command}`` answers 202 once a command is on its guild's list here, so a pod that
dies with commands in hand does not lose them. The shape is the one the broker's download-result
worker uses (``discord_broker/workers/download_result_claims.py``): a worker claims with ``LMOVE``
onto a processing list of its own, acks with ``LREM`` once the command has run, and any worker's
reaper puts back what a worker with a lapsed lease was holding.

Keys, all under ``discord_bot:commands:``:

- ``queue:{guild_id}``: the guild's commands, oldest on the right (``LPUSH`` in, ``LMOVE ... RIGHT`` out).
- ``processing:{worker_id}:{guild_id}``: what a worker has claimed. One list per guild, so a put-back
  is a single ``LMOVE`` onto the right queue.
- ``worker:{worker_id}``: the worker's lease, refreshed while it is alive.
- ``guilds``: the guilds that may have work, so a restarted pod knows where to look.
- ``seen:{request_id}``: dedup, written in the same step that queues the command.
- ``started:{request_id}``, ``attempts:{request_id}``: whether a command was already begun, and how
  many times it has been claimed (workers/redelivery.py says what a repeat does).
- ``teardowns``: the guilds with a teardown still to finish.
'''
from discord_core.clients.redis_client import RedisManager

# Keys SCAN is asked to look at per call: Redis's default of 10 makes a pass over a thousand-key keyspace
# a hundred round trips, repeated by the reaper every 30s.
SCAN_COUNT = 500
PREFIX = 'discord_bot:commands:'
QUEUE_PREFIX = f'{PREFIX}queue:'
PROCESSING_PREFIX = f'{PREFIX}processing:'
LEASE_PREFIX = f'{PREFIX}worker:'
GUILDS_KEY = f'{PREFIX}guilds'
SEEN_PREFIX = f'{PREFIX}seen:'
STARTED_PREFIX = f'{PREFIX}started:'
ATTEMPTS_PREFIX = f'{PREFIX}attempts:'
TEARDOWNS_KEY = f'{PREFIX}teardowns'

LEASE_SECONDS = 60
BOOKKEEPING_TTL_SECONDS = 3600

# Queue the command only if its request_id was not seen, in one step: two calls would lose a command
# whose pod died between them, because the sender's retry would then be dropped as a duplicate.
_ACCEPT = '''
if not redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) then
    return 0
end
redis.call('LPUSH', KEYS[2], ARGV[2])
redis.call('SADD', KEYS[3], ARGV[3])
return 1
'''

# Forget a guild only if nothing is queued for it, so a command accepted a moment ago is not stranded.
_FINISH_GUILD = '''
if redis.call('LLEN', KEYS[1]) == 0 then
    redis.call('SREM', KEYS[2], ARGV[1])
    return 1
end
return 0
'''


class CommandClaims:
    '''Accept, claim, ack, release and reap over the commands' Redis lists, for one worker.'''

    def __init__(self, manager: RedisManager, worker_id: str):
        self._manager = manager
        self.worker_id = worker_id

    @property
    def _client(self):
        return self._manager.client

    def _processing_key(self, guild_id: int) -> str:
        return f'{PROCESSING_PREFIX}{self.worker_id}:{guild_id}'

    async def accept(self, guild_id: int, request_id: str, payload: str, dedup_ttl: int) -> bool:
        '''Queue a command. False, queueing nothing, when this request_id was accepted already.'''
        queued = await self._client.eval(
            _ACCEPT, 3, f'{SEEN_PREFIX}{request_id}', f'{QUEUE_PREFIX}{guild_id}', GUILDS_KEY,
            dedup_ttl, payload, guild_id)
        return bool(queued)

    async def refresh_lease(self) -> None:
        '''Say this worker is alive; its processing lists are left alone while this key exists.'''
        await self._client.set(f'{LEASE_PREFIX}{self.worker_id}', '1', ex=LEASE_SECONDS)

    async def claim(self, guild_id: int) -> str | None:
        '''Take the guild's oldest command onto this worker's processing list, and return it, or None.'''
        return await self._client.lmove(f'{QUEUE_PREFIX}{guild_id}', self._processing_key(guild_id), 'RIGHT', 'LEFT')

    async def ack(self, guild_id: int, raw: str) -> None:
        '''The command has run; forget it.'''
        await self._client.lrem(self._processing_key(guild_id), 1, raw)

    async def release(self, guild_id: int) -> None:
        '''Put the command this worker holds for the guild back, as the next one to be claimed.'''
        await self._client.lmove(self._processing_key(guild_id), f'{QUEUE_PREFIX}{guild_id}', 'LEFT', 'RIGHT')

    async def finish_guild(self, guild_id: int) -> bool:
        '''Stop tracking a guild with nothing queued. False when a command arrived and it must be run.'''
        return bool(await self._client.eval(
            _FINISH_GUILD, 2, f'{QUEUE_PREFIX}{guild_id}', GUILDS_KEY, guild_id))

    async def guilds(self) -> list[int]:
        '''The guilds that may have commands waiting.'''
        return sorted(int(guild_id) for guild_id in await self._client.smembers(GUILDS_KEY))

    async def counts(self) -> tuple[int, int]:
        '''(commands waiting, commands this worker holds), over every guild that may have work.'''
        queued = held = 0
        for guild_id in await self.guilds():
            queued += await self._client.llen(f'{QUEUE_PREFIX}{guild_id}')
            held += await self._client.llen(self._processing_key(guild_id))
        return queued, held

    async def heads(self) -> dict[int, str | None]:
        '''Each guild's oldest waiting command, as stored (the end ``claim`` takes from), None for a guild with none.'''
        return {guild_id: await self._client.lindex(f'{QUEUE_PREFIX}{guild_id}', -1)
                for guild_id in await self.guilds()}

    async def reap(self) -> dict[int, int]:
        '''
        Put back every command held by a worker whose lease has lapsed (its pod died), and return how
        many each guild got back.

        A worker that is alive but slow can lose a command this way. What happens when it is claimed
        again is the executor's rule for a command that was already started (workers/redelivery.py).
        '''
        revived: dict[int, int] = {}
        async for key in self._client.scan_iter(f'{PROCESSING_PREFIX}*', count=SCAN_COUNT):
            worker_id, guild_id = key[len(PROCESSING_PREFIX):].rsplit(':', 1)
            if worker_id == self.worker_id or await self._client.exists(f'{LEASE_PREFIX}{worker_id}'):
                continue
            while await self._client.lmove(key, f'{QUEUE_PREFIX}{guild_id}', 'LEFT', 'RIGHT') is not None:
                revived[int(guild_id)] = revived.get(int(guild_id), 0) + 1
            await self._client.sadd(GUILDS_KEY, guild_id)
        return revived

    async def record_claim(self, request_id: str) -> int:
        '''Count one claim of a command and return the total so far.'''
        key = f'{ATTEMPTS_PREFIX}{request_id}'
        attempts = await self._client.incr(key)
        await self._client.expire(key, BOOKKEEPING_TTL_SECONDS)
        return attempts

    async def mark_started(self, request_id: str) -> bool:
        '''Record that a command is about to run. False when it had already been started before.'''
        return bool(await self._client.set(f'{STARTED_PREFIX}{request_id}', '1', nx=True, ex=BOOKKEEPING_TTL_SECONDS))

    async def add_teardown(self, guild_id: int) -> None:
        '''Record a teardown to do, so a pod that dies before finishing it leaves it for the next.'''
        await self._client.sadd(TEARDOWNS_KEY, guild_id)

    async def finish_teardown(self, guild_id: int) -> None:
        '''The teardown is done, or given up on; forget it.'''
        await self._client.srem(TEARDOWNS_KEY, guild_id)

    async def pending_teardowns(self) -> list[int]:
        '''The guilds whose teardown has not finished.'''
        return sorted(int(guild_id) for guild_id in await self._client.smembers(TEARDOWNS_KEY))
