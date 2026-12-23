'''
One Discord request at a time per guild.

Every call the dispatcher makes to Discord for a guild runs inside ``GuildGate.hold(guild_id)``, so a
guild's requests go through one lane: they run one after the other, oldest first, and a retry's backoff
holds the lane instead of letting the guild's next request overlap it. Different guilds do not wait for
each other.

The lane is a lock per guild. ``asyncio.Lock`` wakes its waiters in the order they asked, and the work
queue hands items out in arrival order, so a guild's items keep their order without a queue of their own.
It is held in this process only, which is the whole story while the dispatcher runs as one pod; a rolling
update overlaps two pods for a moment, and for that moment the lane is per pod.
'''
import asyncio
from contextlib import asynccontextmanager


class GuildGate:
    '''A lane per guild: ``async with gate.hold(guild_id)`` runs one at a time for that guild.'''

    def __init__(self):
        self._locks: dict[int, asyncio.Lock] = {}
        # Holders plus waiters, so a guild's lock is dropped when nothing is using it.
        self._users: dict[int, int] = {}

    @asynccontextmanager
    async def hold(self, guild_id: int):
        '''Wait for this guild's turn, run the body, and hand the lane to the next in line.'''
        lock = self._locks.setdefault(guild_id, asyncio.Lock())
        self._users[guild_id] = self._users.get(guild_id, 0) + 1
        try:
            async with lock:
                yield
        finally:
            self._users[guild_id] -= 1
            if not self._users[guild_id]:
                del self._users[guild_id]
                del self._locks[guild_id]

    def waiting(self, guild_id: int) -> int:
        '''How many requests hold or wait for this guild's lane.'''
        return self._users.get(guild_id, 0)
