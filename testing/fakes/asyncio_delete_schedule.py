'''
The dispatcher's DeleteSchedule as a dict, for tests. Built on `discord_dispatcher`, so it is only for the
dispatcher's own tests and the central ones; the core-only queue fakes are in `asyncio_queues.py`.
'''
import time

from discord_dispatcher.workers.delete_schedule import DeleteSchedule, PendingDelete, delete_member


class AsyncioDeleteSchedule(DeleteSchedule):
    '''
    Dict-backed DeleteSchedule with the same claim/lease/attempt semantics as the Redis one.

    ``clock`` is injectable so a test can move "now" past a due time without sleeping.
    Not shared across processes; the cross-pod behaviour is tested against the Redis
    implementation on fakeredis instead.
    '''

    def __init__(self, clock=time.time):
        self._clock = clock
        self._due: dict[str, float] = {}
        self._attempts: dict[str, int] = {}

    async def schedule(self, guild_id: int, channel_id: int, message_id: int, delay_seconds: float) -> None:
        member = delete_member(guild_id, channel_id, message_id)
        self._due[member] = self._clock() + delay_seconds
        self._attempts.pop(member, None)

    async def cancel(self, guild_id: int, channel_id: int, message_id: int) -> None:
        member = delete_member(guild_id, channel_id, message_id)
        self._due.pop(member, None)
        self._attempts.pop(member, None)

    async def claim_due(self, limit: int, lease_seconds: float) -> list[PendingDelete]:
        now = self._clock()
        claimed = []
        for member, due in sorted(self._due.items(), key=lambda item: item[1]):
            if due > now or len(claimed) >= limit:
                break
            self._due[member] = now + lease_seconds
            self._attempts[member] = self._attempts.get(member, 0) + 1
            guild_id, channel_id, message_id = (int(part) for part in member.split(':'))
            claimed.append(PendingDelete(guild_id, channel_id, message_id, self._attempts[member]))
        return claimed

    async def complete(self, entry: PendingDelete) -> None:
        await self.cancel(entry.guild_id, entry.channel_id, entry.message_id)

    async def overdue(self) -> tuple[int, float]:
        now = self._clock()
        due = [at for at in self._due.values() if at <= now]
        return len(due), (now - min(due)) if due else 0.0

    def pending(self) -> set[str]:
        '''Members still scheduled, for assertions.'''
        return set(self._due)
