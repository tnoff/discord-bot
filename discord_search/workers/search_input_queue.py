'''
The search pod's queue of `!play` inputs (#1356).

POST /search/input lands here: the input is stored durably under its request_id and the command is
free to return. A worker then claims it, expands it and queues each track, so what is cut off by a
pod dying is a lease that expires and is claimed again, not a half-queued playlist.

`SearchInputQueue` is the `SearchInputSink` the HTTP server takes.
'''
from discord_core.clients.redis_client import RedisManager
from discord_core.types.search_input import SearchInputRequest

from discord_search.workers.redis_lease_queue import Claim, RedisLeaseQueue

INPUT_PREFIX = 'discord_bot:search_input'


class SearchInputQueue:
    '''Durable, idempotent store of SearchInputRequests, claimed by lease.'''

    def __init__(self, redis_manager: RedisManager):
        self._queue = RedisLeaseQueue(redis_manager, INPUT_PREFIX)
        # Block while no input is waiting: until one is put or released, shutdown, or a timeout.
        self.wait_for_input = self._queue.wait_for_work

    async def submit_input(self, request: SearchInputRequest) -> bool:
        '''Store the input; returns True when its request_id was already stored (a retried POST).'''
        return not await self._queue.put(request.request_id, request.model_dump_json())

    async def claim(self, lease_seconds: float) -> tuple[SearchInputRequest, Claim] | None:
        '''The next input for `lease_seconds`, with the claim to ack or release it by.'''
        claim = await self._queue.claim(lease_seconds)
        if claim is None:
            return None
        return SearchInputRequest.model_validate_json(claim.payload), claim

    async def ack(self, claim: Claim) -> None:
        '''The input is fully queued.'''
        await self._queue.ack(claim.item_id)

    async def release(self, claim: Claim) -> None:
        '''Hand the input back, uncounted, because this worker is stopping.'''
        await self._queue.release(claim.item_id)

    async def depth(self) -> tuple[int, int]:
        '''(waiting, leased) inputs.'''
        return await self._queue.depth()

    async def oldest_waiting_age(self) -> float:
        '''Seconds the longest-waiting of the inputs has waited, 0 when none is.'''
        return await self._queue.oldest_waiting_age()
