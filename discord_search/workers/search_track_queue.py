'''
The search pod's queue of tracks to route (#1356).

Each track of a `!play` input is a plain MediaRequest with a uuid assigned at expansion, claimed by lease on its
own. A pod cut off partway through an input leaves the tracks it had not yet routed in this queue for the next
pod, instead of a half-queued playlist.

Within an input the score is the track's index, so a playlist is routed in order; there is no ordering across
inputs.
'''
import json
import time

from discord_core.clients.redis_client import RedisManager
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import parse_media_request

from discord_search.workers.redis_lease_queue import Claim, RedisLeaseQueue

TRACK_PREFIX = 'discord_bot:search_track'
# Far smaller than a second, so the index orders tracks within one input without reordering inputs.
INDEX_SCORE_STEP = 0.001
# A track that came back from the YouTube Music search is stored again under its uuid plus this, because the
# queue remembers every id it has stored and would drop a second put of the bare uuid.
RESOLVED_SUFFIX = ':resolved'


def is_resolved(claim: Claim) -> bool:
    '''True when the claimed track is one the YouTube Music search has already resolved.'''
    return claim.item_id.endswith(RESOLVED_SUFFIX)


class SearchTrackQueue:
    '''Durable, idempotent store of the MediaRequests still to be routed, claimed by lease.'''

    def __init__(self, redis_manager: RedisManager):
        self._queue = RedisLeaseQueue(redis_manager, TRACK_PREFIX)
        # Block while no track is waiting: until one is put or released, shutdown, or a timeout.
        self.wait_for_track = self._queue.wait_for_work

    async def put_track(self, media_request: MediaRequest, index: int, submitted_at: float | None = None) -> bool:
        '''Store one track under its uuid; returns False when that uuid was already stored.'''
        base = time.time() if submitted_at is None else submitted_at
        return await self._queue.put(media_request.uuid, media_request.model_dump_json(),
                                     score=base + index * INDEX_SCORE_STEP)

    async def put_resolved(self, media_request: MediaRequest) -> bool:
        '''
        Store a track whose YouTube Music search has finished, to be routed to the cache or the downloader;
        returns False when this track was already stored as resolved.
        '''
        return await self._queue.put(f'{media_request.uuid}{RESOLVED_SUFFIX}', media_request.model_dump_json())

    async def claim(self, lease_seconds: float) -> tuple[MediaRequest, Claim] | None:
        '''The next track for `lease_seconds`, with the claim to ack or release it by.'''
        claim = await self._queue.claim(lease_seconds)
        if claim is None:
            return None
        return parse_media_request(json.loads(claim.payload)), claim

    async def ack(self, claim: Claim) -> None:
        '''The track is routed.'''
        await self._queue.ack(claim.item_id)

    async def release(self, claim: Claim) -> None:
        '''Hand the track back, uncounted, because this worker is stopping.'''
        await self._queue.release(claim.item_id)

    async def depth(self) -> tuple[int, int]:
        '''(waiting, leased) tracks.'''
        return await self._queue.depth()

    async def oldest_waiting_age(self) -> float:
        '''Seconds the longest-waiting of the tracks has waited, 0 when none is.'''
        return await self._queue.oldest_waiting_age()
