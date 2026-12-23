'''
Routes each queued track of a `!play` input (#1356): to the search queue, to the player on a cache hit, or to
the downloader. A track the search queue has resolved comes back here as a resolved entry and goes the
last two ways only. This is the per-item half of what the commands pod's MediaEnqueuer loop did, with each track
claimed and acked on its own so that a cut-off worker loses nothing.

Every step is safe to repeat, because a track is redelivered when its lease lapses: the broker's register is
idempotent, and a track that has been delivered MAX_DELIVERIES times without finishing is registered FAILED
instead of being tried again, so one poison track cannot hold up the playlist or its bundle's total.
'''
import asyncio
from logging import Logger

from discord_core.cogs.music_helpers.common import SearchType
from discord_core.interfaces.broker_client_protocol import BrokerClient
from discord_core.interfaces.download_client_protocol import DownloadClient
from discord_core.interfaces.youtube_music_search_protocols import YoutubeMusicSearchWorkerBase
from discord_core.types.download import LifecycleEvent
from discord_core.types.media_request import MediaRequest, media_request_attributes
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.types.queue import PutsBlocked
from discord_core.utils.otel import capture_span_context, consumer_span
from discord_core.utils.player_queue import PlayerQueue
from discord_core.utils.track_queuer import TrackQueuer

from discord_search.workers.redis_lease_queue import Claim
from discord_search.workers.search_track_queue import SearchTrackQueue, is_resolved

OTEL_SPAN_PREFIX = 'search'
# The queue this worker consumes, as `queue_depth` names it.
SEARCH_TRACK_QUEUE = 'search_track'
MAX_DELIVERIES = 3
DEFAULT_LEASE_SECONDS = 60.0
POISON_REASON = 'Unable to queue item, it failed repeatedly'


class SearchTrackWorker:
    '''Claims one track at a time and routes it.'''

    def __init__(self, track_queue: SearchTrackQueue, broker_client: BrokerClient, download_client: DownloadClient,
                 search_worker: YoutubeMusicSearchWorkerBase, player_queue: PlayerQueue, queuer: TrackQueuer,
                 logger: Logger, queue_priority: dict[int, int] | None = None,
                 lease_seconds: float = DEFAULT_LEASE_SECONDS):
        self.track_queue = track_queue
        self.broker_client = broker_client
        self.download_client = download_client
        self.search_worker = search_worker
        self.player_queue = player_queue
        self.queuer = queuer
        self.logger = logger
        self.queue_priority = queue_priority or {}
        self.lease_seconds = lease_seconds

    async def run_once(self, stop_event: asyncio.Event) -> None:
        '''Route at most one track. With nothing waiting, wait for work (or shutdown, or a timeout) and return.'''
        claimed = await self.track_queue.claim(self.lease_seconds)
        if claimed is None:
            await self.track_queue.wait_for_track(stop_event)
            return
        media_request, claim = claimed
        try:
            # Each claimed track is one CONSUMER span, linked back to the command, as the commands pod's loop did.
            async with consumer_span(f'{OTEL_SPAN_PREFIX}.enqueue_media_request', SEARCH_TRACK_QUEUE,
                                     attributes=media_request_attributes(media_request),
                                     span_contexts=[media_request.span_context]):
                # This span is the track's own trace root (the command is a link: it fans out to many tracks), so
                # the search, download and result that follow are children of it. Stamped once: a redelivered track
                # that already carries a root keeps it.
                if media_request.trace_parent is None:
                    media_request.trace_parent = capture_span_context()
                finished = await self._route(media_request, claim)
        except asyncio.CancelledError:
            await self.track_queue.release(claim)
            raise
        if finished:
            await self.track_queue.ack(claim)
        else:
            await self.track_queue.release(claim)

    async def _route(self, media_request: MediaRequest, claim: Claim) -> bool:
        '''Route one track. False means "not done, hand it back" (puts are blocked: the pod is shutting down).'''
        resolved = is_resolved(claim)
        if not resolved:
            await self.broker_client.register_request(media_request)
        if claim.deliveries > MAX_DELIVERIES:
            self.logger.warning(f'Track "{media_request.uuid}" delivered {claim.deliveries} times, marking it failed')
            await self.queuer.push_state(media_request, LifecycleEvent.FAILED, failure_reason=POISON_REASON)
            return True
        if not resolved and media_request.search_result.search_type not in (SearchType.DIRECT, SearchType.YOUTUBE):
            return await self._submit_search(media_request)
        if not isinstance(media_request, PlaylistAddRequest):
            media_download = await self.player_queue.cache_hit(media_request)
            if media_download:
                await self.player_queue.add_cached(media_request.guild_id, media_download)
                return True
        return await self._submit_download(media_request)

    async def _submit_search(self, media_request: MediaRequest) -> bool:
        '''Hand a track to the YouTube Music search queue.'''
        try:
            await self.search_worker.submit(media_request.guild_id, media_request,
                                            priority=self.queue_priority.get(media_request.guild_id))
        except PutsBlocked:
            self.logger.info(f'Puts to search queue in guild {media_request.guild_id} are blocked, assuming shutdown')
            return False
        except asyncio.QueueFull:
            await self._stop_bundle(media_request, 'Search')
        return True

    async def _submit_download(self, media_request: MediaRequest) -> bool:
        '''Hand a track to the downloader and mark it queued.'''
        try:
            await self.download_client.submit(media_request.guild_id, media_request,
                                              priority=self.queue_priority.get(media_request.guild_id))
        except PutsBlocked:
            self.logger.info(f'Puts to download queue in guild {media_request.guild_id} are blocked, assuming shutdown')
            return False
        except asyncio.QueueFull:
            await self._stop_bundle(media_request, 'Download')
            return True
        await self.queuer.push_state(media_request, LifecycleEvent.QUEUED)
        return True

    async def _stop_bundle(self, media_request: MediaRequest, queue_name: str) -> None:
        '''A queue is full: discard this track and tell the broker to discard the rest of its bundle.'''
        self.logger.info(f'{queue_name} queue full in guild {media_request.guild_id}, cannot add more media requests')
        if media_request.bundle_uuid:
            await self.broker_client.stop_bundle(media_request.bundle_uuid)
        await self.queuer.push_state(media_request, LifecycleEvent.DISCARDED)
