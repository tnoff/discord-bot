'''
Expands each `!play` input and queues its tracks (#1356).

The commands pod used to do this in a loop that held its guild's FIFO slot; a pod cut off partway stranded a
half-queued playlist. Here the input is claimed by lease, every track is stored in the track queue under a uuid
derived from the input's request_id and the track's index, and only then is the input acked. A redelivery
therefore rewrites the same tracks (a no-op) rather than queueing a second copy of them.

The bundle total goes to the broker last, so the bundle cannot finalize before every track exists.
'''
import asyncio
from logging import Logger
from uuid import NAMESPACE_URL, uuid5

from opentelemetry import trace
from opentelemetry.trace.status import StatusCode

from discord_core.exceptions import SearchException
from discord_core.interfaces.broker_client_protocol import BrokerClient
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.types.search import SearchCollection
from discord_core.types.search_input import SearchInputRequest
from discord_core.utils.otel import capture_span_context, consumer_span

from discord_search.utils.search_client import SearchClient
from discord_search.workers.redis_lease_queue import Claim
from discord_search.workers.search_input_queue import SearchInputQueue
from discord_search.workers.search_track_queue import SearchTrackQueue

OTEL_SPAN_PREFIX = 'search'
# The queue this worker consumes, as `queue_depth` names it.
SEARCH_INPUT_QUEUE = 'search_input'
DEFAULT_LEASE_SECONDS = 120.0
MAX_DELIVERIES = 3
GAVE_UP_MESSAGE = 'Error searching input "{search}", the search backend is unavailable'


def banner_bundle_uuid(request_id: str) -> str:
    '''The bundle of a multi-track input: derived from the request, so a redelivery names the same one.'''
    return str(uuid5(NAMESPACE_URL, f'banner:{request_id}'))


def track_uuid(request_id: str, index: int) -> str:
    '''The uuid of one track of an input: the same input always names the same track.'''
    return f'request.{uuid5(NAMESPACE_URL, f"{request_id}:{index}")}'


class SearchInputWorker:
    '''Claims one input at a time, expands it and writes its tracks.'''

    def __init__(self, input_queue: SearchInputQueue, track_queue: SearchTrackQueue, broker_client: BrokerClient,
                 search_client: SearchClient, logger: Logger, queue_max_size: int,
                 lease_seconds: float = DEFAULT_LEASE_SECONDS):
        self.input_queue = input_queue
        self.track_queue = track_queue
        self.broker_client = broker_client
        self.search_client = search_client
        self.logger = logger
        self.queue_max_size = queue_max_size
        self.lease_seconds = lease_seconds

    async def run_once(self, stop_event: asyncio.Event) -> None:
        '''Handle at most one input. With nothing waiting, wait for work (or shutdown, or a timeout) and return.'''
        claimed = await self.input_queue.claim(self.lease_seconds)
        if claimed is None:
            await self.input_queue.wait_for_input(stop_event)
            return
        search_input, claim = claimed
        try:
            # One CONSUMER span per claimed input, linked to the command that sent it. The tracks it queues
            # carry the input's own context (or this span's, when it had none), so they link back too.
            async with consumer_span(f'{OTEL_SPAN_PREFIX}.expand_input', SEARCH_INPUT_QUEUE,
                                     attributes={'discord.guild': search_input.guild_id},
                                     span_contexts=[search_input.span_context]):
                await self._handle(search_input, claim)
        except asyncio.CancelledError:
            await self.input_queue.release(claim)
            raise
        await self.input_queue.ack(claim)

    async def _handle(self, search_input: SearchInputRequest, claim: Claim) -> None:
        '''Queue an input's tracks, or tell its channel why it cannot be.'''
        if claim.deliveries > MAX_DELIVERIES:
            self.logger.warning(f'Input "{search_input.request_id}" delivered {claim.deliveries} times, giving up')
            trace.get_current_span().set_status(StatusCode.ERROR)
            await self.broker_client.fail_bundle_input(
                search_input.bundle_uuid, GAVE_UP_MESSAGE.format(search=search_input.search or 'tracks'))
            return
        if search_input.tracks is not None:
            await self._queue_tracks(search_input, search_input.bundle_uuid, list(search_input.tracks))
            return
        try:
            collection = await self.search_client.check_source(search_input.search, self.queue_max_size)
        except SearchException as exc:
            self.logger.info(f'Received search exception for "{search_input.search}", {str(exc)}')
            await self.broker_client.fail_bundle_input(
                search_input.bundle_uuid,
                f'Error searching input "{search_input.search}", message: {str(exc.user_message)}')
            return
        bundle_uuid = await self._bundle_for(search_input, collection)
        await self._queue_tracks(search_input, bundle_uuid, self._requests_from(search_input, collection))

    async def _bundle_for(self, search_input: SearchInputRequest, collection: SearchCollection) -> str:
        '''
        The bundle the tracks go to. A named collection gets a banner bundle that replaces the single-search
        one the commands pod made; both calls are safe to repeat.
        '''
        if not collection.collection_name:
            return search_input.bundle_uuid
        bundle_uuid = await self.broker_client.create_bundle(
            search_input.guild_id, search_input.channel_id, input_string=collection.collection_name,
            has_search_banner=True, bundle_uuid=banner_bundle_uuid(search_input.request_id))
        await self.broker_client.delete_bundle(search_input.bundle_uuid)
        return bundle_uuid

    @staticmethod
    def _requests_from(search_input: SearchInputRequest, collection: SearchCollection) -> list[MediaRequest]:
        '''One MediaRequest per search result, with the uuid its position in the input gives it.'''
        requests = []
        for index, search_result in enumerate(collection.search_results):
            fields = {
                'guild_id': search_input.guild_id, 'channel_id': search_input.channel_id,
                'requester_name': search_input.requester_name, 'requester_id': search_input.requester_id,
                'search_result': search_result, 'uuid': track_uuid(search_input.request_id, index),
            }
            if search_input.add_to_playlist:
                requests.append(PlaylistAddRequest(playlist_id=search_input.add_to_playlist, **fields))
            else:
                requests.append(MediaRequest(**fields))
        return requests

    async def _queue_tracks(self, search_input: SearchInputRequest, bundle_uuid: str,
                            requests: list[MediaRequest]) -> None:
        '''Write every track, then tell the broker how many the bundle should expect.'''
        span_context = search_input.span_context or capture_span_context()
        for index, media_request in enumerate(requests):
            media_request.bundle_uuid = bundle_uuid
            if media_request.span_context is None:
                media_request.span_context = span_context
            await self.track_queue.put_track(media_request, index)
        if requests:
            await self.broker_client.set_bundle_total(bundle_uuid, len(requests))
        else:
            await self.broker_client.finalize_bundle(bundle_uuid)
