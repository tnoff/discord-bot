'''
Putting a downloaded track on a guild's play queue, through the broker.

Moved out of the commands pod (#1356) so the search pod, which now queues every track of a `!play`
input itself, shares the one copy. It needs the broker and nothing else.
'''
# TEMPORARY (#1356): the commands pod still holds its own copy until it pins the release that carries this
# module. The follow-up PR deletes that copy and this disable together.
# pylint: disable=duplicate-code
from logging import Logger
from typing import Awaitable, Callable

from opentelemetry.trace import SpanKind

from discord_core.interfaces.broker_client_protocol import BrokerClient
from discord_core.types.download import LifecycleEvent, LifecycleStatusUpdate
from discord_core.types.media_download import MediaDownload, media_download_attributes
from discord_core.types.media_request import MediaRequest
from discord_core.utils.otel import async_otel_span_wrapper, span_links_from_context

# What enqueue_track answers when it does not accept a track (the broker's own spellings).
ENQUEUE_FULL = 'full'
ENQUEUE_CLOSED = 'closed'
ENQUEUE_DUPLICATE = 'duplicate'


class TrackQueuer:
    '''
    The broker half of putting a track on a guild's play queue. It needs the broker and nothing
    else, so any pod without a player of its own (the commands pod, the search pod) can queue a
    cache hit with it.

    span_prefix : Prefix of the span this opens, so a trace says which pod queued the track
    '''

    def __init__(self, broker_client: BrokerClient, logger: Logger, queue_max_size: int,
                 span_prefix: str = 'commands'):
        self.broker_client = broker_client
        self.logger = logger
        self.queue_max_size = queue_max_size
        self.span_prefix = span_prefix

    async def push_state(self, media_request: MediaRequest, event: LifecycleEvent, **details) -> None:
        '''Send a lifecycle transition to the broker, which marks it and re-renders the bundle.'''
        await self.broker_client.update_request_status(
            str(media_request.uuid), LifecycleStatusUpdate(event=event, **details))

    async def enqueue_download(self, media_download: MediaDownload, on_queued: Callable[[], Awaitable[None]]) -> bool:
        '''
        Queue a downloaded track in the broker for the guild's player.

        media_download : Standard MediaDownload for post download
        on_queued : Awaited once the broker has the track, before the request is marked completed
            (the player's wake-up and prefetch)
        '''
        attributes = media_download_attributes(media_download)
        async with async_otel_span_wrapper(f'{self.span_prefix}.add_source_to_player', kind=SpanKind.INTERNAL, attributes=attributes, links=span_links_from_context(media_download.media_request.span_context)):
            media_uuid = str(media_download.media_request.uuid)
            # Register with the broker BEFORE the track becomes visible in the queue. For a
            # cache hit this is the only point the broker learns of the entry, and the
            # player can claim the track the instant it is queued. If that race puts the
            # claim ahead of registration the broker has no entry to check out, and the
            # player would fall back to the raw S3 cache key (crashing on open()).
            # Registering first closes the window.
            await self.broker_client.register_download(media_download)
            result = await self.broker_client.enqueue_track(
                media_download.media_request.guild_id, media_uuid, self.queue_max_size)
            if result == ENQUEUE_FULL:
                self.logger.info(f'Play queue full, aborting download of item "{str(media_download.media_request)}"')
                reason = (f'Cannot add item "{media_download.title}" to play queue, play queue is full'
                          if media_download.media_request.bundle_uuid else None)
                await self.push_state(media_download.media_request, LifecycleEvent.FAILED, failure_reason=reason)
                await self.broker_client.discard(media_uuid)
                return False
                # Dont return to loop, file was downloaded so we can iterate on cache at least
            if result == ENQUEUE_CLOSED:
                self.logger.info(f'Queue closed in guild "{media_download.media_request.guild_id}", assuming shutdown')
                await self.push_state(media_download.media_request, LifecycleEvent.DISCARDED)
                await self.broker_client.discard(media_uuid)
                return False
            if result == ENQUEUE_DUPLICATE:
                # Already queued, so the track will play; nothing to undo.
                self.logger.warning(f'"{media_download.webpage_url}" was already queued in guild '
                                    f'{media_download.media_request.guild_id}')
            self.logger.info(f'Adding "{media_download.webpage_url}" '
                             f'to queue in guild {media_download.media_request.guild_id}')
            await on_queued()
            await self.push_state(media_download.media_request, LifecycleEvent.COMPLETED)
            return True
