from asyncio import CancelledError
from logging import Logger

from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from discord_core.interfaces.broker_client_protocol import BrokerClient
from discord_core.interfaces.database_protocols import PlaylistStore
from discord_core.interfaces.download_client_protocol import DownloadClient
from discord_core.types.download import LifecycleEvent, is_rejection
from discord_core.types.media_download import MediaDownload
from discord_core.types.media_request import media_request_attributes
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.interfaces.player_gateway import PlayerGateway
from discord_core.utils.otel import async_otel_span_wrapper, span_links_from_context

from discord_commands.types.playlist_add_result import PlaylistAddResult
from discord_commands.utils.media_enqueuer import MediaEnqueuer

OTEL_SPAN_PREFIX = 'commands'


class HandOff:
    '''
    Whether a popped result has been handed on (to the player, the download queue, a playlist, or a
    reported failure). Until it has, a shutdown that cancels the loop puts the result back on the
    broker's queue; after, doing it again would queue the track or the download twice.
    '''

    def __init__(self):
        self.done = False


class MusicResultsLoop:
    '''
    The work done for one download result. Discord-free: see ``loop_logic``.

    The cog keeps the loops themselves (the shutdown check, the broker pop, the idle sleep and the
    heartbeat); this class does what happens to what was popped. The player is reached only through
    ``PlayerGateway``: ``has_live_player`` to drop a result whose guild has gone, and ``add_cached``
    to queue the track. ``add_cached`` comes back into ``enqueue_download``, the broker half of
    queueing a track, with the player's own wake-up passed in as ``on_queued``.
    '''

    def __init__(self, logger: Logger, broker_client: BrokerClient, download_client: DownloadClient,
                 enqueue: MediaEnqueuer, player_gateway: PlayerGateway,
                 playlist_store: PlaylistStore | None):
        self.logger = logger
        self.broker_client = broker_client
        self.download_client = download_client
        self.enqueue = enqueue
        self.player_gateway = player_gateway
        self.playlist_store = playlist_store

    async def _return_bad_video(self, media_request, user_message: str | None, rejected: bool) -> None:
        await self.enqueue.push_state(media_request, LifecycleEvent.FAILED, failure_reason=user_message,
                                      rejected=rejected)
        if media_request.history_playlist_item_id:
            self.logger.info(f'Unable to find playlist item {media_request.history_playlist_item_id} '
                             f'from history playlist, deleting')
            await self.playlist_store.delete_item(media_request.history_playlist_item_id)

    async def process_download_result(self, result) -> None:
        '''
        Route one completed DownloadResult to the guild's player or the playlist handler.
        Retryable errors are handled inside download_client.run(); only successes and
        terminal failures reach this method.

        Cancelled before the hand-off (the pod's shutdown, once its drain budget is spent), the
        result is put back on the broker's queue for the next pod.
        '''
        hand_off = HandOff()
        try:
            await self._route_download_result(result, hand_off)
        except CancelledError:
            if not hand_off.done:
                self.logger.warning(f'Download result for {result.media_request.uuid} cancelled at shutdown, '
                                    'putting it back')
                await self.requeue_download_result(result)
            raise

    async def requeue_download_result(self, result) -> None:
        '''
        Put a download result back on the broker's result queue.

        ``register_download_result`` is the call the downloader made to report it. For a success it
        also rewrites the broker's entry for the download, which is still AVAILABLE here (the player
        has not been given it), so that write changes nothing. A failure to requeue is logged as the
        one case where the result is lost.
        '''
        try:
            await self.broker_client.register_download_result(result)
        except Exception:
            self.logger.exception(
                f'Failed to requeue download result for media_request '
                f'{result.media_request.uuid}; the request is lost')

    async def _route_download_result(self, result, hand_off: HandOff) -> None:
        media_request = result.media_request
        is_playlist_add = isinstance(media_request, PlaylistAddRequest)
        attributes = media_request_attributes(media_request)

        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.process_download_results', kind=SpanKind.CONSUMER, attributes=attributes, links=span_links_from_context(media_request.span_context) + span_links_from_context(result.span_context)) as span:
            if not result.status.success:
                rejected = is_rejection(result.status.error_type)
                self.logger.info(f'Terminal error on "{str(media_request)}": {result.status.error_detail or ""}')
                # A rejection is a decision, not a fault — the pipeline looked at the
                # video and declined it (too long, banned, private, age restricted).
                # Marking those spans ERROR made the Consumer Span Error Rate alert
                # page on ordinary user input, so only genuine failures stay ERROR.
                span.set_status(StatusCode.OK if rejected else StatusCode.ERROR)
                await self._return_bad_video(media_request, result.status.user_message, rejected)
                hand_off.done = True
                return

            self.logger.info(f'Successfully fetched media request "{str(media_request)}" in guild "{media_request.guild_id}"')

            if is_playlist_add:
                data = result.ytdlp_data
                if not data:
                    await self.enqueue.push_state(media_request, LifecycleEvent.FAILED,
                                                  failure_reason=f'No metadata returned for "{str(media_request)}"')
                    hand_off.done = True
                    span.set_status(StatusCode.ERROR)
                    return
                playlist_result = PlaylistAddResult(
                    webpage_url=data.get('webpage_url', ''),
                    title=data.get('title', ''),
                    uploader=data.get('uploader', ''),
                )
                span.set_status(StatusCode.OK)
                await self.enqueue.add_playlist_item(media_request, playlist_result)
                hand_off.done = True
                return

            if not await self.player_gateway.has_live_player(media_request.guild_id):
                self.logger.info(f'Player gone after download for guild {media_request.guild_id}, discarding "{str(media_request)}"')
                await self.enqueue.push_state(media_request, LifecycleEvent.DISCARDED)
                hand_off.done = True
                span.set_status(StatusCode.OK)
                return

            # The broker pod already persisted this result when the download
            # client reported it — build the MediaDownload the player needs from
            # the result rather than from a return value the HTTP client can't
            # round-trip.
            media_download = MediaDownload(result.file_name, result.ytdlp_data, media_request)
            media_download.file_size_bytes = result.file_size_bytes
            span.set_status(StatusCode.OK)
            await self.player_gateway.add_cached(media_request.guild_id, media_download)
            hand_off.done = True
            await self.broker_client.cache_cleanup()
