'''
Hands a finished download on: the broker's port of the commands pod's download-result loop (#1396).

The downloader POSTs its result to ``/downloads``, which persists a successful download and puts the
result on a Redis list; that POST's 202 means "durably queued". This worker drains the list and does
what ``MusicResultsLoop`` did from the commands pod, through the broker's own objects instead of the
broker's HTTP API: mark a failure on the request, add a playlist item, or queue the track for the
guild's player and wake the gateway.

A result is claimed, not popped (see ``download_result_claims``). It leaves the list for good only
once the hand-off is done, so a pod that dies mid-hand-off loses nothing: the result is put back and
another worker takes it. Because that makes the hand-off at-least-once, a finished request is
remembered for an hour and a repeat is skipped. A result that keeps failing is given up on after
MAX_ATTEMPTS and the user is told it failed.

Clean-up of the cache after a hand-off runs after the result is acknowledged and is best-effort.
'''
import asyncio
import logging
from contextlib import suppress
from enum import Enum
from functools import partial

from opentelemetry.metrics import Observation
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from discord_core.types.download import DownloadResult, LifecycleEvent, LifecycleStatusUpdate, is_rejection
from discord_core.types.gateway_intents import IntentKind
from discord_core.types.media_download import MediaDownload
from discord_core.types.media_request import media_request_attributes
from discord_core.types.playlist import PlaylistItemAddStatus, PlaylistItemWrite
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import (AttributeNaming, METER_PROVIDER, MetricNaming, async_otel_span_wrapper,
                                     create_observable_gauge, loop_heartbeat_observations,
                                     span_links_from_context)

from discord_broker.workers.broker_metrics import BrokerMetricNaming
from discord_broker.workers.download_result_claims import DownloadResultClaims
from discord_broker.workers.gateway_intents import GatewayIntentRegistry
from discord_broker.workers.guild_queue import GuildQueueBroker
from discord_broker.workers.guild_queue_registry import ENQUEUE_CLOSED, ENQUEUE_DUPLICATE, ENQUEUE_FULL
from discord_broker.workers.redis_broker import RedisBroker

logger = logging.getLogger(__name__)

LOOP_DOWNLOAD_RESULT_WORKER = 'download_result_worker'
OTEL_SPAN_PREFIX = 'broker'
# Longest an idle worker waits for a wake token before it looks again. A token is left for every result added
# or put back, so this only bounds how long the lease and the reaper go unserved (60s and 30s).
DEFAULT_IDLE_INTERVAL_SECONDS = 5.0
DEFAULT_ERROR_BACKOFF_SECONDS = 5.0
DEFAULT_REAP_INTERVAL_SECONDS = 30.0
MAX_ATTEMPTS = 5

_PROCESSED_COUNTER = METER_PROVIDER.create_counter(
    name=BrokerMetricNaming.DOWNLOAD_RESULTS_PROCESSED.value,
    description='Download results handed on, by outcome',
    unit='1',
)


class ResultOutcome(Enum):
    '''What one pass over the result list did.'''
    IDLE = 'idle'            # nothing waiting
    HANDED_OFF = 'handed_off'  # the result was acted on and acknowledged
    DUPLICATE = 'duplicate'  # already handed off earlier; acknowledged without acting
    RETRY = 'retry'          # the hand-off failed and the result was put back
    GAVE_UP = 'gave_up'      # out of attempts; the request was failed and the result dropped
    UNREADABLE = 'unreadable'  # not a download result; dropped


class DownloadResultWorker:
    '''Drains the download-result list into the broker's player queue, playlists and request states.'''

    def __init__(self, claims: DownloadResultClaims, broker: RedisBroker, guild_queue: GuildQueueBroker,
                 intents: GatewayIntentRegistry, playlists, queue_max_size: int, server_playlist_max_size: int,
                 idle_interval: float = DEFAULT_IDLE_INTERVAL_SECONDS,
                 error_backoff: float = DEFAULT_ERROR_BACKOFF_SECONDS,
                 reap_interval: float = DEFAULT_REAP_INTERVAL_SECONDS, max_attempts: int = MAX_ATTEMPTS):
        '''
        playlists : something with list_playlists / get_playlist / add_items / delete_item, or None when the
            broker has no db pod (a playlist add then fails the request)
        queue_max_size : ceiling on a guild's play queue
        server_playlist_max_size : ceiling on a playlist's item count
        '''
        self._claims = claims
        self._broker = broker
        self._guild_queue = guild_queue
        self._intents = intents
        self._playlists = playlists
        self._queue_max_size = queue_max_size
        self._playlist_max_size = server_playlist_max_size
        self._idle_interval = idle_interval
        self._error_backoff = error_backoff
        self._reap_interval = reap_interval
        self._max_attempts = max_attempts
        self._processing = 0
        create_observable_gauge(METER_PROVIDER, MetricNaming.HEARTBEAT.value,
                                partial(loop_heartbeat_observations, LOOP_DOWNLOAD_RESULT_WORKER),
                                'Broker download-result worker heartbeat')
        create_observable_gauge(METER_PROVIDER, BrokerMetricNaming.DOWNLOAD_RESULTS_PROCESSING.value,
                                self.processing_observations,
                                'Download results this broker pod holds mid hand-off')

    def processing_observations(self, _options=None):
        '''Results claimed and not yet acknowledged; stuck above 0 means a hand-off is wedged.'''
        return [Observation(self._processing, attributes={
            AttributeNaming.BACKGROUND_JOB.value: LOOP_DOWNLOAD_RESULT_WORKER})]

    # ------------------------------------------------------------------
    # The hand-off
    # ------------------------------------------------------------------

    async def _push_state(self, request_uuid: str, event: LifecycleEvent, **details) -> None:
        await self._broker.update_request_status(request_uuid, LifecycleStatusUpdate(event=event, **details))

    async def _public_index(self, playlist_id: int, guild_id: int) -> int | None:
        '''Which index servers see a playlist as: 0 for history, else its position in the guild's list.'''
        playlist = await self._playlists.get_playlist(playlist_id)
        if not playlist or playlist.server_id != guild_id:
            return None
        if playlist.is_history:
            return 0
        for position, entry in enumerate(await self._playlists.list_playlists(guild_id), start=1):
            if entry.id == playlist_id:
                return position
        return None

    async def _fail(self, media_request, user_message: str | None, rejected: bool) -> None:
        '''Report a download that ended without a file, and drop the history item that pointed at it.'''
        await self._push_state(str(media_request.uuid), LifecycleEvent.FAILED,
                               failure_reason=user_message, rejected=rejected)
        if media_request.history_playlist_item_id and self._playlists is not None:
            logger.info('Unable to find playlist item %s from history playlist, deleting',
                        media_request.history_playlist_item_id)
            await self._playlists.delete_item(media_request.history_playlist_item_id)

    async def _add_playlist_item(self, request: PlaylistAddRequest, data: dict) -> None:
        '''Put the video a playlist-add download found into the playlist, and say how that went.'''
        request_uuid = str(request.uuid)
        if self._playlists is None:
            await self._push_state(request_uuid, LifecycleEvent.FAILED,
                                   failure_reason='Playlists are unavailable right now')
            return
        title = data.get('title', '')
        logger.info('Adding video_url "%s" to playlist "%s" in guild %s',
                    data.get('webpage_url', ''), request.playlist_id, request.guild_id)
        outcomes = await self._playlists.add_items(
            request.playlist_id,
            [PlaylistItemWrite(video_url=data.get('webpage_url', ''), title=title,
                               uploader=data.get('uploader', ''))],
            self._playlist_max_size)
        status = outcomes[0].status
        if status == PlaylistItemAddStatus.PLAYLIST_FULL:
            await self._push_state(request_uuid, LifecycleEvent.FAILED, rejected=True,
                                   failure_reason='Unable to add item to playlist, playlist too long')
        elif status == PlaylistItemAddStatus.ADDED:
            await self._push_state(request_uuid, LifecycleEvent.COMPLETED)
        else:
            index = await self._public_index(request.playlist_id, request.guild_id)
            await self._push_state(request_uuid, LifecycleEvent.FAILED, rejected=True,
                                   failure_reason=f'Item "{title}" already exists in playlist {index}')

    async def _queue_track(self, result: DownloadResult) -> None:
        '''Queue a finished download for the guild's player, if the guild still has one open.'''
        media_request = result.media_request
        guild_id = media_request.guild_id
        request_uuid = str(media_request.uuid)
        queue = await self._guild_queue.get_queue(guild_id)
        if queue.text_channel_id is None or queue.closed:
            logger.info('Player gone after download for guild %s, discarding "%s"', guild_id, media_request)
            await self._push_state(request_uuid, LifecycleEvent.DISCARDED)
            return
        media_download = MediaDownload(result.file_name, result.ytdlp_data, media_request)
        media_download.file_size_bytes = result.file_size_bytes
        # Registered before the track is visible in the queue: the player can claim it the instant it
        # is queued, and a claim that beats the registration finds no entry to check out.
        await self._broker.register_download(media_download)
        outcome = await self._guild_queue.enqueue(guild_id, request_uuid, self._queue_max_size)
        if outcome == ENQUEUE_FULL:
            logger.info('Play queue full, aborting download of item "%s"', media_request)
            reason = (f'Cannot add item "{media_download.title}" to play queue, play queue is full'
                      if media_request.bundle_uuid else None)
            await self._push_state(request_uuid, LifecycleEvent.FAILED, failure_reason=reason)
            await self._broker.discard(request_uuid)
            return
        if outcome == ENQUEUE_CLOSED:
            logger.info('Queue closed in guild "%s", assuming shutdown', guild_id)
            await self._push_state(request_uuid, LifecycleEvent.DISCARDED)
            await self._broker.discard(request_uuid)
            return
        if outcome == ENQUEUE_DUPLICATE:
            # Already queued, so the track will play; nothing to undo.
            logger.warning('"%s" was already queued in guild %s', media_download.webpage_url, guild_id)
        logger.info('Adding "%s" to queue in guild %s', media_download.webpage_url, guild_id)
        await self._intents.submit(guild_id, IntentKind.WAKE.value, {})
        await self._push_state(request_uuid, LifecycleEvent.COMPLETED)

    async def hand_off(self, result: DownloadResult) -> None:
        '''Do what a finished download calls for; see the module docstring.'''
        media_request = result.media_request
        links = span_links_from_context(media_request.span_context) + span_links_from_context(result.span_context)
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.process_download_result', kind=SpanKind.CONSUMER,
                                           attributes=media_request_attributes(media_request),
                                           links=links) as span:
            if not result.status.success:
                rejected = is_rejection(result.status.error_type)
                logger.info('Terminal error on "%s": %s', media_request, result.status.error_detail or '')
                # A rejection is a decision, not a fault: marking those ERROR made the consumer span error
                # rate alert page on ordinary user input.
                span.set_status(StatusCode.OK if rejected else StatusCode.ERROR)
                await self._fail(media_request, result.status.user_message, rejected)
                return
            logger.info('Successfully fetched media request "%s" in guild "%s"', media_request, media_request.guild_id)
            if isinstance(media_request, PlaylistAddRequest):
                if not result.ytdlp_data:
                    span.set_status(StatusCode.ERROR)
                    await self._push_state(str(media_request.uuid), LifecycleEvent.FAILED,
                                           failure_reason=f'No metadata returned for "{media_request}"')
                    return
                span.set_status(StatusCode.OK)
                await self._add_playlist_item(media_request, result.ytdlp_data)
                return
            span.set_status(StatusCode.OK)
            await self._queue_track(result)

    # ------------------------------------------------------------------
    # The loop
    # ------------------------------------------------------------------

    async def _clean_cache(self) -> None:
        '''Evict what the cache no longer needs. Best-effort: the periodic cleanup sweeps what this misses.'''
        try:
            await self._broker.cache_cleanup()
        except Exception:
            logger.exception('DownloadResultWorker :: cache cleanup after a hand-off failed')

    async def _give_up(self, result: DownloadResult, attempts: int) -> None:
        logger.error('Giving up on the download result for "%s" after %s attempts', result.media_request, attempts)
        try:
            await self._push_state(str(result.media_request.uuid), LifecycleEvent.FAILED,
                                   failure_reason='Something went wrong adding this item, please try again')
        except Exception:
            logger.exception('Could not tell the user the download result for "%s" was lost', result.media_request)

    async def close(self) -> None:
        '''Close the playlist client's HTTP session, if there is one.'''
        if self._playlists is not None:
            await self._playlists.close()

    async def process_one(self) -> ResultOutcome:
        '''Claim one result and hand it on; see ResultOutcome.'''
        raw = await self._claims.claim()
        if raw is None:
            return ResultOutcome.IDLE
        self._processing = 1
        try:
            try:
                result = DownloadResult.model_validate_json(raw)
            except ValueError:
                logger.exception('Dropping a download result that cannot be read: %s', raw)
                await self._claims.ack(raw)
                return ResultOutcome.UNREADABLE
            request_uuid = str(result.media_request.uuid)
            if await self._claims.is_done(request_uuid):
                logger.info('Download result for "%s" was already handed off, skipping', result.media_request)
                await self._claims.ack(raw)
                return ResultOutcome.DUPLICATE
            try:
                await self.hand_off(result)
            except asyncio.CancelledError:
                # Only the pod's shutdown cancels the worker, once its drain budget is spent. Put the
                # result back for the next pod rather than waiting for this worker's lease to lapse.
                logger.warning('Download result for "%s" cancelled at shutdown, putting it back', result.media_request)
                await asyncio.shield(self._claims.release())
                raise
            except Exception as exc:
                attempts = await self._claims.record_attempt(request_uuid)
                if attempts >= self._max_attempts:
                    logger.exception('Download result for "%s" failed %s times', result.media_request, attempts)
                    await self._give_up(result, attempts)
                    await self._claims.ack(raw)
                    return ResultOutcome.GAVE_UP
                logger.warning('Could not hand off the download result for "%s" (attempt %s of %s), will retry: %s',
                               result.media_request, attempts, self._max_attempts, exc)
                await self._claims.release()
                return ResultOutcome.RETRY
            await self._claims.mark_done(request_uuid)
            await self._claims.ack(raw)
            await self._clean_cache()
            return ResultOutcome.HANDED_OFF
        finally:
            self._processing = 0

    async def _pause(self, stop_event: asyncio.Event, outcome: ResultOutcome) -> None:
        '''Wait before the next pass: for a result to arrive when idle, a fixed backoff after a failure; a stop ends the wait.'''
        if outcome is ResultOutcome.IDLE:
            try:
                await self._claims.wait_for_result(self._idle_interval, stop_event)
                return
            except Exception:
                # Outside the pass guard in run(): an error escaping here would end the worker for good.
                logger.exception('DownloadResultWorker :: wait for a result failed, backing off')
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=self._error_backoff)

    async def run(self, stop_event: asyncio.Event) -> None:
        '''Drain until stop_event is set; busy while there are results, waiting for a wake token when idle.'''
        health = LOOP_HEALTH.register(LOOP_DOWNLOAD_RESULT_WORKER)
        reap_at = 0.0
        loop = asyncio.get_running_loop()
        try:
            while not stop_event.is_set():
                try:
                    await self._claims.refresh_lease()
                    if loop.time() >= reap_at:
                        reap_at = loop.time() + self._reap_interval
                        reaped = await self._claims.reap()
                        if reaped:
                            logger.warning('Put back %s download result(s) held by a worker that is gone', reaped)
                            _PROCESSED_COUNTER.add(reaped, {AttributeNaming.OUTCOME.value: 'reaped'})
                    outcome = await self.process_one()
                except Exception:
                    logger.exception('DownloadResultWorker :: pass failed')
                    outcome = ResultOutcome.RETRY
                if outcome is ResultOutcome.RETRY:
                    health.record_error()
                else:
                    health.record_success()
                if outcome is not ResultOutcome.IDLE:
                    _PROCESSED_COUNTER.add(1, {AttributeNaming.OUTCOME.value: outcome.value})
                if outcome in (ResultOutcome.IDLE, ResultOutcome.RETRY):
                    await self._pause(stop_event, outcome)
        finally:
            health.mark_stopped()
