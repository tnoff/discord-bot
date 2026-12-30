'''
Consumer loop body for the YouTube-Music search queue.

One iteration is: wait out a slice of any active 429 window, pop the next queued
MediaRequest, resolve it to a YouTube videoId, then put it back on the
track queue for the track worker to route to the cache or the downloader.  The per-request retry policy
(retry_count, re-enqueue, the RETRY_SEARCH / FAILED lifecycle pushes) lives here
too — it is request policy rather than queue mechanics, so it belongs with the
loop that applies it, not with the queue implementation underneath.

This lives in its own module because it had two drivers, in two different
processes: the music cog's ``search_youtube_music`` loop against an
AsyncioYoutubeMusicSearchClient, and ``cli/search.py`` inside the standalone
search pod against a RedisYoutubeMusicSearchWorker and an HttpBrokerClient.  The
cog's half is gone (projects/discord-bot-ha-only) — the pod is the only driver
in production now, and the in-memory collaborators survive only as test doubles
(tests.helpers.attach_in_process_search).

The seam stays because the collaborator-agnostic shape is what let the loop move
processes without a rewrite, and because it is what keeps the pod's tests able to
drive the real loop body without an aiohttp server.

Nothing here imports the cog, so the search pod's import chain never reaches
yt-dlp, sqlalchemy or boto3 (the same discipline that keeps sqlalchemy off the
dispatcher).  The collaborators are taken as constructor arguments rather than
imported for the same reason.
'''
import asyncio
import logging
from asyncio import QueueEmpty
from typing import Awaitable, Callable

from opentelemetry.trace.status import StatusCode

from discord_core.exceptions import YoutubeMusicRetryException
from discord_core.types.download import LifecycleEvent, LifecycleStatusUpdate
from discord_core.types.media_request import MediaRequest, media_request_attributes
from discord_core.types.queue import PutsBlocked
from discord_core.utils.otel import consumer_span

from discord_search.utils.integrations.common import YOUTUBE_VIDEO_PREFIX
from discord_search.workers.search_track_queue import SearchTrackQueue

# Span name is deliberately the cog's old one ('music' + the loop name) rather
# than a pod-flavoured rename: the same logical operation moved processes at the
# cutover, and a renamed span would have broken trace comparison across exactly
# the window where a regression was most likely. Keep it.
SEARCH_SPAN_NAME = 'music.search_youtube_music'
# The queue this driver consumes, as `queue_depth` names it.
SEARCH_QUEUE = 'search'

# Longest a single iteration sleeps out a 429 backoff window.  A search backoff
# runs wait_period_minimum * 2**failures (30 s doubling), which outgrows the
# loop-health staleness window (300 s default) after four failures, so the wait
# is taken in slices — each returning iteration re-arms health, and a genuinely
# wedged loop still goes stale on schedule.  Carried over from the cog (!192);
# it matters MORE in the pod, where a stale loop fails the livenessProbe and
# restarts a pod over a rate limit a restart cannot fix.
SEARCH_BACKOFF_SLICE_SECONDS = 30.0

# Idle backoff when the queue is empty and the driver has no wake hook (``idle_wait``), so it doesn't
# busy-spin the pop (which is a Redis round-trip per call in the HA shape). The pod passes a hook that
# blocks on a wake token instead (#1355), so this is the fallback, not the pod's idle cost.
SEARCH_IDLE_POLL_BACKOFF_SECONDS = 0.25


class YoutubeMusicSearchDriver:
    '''
    Drives one YouTube-Music search per ``run_once`` call.

    search_client : anything with the pop/resolve half of the search surface —
        ``backoff_wait`` / ``backoff_seconds_remaining`` / ``get_input_nowait`` /
        ``resolve`` / ``submit`` / ``holding`` / ``reap_claims``.  In-process that is an
        AsyncioYoutubeMusicSearchClient; in the pod it is the
        RedisYoutubeMusicSearchWorker itself (HttpYoutubeMusicSearchClient
        deliberately does NOT implement this half — under HA the loop runs where
        the queue and the ytmusicapi client are).
    broker_client : AsyncioBrokerClient or HttpBrokerClient.  Receives the
        lifecycle transitions.
    track_queue : the track queue the resolved request goes back on, where the track worker
        takes it to the cache check and the downloader.
    idle_wait : awaited, given the shutdown event, when the queue is empty, in place of sleeping
        ``idle_sleep_seconds``. The pod passes the worker's ``wait_for_work``.
    max_retries : re-enqueue budget per request before it is failed.
    queue_priority : {guild_id: priority} used when re-enqueueing a retry, so a
        retried request keeps its guild's queue priority instead of silently
        dropping to the default bucket.
    '''
    def __init__(self, search_client, broker_client, track_queue: SearchTrackQueue, logger: logging.Logger,
                 max_retries: int = 3, queue_priority: dict[int, int] | None = None,
                 backoff_slice_seconds: float = SEARCH_BACKOFF_SLICE_SECONDS,
                 idle_sleep_seconds: float = SEARCH_IDLE_POLL_BACKOFF_SECONDS,
                 idle_wait: Callable[[asyncio.Event], Awaitable[None]] | None = None):
        '''Wire the driver to its queue, broker and retry policy.'''
        self.search_client = search_client
        self.broker_client = broker_client
        self.track_queue = track_queue
        self.logger = logger
        self.max_retries = max_retries
        self.queue_priority = queue_priority or {}
        self.backoff_slice_seconds = backoff_slice_seconds
        self.idle_sleep_seconds = idle_sleep_seconds
        self.idle_wait = idle_wait

    async def _push_lifecycle(self, media_request: MediaRequest, event: LifecycleEvent,
                              **details) -> None:
        '''Send a lifecycle transition to the broker (which re-renders the bundle).'''
        update = LifecycleStatusUpdate(event=event, **details)
        await self.broker_client.update_request_status(str(media_request.uuid), update)

    async def _report_dropped(self, media_request: MediaRequest) -> None:
        '''Fail a request given up on after its worker went away too many times, so its owner is told.'''
        self.logger.warning(f'Youtube music search for "{media_request}" dropped after repeated worker loss')
        await self._push_lifecycle(
            media_request, LifecycleEvent.FAILED,
            failure_reason='Youtube music search failed: the worker handling it stopped repeatedly before it finished')

    async def _handle_retry(self, media_request: MediaRequest,
                            error: YoutubeMusicRetryException) -> None:
        '''
        Apply the 429 retry policy to one request.

        ``resolve`` has already recorded the failure and armed the backoff window
        (shared across pods when the worker is Redis-backed); what is left is the
        per-request half — spend one retry and re-enqueue, or fail the request
        once the budget is gone.
        '''
        backoff_seconds = self.search_client.backoff_seconds_remaining
        if backoff_seconds is not None:
            self.logger.info(f'Youtube music search rate limited, waiting {backoff_seconds} seconds')
        media_request.youtube_music_retry_information.retry_count += 1
        if media_request.youtube_music_retry_information.retry_count >= self.max_retries:
            self.logger.warning(f'Youtube music search retry limit exceeded for "{media_request.search_result.raw_search_string}"')
            await self._push_lifecycle(
                media_request, LifecycleEvent.FAILED,
                failure_reason='Youtube music search rate limit exceeded after max retries')
            return
        await self.search_client.submit(
            media_request.guild_id, media_request,
            priority=self.queue_priority.get(media_request.guild_id, None))
        await self._push_lifecycle(
            media_request, LifecycleEvent.RETRY_SEARCH, error_detail=str(error),
            backoff_seconds=backoff_seconds,
            retry_count=media_request.youtube_music_retry_information.retry_count,
            max_retries=self.max_retries)

    async def _requeue_cancelled(self, media_request: MediaRequest) -> None:
        '''
        Put back a request whose search was cancelled mid-way, for the next pod to take.

        Only before the resolution is stored: once it is on the track queue, queueing the request again
        would search it twice. Resubmitted like a retry, so a guild torn down in the meantime stays
        torn down.
        '''
        self.logger.warning(f'Search for "{media_request}" cancelled at shutdown, putting it back on the queue')
        try:
            await self.search_client.submit(media_request.guild_id, media_request,
                                            priority=self.queue_priority.get(media_request.guild_id, None))
        except PutsBlocked:
            self.logger.info(f'Guild {media_request.guild_id} was torn down, dropping "{media_request}"')

    async def run_once(self, shutdown_event: asyncio.Event) -> bool:
        '''
        Run a single search iteration.

        Returns True for a completed iteration (including the idle and
        backoff-slice paths, which are progress as far as loop health is
        concerned) and False when a request hit a 429 and was retried or failed.
        Raises ExitEarlyException, via backoff_wait, when shutdown fires mid-wait.
        '''
        # Before the backoff wait, so a search whose pod died is queued again while a window is open, not after it.
        await self.search_client.reap_claims(on_drop=self._report_dropped)
        # Wait out any active 429 backoff BEFORE popping, one slice per iteration.
        # Popping first would hold a request in this process's memory for the whole
        # window — and the Redis-backed queue DELetes on pop, so a restart during
        # the wait loses it outright.
        await self.search_client.backoff_wait(
            shutdown_event, max_wait_seconds=self.backoff_slice_seconds)
        if self.search_client.backoff_seconds_remaining:
            # Window still open after this slice. Return so the caller records a
            # completed iteration, then wait the next slice.
            return True

        try:
            media_request = await self.search_client.get_input_nowait()
        except QueueEmpty:
            # Idle: no search queued. Block until a submit wakes us (or shutdown, or the hook's own
            # timeout), else sleep, rather than busy-spinning.
            if self.idle_wait is None:
                await asyncio.sleep(self.idle_sleep_seconds)
            else:
                await self.idle_wait(shutdown_event)
            return True

        # Default lifecycle_stage is already SEARCHING — register_request rendered
        # the bundle when the request entered the pipeline.
        # The whole item is processed under this span, so it is the consumer's, not a call to anything.
        async with consumer_span(SEARCH_SPAN_NAME, SEARCH_QUEUE,
                                 attributes=media_request_attributes(media_request),
                                 span_contexts=[media_request.span_context],
                                 parent=media_request.trace_parent) as span:
            self.logger.debug(f'Running youtube music search for input "{media_request.search_result.raw_search_string}"')
            # Held as in progress until it is on the track queue or put back: a pod killed meanwhile
            # leaves a claim the next run's reaper queues again, instead of losing the search.
            async with self.search_client.holding(media_request):
                try:
                    youtube_music_result = await self.search_client.resolve(media_request)
                except asyncio.CancelledError:
                    # Only the pod's shutdown cancels a driver, once its drain budget is spent. The pop
                    # deleted the request from Redis, so put it back or it is lost.
                    await self._requeue_cancelled(media_request)
                    raise
                except YoutubeMusicRetryException as e:
                    await self._handle_retry(media_request, e)
                    span.set_status(StatusCode.ERROR)
                    return False
                if youtube_music_result:
                    # This returns the raw id, make sure we add the proper prefix for caching bits
                    media_request.search_result.add_youtube_music_result(f'{YOUTUBE_VIDEO_PREFIX}{youtube_music_result}')

                # Back on the track queue as a resolved entry: the track worker runs the cache check and the
                # download submit, with the same lease and redelivery as every other track.
                await self.track_queue.put_resolved(media_request)
        return True
