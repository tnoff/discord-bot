'''
Download engine base.  The cog-facing DownloadClient Protocol now lives in
interfaces/download_client_protocol (re-exported below).

Two shapes live here, mirroring interfaces/broker_protocols.py:

  DownloadWorkerBase (ABC) — the download *engine*.  Owns the queue-agnostic
    yt-dlp pipeline (create_source, backoff, retry, broker reporting) and the
    run() consumer loop, and declares the per-guild queue surface as abstract
    hooks.  AsyncioDownloadWorker (tests/fakes/asyncio_download_worker.py) backs it
    with in-memory DistributedQueues; RedisDownloadWorker backs it with Redis in
    the downloader pod.

  DownloadClient (Protocol) — the cog-facing handle.  The gateway's
    HttpDownloadClient forwards the same surface to the downloader pod.

The cog depends only on the DownloadClient Protocol — mirroring the BrokerClient
seam.
'''
import asyncio
from abc import ABC, abstractmethod
from asyncio import QueueEmpty, sleep
from contextlib import asynccontextmanager, nullcontext
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
import random
import shutil
from time import time
from typing import Awaitable, Callable, List, Sequence

from opentelemetry.instrumentation.utils import suppress_instrumentation
from opentelemetry.trace.status import StatusCode
from opentelemetry.trace import SpanKind
from yt_dlp import YoutubeDL
from yt_dlp.utils import DownloadError
from s3_client import file_digest, key_with_digest
from s3_client.aio import upload_file_async

from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.download import (
    DownloadErrorType, LifecycleEvent, DownloadResult, DownloadStatus, LifecycleStatusUpdate,
    is_known_transient, is_rejection, normalize_ytdlp_error,
)
from discord_core.types.media_request import MediaRequest, media_request_attributes
from discord_core.utils.common import get_logger, LoggingConfig
from discord_core.utils.otel import (
    AttributeNaming, capture_span_context, consumer_span, mark_idle_poll,
    otel_span_wrapper, span_links_from_context,
)
from discord_core.exceptions import DiscordBotException
from discord_core.interfaces.download_client_protocol import DownloadClient
from discord_core.types.clear_guild_result import ClearGuildResult
from discord_core.types.queue import PutsBlocked
from discord_core.utils.failure_queue import FailureQueue, FailureStatus

from discord_core.interfaces.broker_client_protocol import BrokerClient

from discord_downloader.utils.audio import edit_audio_file, AudioProcessingError
from discord_downloader.utils.fragments import FragmentSkipLogger
from discord_downloader.utils.integrations.egress_pool import (
    EGRESS_MODE_HTTP_PROXY, build_exit_resolver, DownloadEgress, Egress,
    ExitClients, ExitPool, HttpProxyEgress, PoolEgress, city_of,
)
from discord_downloader.utils.integrations.egress_probe import (
    cached_exit_attributes, cached_exit_hostname, PoolExitIpProbe, UNKNOWN_EXIT,
)

# DownloadClient moved to interfaces/download_client_protocol so that annotating a
# download handle does not import this module's engine deps (yt_dlp).
# Re-exported here so existing imports keep working —
# same move, same reason, as BrokerClient before them.
__all__ = ['DownloadClient', 'ClearGuildResult']


class DirectItemAvailableException(Exception):
    '''Raised by backoff_wait when a DIRECT item arrives during the wait period.'''

class DownloadClientException(Exception):
    '''
    Generic class for download client errors
    '''
    def __init__(self, message, user_message=None):
        self.message = message
        super().__init__(self.message)
        self.user_message = user_message

class DownloadTerminalException(DownloadClientException):
    '''
    Download Client Exception which should not be retried
    '''
    def __init__(self, message, user_message=None):
        self.message = message
        super().__init__(self.message, user_message=user_message)

class RetryableException(DownloadClientException):
    '''
    Throw when we can retry download
    '''
    def __init__(self, message, media_request: MediaRequest, user_message=None):
        self.message = message
        super().__init__(self.message, user_message=user_message)
        self.media_request = media_request

class RetryLimitExceeded(DownloadClientException):
    '''When retry limit has been exceeded'''

class InvalidFormatException(DownloadTerminalException):
    '''
    When requested format not available
    '''

class VideoNotFoundException(DownloadTerminalException):
    '''
    When no videos are found
    '''

class MetadataCheckFailedException(DownloadTerminalException):
    '''
    Video failed metadata checked
    '''

class VideoAgeRestrictedException(DownloadTerminalException):
    '''
    Video has age restrictions, cannot download
    '''

class VideoUnavailableException(DownloadTerminalException):
    '''
    Video Unavailable while downloading
    '''

class VideoViolatedTermsException(DownloadTerminalException):
    '''
    Video Removed for Violating Terms of Service
    '''

class PrivateVideoException(DownloadTerminalException):
    '''
    Private Video while downloading
    '''

class VideoTooLong(MetadataCheckFailedException):
    '''
    Max length of video duration exceeded
    '''

class VideoBanned(MetadataCheckFailedException):
    '''
    Video is on banned list
    '''

class BotDownloadFlagged(RetryableException):
    '''
    Youtube flagged download as a bot
    '''

OTEL_SPAN_PREFIX = 'downloader'
# The queue this worker consumes, as `queue_depth` names it.
DOWNLOAD_QUEUE = 'download'
# Span attributes for the format yt-dlp chose (<prefix>.format_id, .acodec, .abr, .ext).
# Plain strings here rather than AttributeNaming members: this pod installs
# discord_core from its pinned tag, so a new member would need a core release first.
DOWNLOAD_FORMAT_ATTRIBUTE_PREFIX = 'download.format'
# How a request ended, set on its downloader.process_request span once it is final (never on a retry or
# an idle poll, which stay uncounted). The collector turns it into a span-metrics dimension, so a spell of
# YouTube blocking shows up as the share of finished requests that needed retries (or failed) even though
# every retried attempt's span stays OK. Four values, bounded:
#   ok              downloaded on the first attempt
#   ok_after_retry  downloaded, but only after one or more retries
#   rejected        the video was declined (private, too long, banned, ...): a decision, not a fault
#   failed          the download failed (retries used up, missing file, no search result)
DOWNLOAD_OUTCOME_ATTRIBUTE = 'download.outcome'
OUTCOME_OK = 'ok'
OUTCOME_OK_AFTER_RETRY = 'ok_after_retry'
OUTCOME_REJECTED = 'rejected'
OUTCOME_FAILED = 'failed'

# YouTube's playability reason when it gives none: what a flagged exit gets for a
# video that is fine, as well as what a dead one gets. Matched at the END of the
# message so a specific reason after "Video unavailable." never counts.
GENERIC_UNAVAILABLE_MESSAGE = 'Video unavailable. This video is not available'
# Key prefixes of the two object stores (discord-bot#1188). Broker and gateway hold the same two
# strings: a key under CACHE_KEY_PREFIX is in the cache bucket, anything else in the queue bucket,
# and the pods cannot import each other, so a change here is a change in all three.
QUEUE_KEY_PREFIX = 'queue/'
CACHE_KEY_PREFIX = 'cache/'
# Idle backoff for the run() consumer loop when no request is pending. Sleeping
# ONLY on the empty path (not before a successful dequeue) keeps back-to-back
# downloads at full throughput while cutting idle allocation churn (OOM fix).
#
# Also paces create_source's NO_EXIT_AVAILABLE yield, where every exit is leased or
# backed off and the item goes straight back on the queue.
#
# A queue that can wake its consumers overrides _wait_for_work instead of sleeping this long (the Redis
# worker does, #1355); the two "no exit available" sleeps below still use it, to pace a failing proxy.
#
# Every idle poll costs redis work per driver, and pool mode runs one driver per
# worker_count, so the pod's floor traffic is this rate times the driver count. The
# trade is pickup latency: a request queued just after a poll waits up to this long
# before any driver sees it, on a path where the download itself then takes seconds.
_IDLE_POLL_BACKOFF_SECONDS = 1.0
# How often a finished result is offered to a broker that is not answering, and for how many tries.
REPORT_ATTEMPTS = 5
REPORT_RETRY_SECONDS = 15
YTDLP_OUTPUT_TEMPLATE = '%(extractor)s.%(id)s.%(ext)s'
# bandit B104: yt-dlp's source-address config, not a server bind; '0.0.0.0' lets the OS pick (avoids ipv6 issues)
YTDLP_SOURCE_ADDRESS = '0.0.0.0'  # nosec B104
# Seconds a failed YouTube download is held off before each retry: the first entry
# before retry 1, and so on. A request gets len(cadence) + 1 attempts in all, and an
# empty cadence means no retries. This default is the old 3 attempts with a 30s
# minimum (30, then 60).
DEFAULT_RETRY_CADENCE = (30, 60)


def parse_retry_cadence(value) -> tuple[int, ...]:
    '''Validate music.download.retry_cadence: a list of non-negative whole seconds.'''
    if not isinstance(value, (list, tuple)) or not all(
            isinstance(item, int) and not isinstance(item, bool) and item >= 0 for item in value):
        raise DiscordBotException(
            f'music.download.retry_cadence must be a list of non-negative whole seconds, got {value!r}')
    return tuple(value)
# What follows "Sign in to confirm you" when YouTube has flagged the exit as a bot. yt-dlp
# 2026.12.6 reworded it from "you're not a bot" to "you're human. This helps protect our
# community from bots"; a message matching neither falls through to the unrecognised-error
# fallback and is recorded as other_error, so a new wording means adding a marker here.
BOT_FLAG_MARKERS = ("not a bot", "you're human")

def match_generator(max_video_length: int, banned_videos_list: List[str]):
    '''
    Generate filters for yt-dlp
    '''
    def filter_function(info, *, incomplete): #pylint:disable=unused-argument
        '''
        Throw errors if filters dont match
        '''
        duration = info.get('duration')
        vid_url = info.get('webpage_url')
        if duration and max_video_length and duration > max_video_length:
            raise VideoTooLong('Video Too Long', user_message=f'Video duration {duration} seconds exceeds max duration of {max_video_length} seconds')
        if vid_url and banned_videos_list:
            for banned_url in banned_videos_list:
                if vid_url == banned_url:
                    raise VideoBanned('Video Banned', user_message='Video is banned by bot maintainer')

    return filter_function


# Longest error text shown in a retry-limit failure. A row is one DapperTable entry and
# the page limit is DISCORD_MAX_MESSAGE_LENGTH (2000); this leaves room for the request
# name, the header and the fence, even for a long display name.
RETRY_LIMIT_ERROR_MAX_CHARS = 500


class DownloadWorkerBase(ABC):
    '''
    Download engine base: the queue-agnostic yt-dlp pipeline + consumer loop.

    Owns everything that does not depend on where the input queue lives — the
    yt-dlp client, backoff/failure tracking, create_source, and the run()
    consumer loop that reports results to the broker.  The per-guild input queue
    is declared here as abstract hooks (submit routes through _enqueue_request;
    the loop pulls via _dequeue_direct / _merged_get_nowait and interrupts
    backoff via backoff_wait) so a subclass can back it with in-memory queues
    (the test-only AsyncioDownloadWorker) or Redis (RedisDownloadWorker).
    '''
    def __init__(
        self,
        logging_config: LoggingConfig,
        download_dir: Path,
        extra_ytdlp_options: dict | None = None,
        max_video_length: int | None = None,
        banned_video_list: List[str] | None = None,
        failure_queue: FailureQueue | None = None,
        wait_period_minimum: int = 30,
        wait_period_max_variance: int = 10,
        bucket_name: str | None = None,
        cache_bucket_name: str | None = None,
        normalize_audio: bool = False,
        broker: BrokerClient | None = None,
        retry_cadence: Sequence[int] = DEFAULT_RETRY_CADENCE,
        egress_mode: str = EGRESS_MODE_HTTP_PROXY,
        egress_exits: List[str] | None = None,
        egress_proxy: dict | None = None,
        suppress_egress_probe_auto_instrumentation: bool = True,
        suppress_download_readiness_auto_instrumentation: bool = True,
    ):
        '''
        Init download engine

        ytdl : YoutubeDL Client
        failure_queue : Optional FailureQueue for tracking download failures
        wait_period_minimum : Minimum backoff wait time in seconds
        wait_period_max_variance : Maximum extra random variance in seconds
        bucket_name : S3 bucket to upload to immediately after download;
                      when set the local file is deleted and DownloadResult.file_name
                      holds the S3 object key instead of a local path
        cache_bucket_name : Set when the queue and cache buckets are split; bucket_name is then
                      the queue bucket and objects are keyed under queue/. This process never
                      touches the cache bucket: the broker moves a song there once it has played.
        broker : MediaBroker for lifecycle status updates; optional for backwards compatibility
        retry_cadence : Seconds to hold a failed request off before each retry, in order.
                                        Its length plus one is the attempts a request gets before
                                        RETRY_LIMIT_EXCEEDED; 0 requeues at once; empty = no retries.
        suppress_egress_probe_auto_instrumentation : passed to PoolExitIpProbe in pool
                                        modes; False re-emits its per-exit probe span.
        suppress_download_readiness_auto_instrumentation : False re-emits the readiness
                                        peek's spans -- see _peek_next_request. Both
                                        default True, i.e. unchanged behaviour, and both
                                        come from the monitoring.tracing config block.

        NOTE both toggles are keyword arguments with defaults on a base class, which
        is the exact shape that has previously let a value configured in the deployed
        ConfigMap never reach the pod: the subclass or the entrypoint omits it and the
        base-class default wins, silently and with the config looking applied. They are
        asserted at the cli entrypoint for that reason, not just here.
        '''
        # Wraps the ytdlp logger so a skipped HLS/DASH fragment can be told apart from
        # YouTube's empty final fragment (see skip_unavailable_fragments below).
        self._fragment_log = FragmentSkipLogger(get_logger('ytdlp', logging_config))
        ytdlopts = {
            'format': 'bestaudio/best',
            'restrictfilenames': True,
            'noplaylist': True,
            'nocheckcertificate': True,
            'ignoreerrors': False,
            'logtostderr': False,
            'logger': self._fragment_log,
            'default_search': 'auto',
            'source_address': YTDLP_SOURCE_ADDRESS,
            # Relative output template + a home path, so a concurrent (pool-mode)
            # download can redirect just its home to a per-request scratch dir
            # (set on the leased client in _create_source) without rebuilding the
            # client. The filename stays per-video, so the S3 cache key is unchanged.
            'outtmpl': YTDLP_OUTPUT_TEMPLATE,
            'paths': {'home': str(download_dir)},
            # Let yt-dlp skip a fragment it cannot fetch (its default). That alone hands
            # back audio with a hole in it, so _reject_lost_fragments fails the download
            # for any skip except the empty final fragment YouTube's HLS manifests can
            # end with (yt-dlp#14997: "Did not get any data blocks" on the last fragment
            # only, nothing missing). Setting this False instead made every such
            # download fail, and a retry gets the same manifest. Set before the extras
            # below so extra_ytdlp_options can still change it.
            'skip_unavailable_fragments': True,
        }
        if extra_ytdlp_options:
            for key, value in extra_ytdlp_options.items():
                ytdlopts[key] = value
        if max_video_length or banned_video_list:
            ytdlopts['match_filter'] = match_generator(max_video_length, banned_video_list)
        # Egress strategy: one object, never None. http-proxy routes every download
        # through a single fixed-proxy client; any other mode leases a distinct exit
        # per download (build_exit_resolver fails loud on an unknown mode). The
        # download path asks self._egress for a client + exit and never branches.
        if egress_mode == EGRESS_MODE_HTTP_PROXY:
            self._egress: Egress = HttpProxyEgress(YoutubeDL(ytdlopts))
        else:
            resolver = build_exit_resolver(egress_mode, egress_proxy)
            # Resolve every exit now so a missing mapping fails at startup, not on
            # the first download that happens to lease that exit.
            for exit_name in egress_exits or []:
                resolver.proxy_url(exit_name)
            self._egress = PoolEgress(
                ExitPool(egress_exits or [], group=city_of, shuffle=True),
                ExitClients(ytdlopts, resolver),
            )
        self._broker = broker
        self._download_dir = download_dir
        self._retry_cadence = parse_retry_cadence(retry_cadence)
        self._max_retries = len(self._retry_cadence) + 1
        self.failure_queue: FailureQueue | None = failure_queue
        self._wait_period_minimum = wait_period_minimum
        self._wait_period_max_variance = wait_period_max_variance
        self._wait_timestamp: float | None = None
        self.bucket_name: str | None = bucket_name
        self.cache_bucket_name: str | None = cache_bucket_name
        self.normalize_audio: bool = normalize_audio
        self.logger = get_logger('download_client', logging_config)
        self.logging_config = logging_config
        # Optional ExitProbe, wired by the downloader entrypoint; None when no
        # probe is configured, in which case exit attribution reads 'unknown'.
        self._exit_probe = None
        # Pool modes lease a different exit per download, so a single-exit probe
        # cannot answer "which IP did THIS download leave from".  Build a per-exit
        # probe instead; the entrypoint schedules its refresh loop.  Until an exit
        # resolves, attribution falls back to the exit name alone as before.
        self._pool_exit_ip_probe = None
        self._suppress_download_readiness_auto_instrumentation = \
            suppress_download_readiness_auto_instrumentation
        if self._egress.is_pool:
            self._pool_exit_ip_probe = PoolExitIpProbe(
                self._egress.exit_names,
                self._egress.client_for_exit,
                suppress_auto_instrumentation=suppress_egress_probe_auto_instrumentation)
            self._pool_exit_ip_probe.set_result_hook(self._on_probe_result)

    async def _on_probe_result(self, exit_name: str, ok: bool) -> None:
        '''A background probe through ``exit_name`` finished. Nothing to do here; subclasses hook it.'''

    @property
    def pool_exit_ip_probe(self):
        '''Per-exit IP probe for pool modes, or None for the fixed proxy.'''
        return self._pool_exit_ip_probe

    def set_exit_probe(self, exit_probe) -> None:
        '''Attach an ExitProbe whose cached exit the download path attributes to.'''
        self._exit_probe = exit_probe

    async def _reserve_youtube_exit(self, _exit_name: str) -> bool:
        '''
        Atomically reserve an exit for a YouTube download; return True once the exit
        is claimed for this download, False if it is unavailable (backed off or
        claimed by another task/pod).

        Base: the in-memory worker keeps no shared per-exit state, so every exit is
        always reservable. The Redis worker overrides this to SET-NX the exit's
        per-exit YouTube window, which gives cross-task + cross-pod exclusion and
        doubles as the per-exit spacing/backoff gate.
        '''
        return True

    async def _reserve_direct_exit(self, _exit_name: str) -> bool:
        '''Reserve an exit for a DIRECT download.  DIRECT items aren't YouTube-rate-
        limited, so an exit is always reservable — the pool's in-pod leased set is
        enough and no cross-pod window is claimed.  Mirrors _reserve_youtube_exit's
        signature so the pool can take either.'''
        return True

    def _log_exit_failure(self, error_type: DownloadErrorType, exit_name: str | None = None) -> None:
        '''
        Log the egress exit a YouTube failure left from, so failures can be grouped
        by exit in Loki without paying the metric cardinality of a per-exit label.
        Shared by the in-process base failure branch and the Redis worker's
        YouTube-failure path so both attribute failures to the exit that was live.

        exit_name is the leased pool exit (pool mode) — it names the exit directly,
        since the probe isn't wired when the pool owns exit selection. When None
        (fixed http-proxy mode) we fall back to the probe-discovered exit.
        '''
        exit_hostname = exit_name if exit_name is not None else cached_exit_hostname(self._exit_probe)
        self.logger.warning('Download failure (%s) attributed to egress exit %s',
                             error_type.value, exit_hostname)

    @property
    def wait_timestamp(self) -> float | None:
        '''The Unix timestamp at which the current backoff period ends, or None.'''
        return self._wait_timestamp

    @wait_timestamp.setter
    def wait_timestamp(self, value: float | None) -> None:
        self._wait_timestamp = value

    def set_wait_timestamp(self, backoff_multiplier: int = 1) -> None:
        '''
        Set the next download wait timestamp with optional backoff multiplier.
        '''
        new_timestamp = int(datetime.now(timezone.utc).timestamp())
        new_timestamp = new_timestamp + (self._wait_period_minimum * backoff_multiplier)
        random.seed(time())
        # bandit B311: backoff jitter, not security-sensitive
        new_timestamp = new_timestamp + (random.randint(1000, self._wait_period_max_variance * 1000) / 1000)  # nosec B311
        self._wait_timestamp = new_timestamp

    async def update_tracking(self, result: DownloadResult, exit_name: str | None = None) -> int | None:
        '''
        Update failure queue and backoff timestamp based on a DownloadResult.
        Returns backoff_seconds_remaining so callers need not re-query.

        exit_name is the exit this download leased (pool mode); it names the exit
        in failure attribution and, in the Redis worker, keys the per-exit backoff
        window.  None on the fixed http-proxy path.

        Async so a Redis-backed subclass can persist shared backoff/failure state
        inline; the in-process base body itself does no awaiting.
        '''
        error_type = result.status.error_type

        if result.status.success:
            if self.failure_queue is not None:
                self.failure_queue.add_item(FailureStatus())
            # Only set backoff timestamp for youtube (or unknown extractor)
            extractor = (result.ytdlp_data or {}).get('extractor')
            if extractor is None or extractor == 'youtube':
                self.set_wait_timestamp()
            return self.backoff_seconds_remaining

        if error_type in {DownloadErrorType.RETRY_LIMIT_EXCEEDED, DownloadErrorType.RETRYABLE, DownloadErrorType.BOT_FLAGGED}:
            self._log_exit_failure(error_type, exit_name)
            if self.failure_queue is not None:
                self.failure_queue.add_item(FailureStatus(
                    success=False,
                    exception_type=error_type.value,
                    exception_message=result.status.error_detail or '',
                ))
                multiplier = 2 ** self.failure_queue.size
            else:
                multiplier = 1
            if result.media_request.search_result.search_type != SearchType.DIRECT:
                self.set_wait_timestamp(backoff_multiplier=multiplier)
            return self.backoff_seconds_remaining

        # Terminal error — minimum wait, no failure item
        if result.media_request.search_result.search_type != SearchType.DIRECT:
            self.set_wait_timestamp()
        return self.backoff_seconds_remaining

    @property
    def backoff_seconds_remaining(self) -> int | None:
        '''
        Seconds remaining in the current backoff period, or None if no timestamp set.
        '''
        if self._wait_timestamp is None:
            return None
        return max(0, int(self._wait_timestamp - datetime.now(timezone.utc).timestamp()))

    @property
    def failure_summary(self) -> str:
        '''
        Human-readable summary of the failure queue.
        '''
        if self.failure_queue is None:
            return '0 failures in queue'
        return self.failure_queue.get_status_summary()

    # ------------------------------------------------------------------
    # Queue interface — backed by the subclass
    # ------------------------------------------------------------------

    @property
    @abstractmethod
    def has_direct_pending(self) -> bool:
        '''True when at least one DIRECT item is waiting to bypass backoff.'''

    @abstractmethod
    async def _enqueue_request(self, guild_id: int, media_request: MediaRequest,
                               priority: int | None = None) -> None:
        '''Route a MediaRequest to the correct input queue based on its search type.'''

    @abstractmethod
    async def _enqueue_deferred_request(self, guild_id: int, media_request: MediaRequest,
                                        ready_at: float) -> None:
        '''Hold a MediaRequest out of the input queue until ready_at (epoch seconds).

        Held requests must survive a pod restart wherever the input queue does —
        a retry parked in process memory on the Redis worker would silently
        vanish, which is exactly the failure the durable queue exists to prevent.
        '''

    @abstractmethod
    async def _promote_ready_retries(self) -> None:
        '''Move every deferred request whose ready_at has passed onto the input queue.

        Called once per consumer-loop iteration, so it runs at the idle poll rate
        per driver; implementations must cost ~one round trip when nothing is due.
        '''

    def _retry_delay_seconds(self, media_request: MediaRequest, retry_count: int) -> int:
        '''Seconds to hold this retry off the queue: entry retry_count of the cadence.

        Returns 0 for DIRECT items (not YouTube-rate-limited, and they bypass
        backoff everywhere else), and for a 0 entry, which re-queues the retry
        immediately. A count past the end of the cadence repeats its last entry.
        '''
        if media_request.search_result.search_type == SearchType.DIRECT or not self._retry_cadence:
            return 0
        return self._retry_cadence[min(max(retry_count - 1, 0), len(self._retry_cadence) - 1)]

    async def _requeue_after_retry(self, media_request: MediaRequest, delay_seconds: int) -> None:
        '''Re-queue a retried request, deferring it when a hold-off applies.'''
        if delay_seconds <= 0:
            await self._enqueue_request(media_request.guild_id, media_request)
            return
        ready_at = datetime.now(timezone.utc).timestamp() + delay_seconds
        await self._enqueue_deferred_request(media_request.guild_id, media_request, ready_at)

    @abstractmethod
    async def block_guild(self, guild_id: int) -> bool:
        '''Block new submissions for a guild (used during shutdown).'''

    @abstractmethod
    async def clear_guild_queue(self, guild_id: int,
                                preserve_predicate: Callable[[MediaRequest], bool] | None = None,
                                ) -> list[MediaRequest]:
        '''Clear the input queue for a guild, returning the dropped requests.'''

    @abstractmethod
    async def queue_size(self, guild_id: int) -> int:
        '''Return the number of pending requests for a guild, or 0 if none.'''

    @abstractmethod
    async def _dequeue_direct(self) -> MediaRequest:
        '''Dequeue the next DIRECT item, raising QueueEmpty if none available.'''

    @abstractmethod
    async def _merged_get_nowait(self) -> MediaRequest:
        '''
        Dequeue the next item across both queues ordered by submission timestamp,
        raising QueueEmpty if both are empty.
        '''

    @abstractmethod
    async def backoff_wait(self, shutdown_event: asyncio.Event) -> None:
        '''
        Wait until the backoff timestamp elapses, the shutdown event fires, or a
        DIRECT item becomes available.

        Raises ExitEarlyException if shutdown is signalled.
        Raises DirectItemAvailableException if a DIRECT item arrives during the wait.
        '''

    async def submit(self, guild_id: int, media_request: MediaRequest,
                     priority: int | None = None) -> None:
        '''Enqueue a MediaRequest for download.'''
        if media_request.span_context is None:
            media_request.span_context = capture_span_context()
        await self._enqueue_request(guild_id, media_request, priority=priority)

    @asynccontextmanager
    async def holding(self, media_request: MediaRequest):
        '''
        Run the body with ``media_request`` held as in progress, so a pod killed in it loses nothing.

        A queue whose pop deletes the request (the Redis worker) overrides this to keep a claim on it,
        refreshed while the body runs and removed when it ends. A queue in a process's own memory dies
        with it, so it has nothing to hold.
        '''
        del media_request
        yield

    async def reap_claims(self, on_drop: Callable[[MediaRequest], Awaitable[None]] | None = None) -> int:
        '''
        Queue again the requests whose pod is gone, and return how many. Nothing to do by default.

        ``on_drop`` is called with each request given up on after too many takes (see ``ClaimedPops.reap``).
        '''
        del on_drop
        return 0

    async def _report_dropped(self, media_request: MediaRequest) -> None:
        '''
        Tell the broker a request was given up on, so whoever waits on it sees a failure.

        The request was taken several times and its pod went away each time, so it is most likely the request
        that takes the pod down; without this the user would see it downloading until the record expires.
        '''
        if self._broker is None:
            return
        await self._report_result(media_request, self._make_error_result(
            DownloadErrorType.RETRY_LIMIT_EXCEEDED, media_request, None,
            'Dropped after the pods working on it stopped repeatedly before finishing',
            user_message='Download failed: the worker handling it stopped repeatedly before it finished'))

    async def _wait_for_work(self, shutdown_event: asyncio.Event) -> None:
        '''
        Wait out an empty queue before the loop runner calls run() again.

        Sleeps _IDLE_POLL_BACKOFF_SECONDS, unless shutdown is already under way. A queue that can wake
        its consumers (the Redis worker) overrides this to block until work arrives instead.
        '''
        if not shutdown_event.is_set():
            await sleep(_IDLE_POLL_BACKOFF_SECONDS)

    async def get_input_nowait(self) -> MediaRequest:
        '''Return the next pending MediaRequest, raising QueueEmpty if none available.'''
        return await self._merged_get_nowait()

    async def _peek_next_request(self) -> MediaRequest:
        '''
        Poll for the next MediaRequest with client instrumentation suppressed.

        run() polls every _IDLE_POLL_BACKOFF_SECONDS whether or not work exists, so
        the redis spans this emits are almost entirely idle noise — with a driver per
        egress exit they were ~98% of the downloader's span volume, at a rate set by
        the poll interval rather than by anything happening.  Suppressing them keeps
        the trace backend describing real work instead of an empty queue.

        The suppression is scoped to the peek alone, so every span that describes a
        download survives: create_source, submit, the audio/upload spans, and the
        redis writes on the result path all run outside this call.  The backoff
        branch's _dequeue_direct() peeks stay instrumented — they only run while a
        backoff is active, which is rare and worth seeing.
        '''
        suppressed = (suppress_instrumentation()
                      if self._suppress_download_readiness_auto_instrumentation
                      else nullcontext())
        with suppressed:
            return await self._merged_get_nowait()

    # ------------------------------------------------------------------
    # Consumer loop
    # ------------------------------------------------------------------

    async def run(self, shutdown_event: asyncio.Event) -> None:
        '''
        Consumer loop: dequeues one MediaRequest, downloads it, and puts a
        DownloadResult onto the result queue.  Retryable errors are requeued
        without emitting to the result queue.  Intended to be driven by
        return_loop_runner as a background task.

        When no backoff is active, items are served from both queues in
        submission-timestamp order (DIRECT and non-DIRECT interleaved).

        When backoff is active, only DIRECT items are served immediately;
        non-DIRECT items wait for the backoff to expire.  A DIRECT item
        arriving mid-wait interrupts the wait via DirectItemAvailableException.
        '''
        # Deferred retries become eligible on wall-clock time, not on an event, so
        # something has to look. This is the only place that runs regardless of
        # which dequeue branch is taken below.
        await self._promote_ready_retries()
        await self.reap_claims(on_drop=self._report_dropped)
        if self.backoff_seconds_remaining:
            try:
                media_request = await self._dequeue_direct()
            except QueueEmpty:
                try:
                    await self.backoff_wait(shutdown_event)
                except DirectItemAvailableException:
                    media_request = await self._dequeue_direct()
                else:
                    try:
                        media_request = await self._peek_next_request()
                    except QueueEmpty:
                        # Idle: nothing ready after backoff — wait for work before the
                        # loop runner re-calls rather than busy-spinning.
                        await self._wait_for_work(shutdown_event)
                        return
        else:
            try:
                media_request = await self._peek_next_request()
            except QueueEmpty:
                # Idle: no pending request — wait for work before the re-poll instead of
                # busy-spinning every ~10ms (which throttled busy downloads too).
                await self._wait_for_work(shutdown_event)
                return

        # One CONSUMER span per claimed item, linked to the span that queued it, so the download's
        # outcome is counted with every other queue's. Everything below happens under it.
        async with consumer_span(f'{OTEL_SPAN_PREFIX}.process_request', DOWNLOAD_QUEUE,
                                 attributes=media_request_attributes(media_request),
                                 span_contexts=[media_request.span_context],
                                 parent=media_request.trace_parent) as span:
            async with self.holding(media_request):
                await self._process(media_request, span)

    async def _process(self, media_request: MediaRequest, span) -> None:
        '''
        Download one claimed request and hand on what came of it.

        A request that was never attempted (every exit busy) or is being retried is not a finished item:
        the first is marked an idle poll so the collector drops it, and a retry leaves the span OK, because
        what comes of it is reported when it ends. A download that ends in a fault is ERROR; one a user
        caused (`is_rejection`) is a decision, and stays OK.
        '''
        request_uuid = str(media_request.uuid)
        # IN_PROGRESS is pushed inside create_source once an exit is actually leased,
        # not here — else a request that finds every exit busy (NO_EXIT_AVAILABLE)
        # would be stamped IN_PROGRESS while it's really still queued, and under
        # sustained pool contention hundreds of waiting requests would show as
        # "in progress" and churn bundle renders.
        try:
            result = await self.create_source(media_request, self._max_retries)
        except asyncio.CancelledError:
            # Only the pod's shutdown cancels a driver, once its drain budget is spent. The pop
            # deleted the request from Redis, so put it back or it is lost.
            await self._requeue_cancelled(media_request)
            raise

        if result.status.error_type == DownloadErrorType.NO_EXIT_AVAILABLE:
            # Pure contention (every exit busy) or the egress proxy being down — the
            # item was never attempted and never left QUEUED. Re-queue it unchanged (no retry_count bump, no RETRY
            # UI); create_source already yielded so this isn't a tight loop.
            mark_idle_poll(span)
            await self._enqueue_request(media_request.guild_id, media_request)
            return

        if not result.status.success and result.status.error_type in {
            DownloadErrorType.RETRYABLE, DownloadErrorType.BOT_FLAGGED
        }:
            media_request.download_retry_information.retry_count += 1
            retry_delay = self._retry_delay_seconds(
                media_request, media_request.download_retry_information.retry_count)
            self.logger.info('Retryable error on "%s" (retry %d/%d in %ds): %s',
                             media_request, media_request.download_retry_information.retry_count,
                             self._max_retries, retry_delay, result.status.error_detail)
            self.logger.info('Failure queue: %s', self.failure_summary)
            if self._broker is not None:
                await self._broker.update_request_status(request_uuid, LifecycleStatusUpdate(
                    event=LifecycleEvent.RETRY,
                    error_detail=result.status.error_detail,
                    # This request's own hold-off, not the pod-global window: with
                    # the retry deferred, the wait is now a real per-request number
                    # rather than "whenever some exit frees".
                    backoff_seconds=retry_delay or self.backoff_seconds_remaining,
                    retry_count=media_request.download_retry_information.retry_count,
                    max_retries=self._max_retries,
                    # Understood failures retry silently; only the terminal
                    # failure (or an unrecognised error) is shown to users.
                    notify=not result.status.understood,
                ))
            await self._requeue_after_retry(media_request, retry_delay)
            return

        # Report the finished result to the broker, which persists a successful
        # download (zone=AVAILABLE) and queues every result for its own result
        # worker to hand on (#1396). The 202 means the result is durably queued.
        if result.status.success:
            retried = media_request.download_retry_information.retry_count > 0
            outcome = OUTCOME_OK_AFTER_RETRY if retried else OUTCOME_OK
        elif is_rejection(result.status.error_type):
            outcome = OUTCOME_REJECTED
        else:
            outcome = OUTCOME_FAILED
            span.set_status(StatusCode.ERROR)
        span.set_attribute(DOWNLOAD_OUTCOME_ATTRIBUTE, outcome)
        if self._broker is not None:
            await self._report_result(media_request, result)

    async def _report_result(self, media_request: MediaRequest, result: DownloadResult) -> None:
        '''
        POST a finished result to the broker, and do not let a broker that is away lose it.

        The HTTP client already rides out a connection refused for a minute (a pod roll). A broker
        away for longer than that used to drop the result and with it the finished download, so the
        POST is repeated, with a pause, before giving up. Giving up, or being cancelled at shutdown,
        puts the request back on the queue: a second download is better than a request that vanishes.
        Repeating is safe because the broker skips a request it has already handed on.
        '''
        for attempt in range(1, REPORT_ATTEMPTS + 1):
            try:
                await self._broker.register_download_result(result)
                return
            except asyncio.CancelledError:
                self.logger.warning('Reporting the result of "%s" cancelled at shutdown, putting the request back',
                                    media_request)
                await self._requeue_cancelled(media_request)
                raise
            except Exception as exc:
                if attempt == REPORT_ATTEMPTS:
                    self.logger.exception('Could not report the result of "%s" after %d attempts, putting the '
                                          'request back', media_request, attempt)
                    await self._requeue_cancelled(media_request)
                    return
                self.logger.warning('Could not report the result of "%s" to the broker (attempt %d of %d), '
                                    'trying again in %ds: %s', media_request, attempt, REPORT_ATTEMPTS,
                                    REPORT_RETRY_SECONDS, exc)
                await sleep(REPORT_RETRY_SECONDS)

    async def _requeue_cancelled(self, media_request: MediaRequest) -> None:
        '''
        Put back a request whose download was cancelled mid-way, for the next pod to take.

        Only before a result is reported: once the broker has a result, queueing the request again
        would download it twice. It goes through ``submit`` so a guild torn down in the meantime
        stays torn down, and keeps its original place in the queue (``queue_order``).
        '''
        self.logger.warning('Download of "%s" cancelled at shutdown, putting it back on the queue', media_request)
        try:
            await self.submit(media_request.guild_id, media_request)
        except PutsBlocked:
            self.logger.info('Guild %s was torn down, dropping "%s"', media_request.guild_id, media_request)

    @staticmethod
    def _retry_limit_message(max_retries: int, error_str: str) -> str:
        '''User-facing failure for an exhausted retry budget.

        Retries are shown only when unrecognised, so for a known-transient error this
        is the first time the user sees the underlying reason.

        The error goes in a code block: Discord does not unfurl links inside one, so
        yt-dlp's appended wiki URLs stop expanding into a GitHub card, and the raw
        text reads as an error rather than prose. The text is whitespace-normalised
        (yt-dlp pads its URLs with double spaces), backticks are neutralised so they
        cannot close the fence early, and the cap keeps a single failure row far below
        the message length a DapperTable page will accept.
        '''
        detail = normalize_ytdlp_error(error_str).replace('`', "'")
        if len(detail) > RETRY_LIMIT_ERROR_MAX_CHARS:
            detail = detail[:RETRY_LIMIT_ERROR_MAX_CHARS - 1] + '\u2026'
        return f'Download failed after {max_retries} attempts:\n```\n{detail}\n```'

    @staticmethod
    def _make_error_result(
        error_type: DownloadErrorType,
        media_request: MediaRequest,
        span_context: dict | None,
        error_detail: str,
        user_message: str | None = None,
        understood: bool = False,
    ) -> DownloadResult:
        '''Build a failed DownloadResult with no file data.'''
        return DownloadResult(
            status=DownloadStatus(success=False, error_type=error_type, user_message=user_message,
                                  error_detail=error_detail, understood=understood),
            media_request=media_request,
            ytdlp_data=None,
            file_name=None,
            span_context=span_context,
        )

    def _reject_lost_fragments(self, data: dict) -> None:
        '''
        Fail a download that yt-dlp finished only by skipping a fragment that may hold
        audio. Must run on the thread that called extract_info (the fragment record is
        per thread).

        Raises the same wording yt-dlp uses when it refuses to skip, so the usual
        classification applies: a known transient, retried on another exit. The file is
        removed first, otherwise the retry finds it and reports the download as done.
        '''
        lost = self._fragment_log.lost_fragments()
        if not lost:
            return
        for entry in (data, *(data.get('entries') or [])):
            for requested in entry.get('requested_downloads') or []:
                Path(requested['filepath']).unlink(missing_ok=True)
        self.logger.warning('yt-dlp skipped fragment(s) %s and finished anyway; discarding the download', lost)
        raise DownloadError(f'fragment {lost[0]} not found, unable to continue')

    def __prepare_data_source(self, media_request: MediaRequest, max_retries: int, egress: DownloadEgress):
        '''
        Prepare source from youtube url

        media_request: Media Request from inputs
        max_retries: Max retries before throwing hands up
        egress: the DownloadEgress this download uses (client + exit)
        '''
        span_attributes = media_request_attributes(media_request)
        # Stamp the exit this download left from: the leased exit in a pool mode, or
        # the probe-discovered exit for the fixed http proxy.
        if egress.exit_name is not None:
            # The lease names the exit; the pool probe supplies its IP once resolved.
            # Both matter: the hostname says which relay was chosen, the IP is what
            # the origin actually saw, and only comparing the two catches a download
            # leaving from an address the lease did not intend.
            exit_hostname = egress.exit_name
            exit_ip = UNKNOWN_EXIT
            if self._pool_exit_ip_probe is not None:
                exit_ip = self._pool_exit_ip_probe.ip_for(egress.exit_name) or UNKNOWN_EXIT
        else:
            exit_hostname, exit_ip = cached_exit_attributes(self._exit_probe)
        span_attributes[AttributeNaming.EGRESS_HOSTNAME.value] = exit_hostname
        span_attributes[AttributeNaming.EGRESS_IP.value] = exit_ip
        with otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.create_source', kind=SpanKind.CLIENT, attributes=span_attributes, links=span_links_from_context(media_request.span_context)) as span:
            span_context = capture_span_context()
            try:
                self._fragment_log.reset()
                data = egress.client.extract_info(media_request.search_result.resolved_search_string, download=media_request.download_file)
                self._reject_lost_fragments(data)
            except MetadataCheckFailedException as error:
                span.record_exception(error)
                span.set_status(StatusCode.OK)
                error_type = DownloadErrorType.BANNED if isinstance(error, VideoBanned) else DownloadErrorType.TOO_LONG
                return self._make_error_result(error_type, media_request, span_context, str(error), user_message=error.user_message)
            except DownloadError as error:
                error_str = str(error)
                if self._egress.is_proxy_unreachable(error):
                    # The egress proxy itself is down (e.g. discord-vpn rolling), so
                    # no exit was ever reached and none is at fault. Requeue as-is
                    # like pool contention: no retry consumed, no exit backed off.
                    span.record_exception(error)
                    span.set_status(StatusCode.OK)
                    self.logger.warning('Egress proxy unreachable, requeueing "%s": %s', media_request, error_str)
                    return self._make_error_result(
                        DownloadErrorType.NO_EXIT_AVAILABLE, media_request, span_context, error_str)
                # Match on a punctuation-folded copy, never the raw string. Production
                # emits U+2019 in "Sign in to confirm you’re not a bot" and pads its
                # appended URLs with double spaces; folding both here means no matcher
                # below has to know that. error_str itself stays raw -- it is what goes
                # on the span and into error_detail.
                match_str = normalize_ytdlp_error(error_str)
                if 'Private video' in match_str:
                    span.set_status(StatusCode.OK)
                    span.record_exception(error)
                    return self._make_error_result(DownloadErrorType.PRIVATE_VIDEO, media_request, span_context, error_str, user_message='Video is private, cannot download')
                if 'This video has been removed for violating' in match_str:
                    span.set_status(StatusCode.OK)
                    span.record_exception(error)
                    return self._make_error_result(DownloadErrorType.TERMS_VIOLATION, media_request, span_context, error_str, user_message='Video is unvailable due to violating terms of service, cannot download')
                if 'Video unavailable' in match_str:
                    span.set_status(StatusCode.OK)
                    span.record_exception(error)
                    # The bare "Video unavailable. This video is not available", with no
                    # reason after it, is also what a blocked exit gets for a video that
                    # plays fine (2026-12-10: one video downloaded at 18:02 and 19:30 and
                    # was refused at 20:57, and it plays in a browser). A specific reason
                    # (partner block, country, closed account) is the video's own and
                    # stays terminal. Retry only the bare form, on the usual retry limit,
                    # so a genuinely dead video costs the same attempts as any other
                    # retryable failure and then gets the same rejection as before. If
                    # yt-dlp ever appends text, this stops matching and falls back to the
                    # old terminal behaviour.
                    if (match_str.rstrip().endswith(GENERIC_UNAVAILABLE_MESSAGE)
                            and media_request.download_retry_information.retry_count + 1 < max_retries):
                        return self._make_error_result(
                            DownloadErrorType.RETRYABLE, media_request, span_context, error_str, understood=True)
                    return self._make_error_result(DownloadErrorType.UNAVAILABLE, media_request, span_context, error_str, user_message='Video is unavailable, cannot download')
                # Match only the stable leading sentence. yt-dlp rewrote the tail of this
                # message -- it used to end "This video may be inappropriate for some
                # users" and now ends "Use --cookies-from-browser or --cookies for the
                # authentication" -- which silently un-matched this branch and dropped
                # every age-gated video into the retryable fallback below. The bot-flag
                # check further down also opens with "Sign in to confirm you" but requires
                # one of BOT_FLAG_MARKERS, so the two stay distinct.
                if 'Sign in to confirm your age' in match_str:
                    span.set_status(StatusCode.OK)
                    span.record_exception(error)
                    return self._make_error_result(DownloadErrorType.AGE_RESTRICTED, media_request, span_context, error_str, user_message='Video is age restricted, cannot download')
                if 'Requested format is not available' in match_str:
                    span.set_status(StatusCode.OK)
                    span.record_exception(error)
                    # The format selector is already 'bestaudio/best', so there is no
                    # other format to fall back to: this error means yt-dlp found no
                    # audio or video format at all. In prod that is YouTube answering
                    # this exit with storyboard images only ("Only images are available
                    # for download", after HTTP 403s on the player calls), the same
                    # exit-level flagging as the bot check above, and a different exit
                    # gets formats for the same video. So retry quietly until the retry
                    # limit. Running out of retries is a failed download, not a verdict on
                    # the video (2026-12-29: every exit was 403ed and the video was filed
                    # under rejected requests), so it ends as RETRY_LIMIT_EXCEEDED like
                    # the bot-flag check below.
                    if media_request.download_retry_information.retry_count + 1 >= max_retries:
                        span.set_status(StatusCode.ERROR)
                        return self._make_error_result(
                            DownloadErrorType.RETRY_LIMIT_EXCEEDED, media_request, span_context, error_str,
                            user_message=self._retry_limit_message(max_retries, error_str))
                    return self._make_error_result(
                        DownloadErrorType.RETRYABLE, media_request, span_context, error_str, understood=True)
                if 'Sign in to confirm you' in match_str and any(marker in match_str for marker in BOT_FLAG_MARKERS):
                    span.record_exception(error)
                    if media_request.download_retry_information.retry_count + 1 >= max_retries:
                        span.set_status(StatusCode.ERROR)
                        return self._make_error_result(
                            DownloadErrorType.RETRY_LIMIT_EXCEEDED, media_request, span_context, error_str,
                            user_message=self._retry_limit_message(max_retries, error_str))
                    span.set_status(StatusCode.OK)
                    return self._make_error_result(
                        DownloadErrorType.BOT_FLAGGED, media_request, span_context, error_str, understood=True)
                # Fallback: no branch above matched. Retrying is the right answer
                # either way, so behaviour is identical -- but the two reasons we get
                # here are not. A socks timeout or a yt-dlp EOFError is understood and
                # transient; a message we simply do not recognise may be a matcher that
                # has gone stale against reworded upstream text, which is precisely how
                # the dead age-gate matcher went unnoticed while it burned every retry
                # and stamped ERROR spans.
                #
                # error_classified separates them, so a Tempo query for false returns
                # matchers to re-check rather than the EOFError burst that would
                # otherwise dominate it and train everyone to ignore the signal.
                understood = is_known_transient(match_str)
                span.set_attribute(AttributeNaming.DOWNLOAD_ERROR_CLASSIFIED.value, understood)
                span.record_exception(error)
                if media_request.download_retry_information.retry_count + 1 >= max_retries:
                    span.set_status(StatusCode.ERROR)
                    return self._make_error_result(
                        DownloadErrorType.RETRY_LIMIT_EXCEEDED, media_request, span_context, error_str,
                        user_message=self._retry_limit_message(max_retries, error_str))
                span.set_status(StatusCode.OK)
                return self._make_error_result(
                    DownloadErrorType.RETRYABLE, media_request, span_context, error_str, understood=understood)
            # Make sure we get the first media_request here
            # Since we don't pass "url" directly anymore
            try:
                data = data['entries'][0]
            except IndexError as error:
                span.set_status(StatusCode.OK)
                span.record_exception(error)
                return self._make_error_result(DownloadErrorType.NOT_FOUND, media_request, span_context, str(error), user_message=f'No videos found for search "{str(media_request)}"')
            # Key Error if a single video is passed
            except KeyError:
                pass

            file_path = None
            if media_request.download_file:
                try:
                    file_path = Path(data['requested_downloads'][0]['filepath'])
                    if not file_path.exists():
                        file_path = None
                except (KeyError, IndexError):
                    file_path = None
                if file_path is None:
                    span.set_status(StatusCode.ERROR)
                    return self._make_error_result(DownloadErrorType.FILE_NOT_FOUND, media_request, span_context, 'No file path returned from download')
                file_size_bytes = file_path.stat().st_size
                # Record what 'bestaudio/best' actually picked. requested_downloads is
                # dropped when DownloadResult projects ytdlp_data, so this is the only
                # place a low-bitrate or video-container fallback is visible.
                chosen = data['requested_downloads'][0]
                chosen_format = {
                    'format_id': chosen.get('format_id'),
                    'acodec': chosen.get('acodec'),
                    'abr': chosen.get('abr'),
                    'ext': chosen.get('ext'),
                    # m3u8_native / http_dash_segments are the fragmented protocols
                    # skip_unavailable_fragments applies to; this shows how often
                    # downloads take them.
                    'protocol': chosen.get('protocol'),
                }
                for key, value in chosen_format.items():
                    span.set_attribute(f'{DOWNLOAD_FORMAT_ATTRIBUTE_PREFIX}.{key}', value if value is not None else 'unknown')
                self.logger.info('Downloaded audio format: id=%s format_id=%s acodec=%s abr=%s ext=%s protocol=%s',
                                 data.get('id'), chosen_format['format_id'], chosen_format['acodec'],
                                 chosen_format['abr'], chosen_format['ext'], chosen_format['protocol'])
            return DownloadResult(status=DownloadStatus(success=True), media_request=media_request, ytdlp_data=data, file_name=file_path, file_size_bytes=file_size_bytes if media_request.download_file else None, span_context=span_context)

    async def __upload_s3(self, file_path: Path):
        if not self.bucket_name:
            return file_path
        with otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.upload_s3', kind=SpanKind.CLIENT):
            # Key is deterministic per video so the same video always maps to the
            # same S3 object, enabling cache reuse across requests.
            # With a single downloader instance this is fine, but if multiple
            # downloaders run concurrently they could race to upload the same key.
            # If concurrency is ever added, consider a download queue or a
            # check-then-skip pattern (list_objects before uploading).
            # Split buckets: the song waits in the queue bucket until it has played. Otherwise it is
            # the cache entry from the start, as before the split.
            key_prefix = QUEUE_KEY_PREFIX if self.cache_bucket_name else CACHE_KEY_PREFIX
            # The key also carries a digest of the bytes, so every later read of the object (the
            # gateway playing it, the broker copying it into the cache) can tell a truncated or
            # corrupt copy from this one. It is still one key per video unless the audio differs.
            # Hashing reads the whole file, so it runs in a worker thread rather than on the loop.
            # upload_file_async hashes again (the signature needs the SHA-256 and it checks the key's
            # digest); that API takes no precomputed digest, so the file is read twice.
            s3_key = key_with_digest(f'{key_prefix}{file_path.name}', await asyncio.to_thread(file_digest, file_path))
            await upload_file_async(self.bucket_name, file_path, s3_key)
            file_path.unlink()
            file_path = Path(s3_key)
        return file_path

    async def create_source(self, media_request: MediaRequest, max_retries: int) -> DownloadResult:
        '''
        Acquire an egress (a client + exit) for this download, run it, and release
        the egress afterwards.  Returns a RETRYABLE result if no exit is available.
        '''
        # DIRECT items aren't YouTube-rate-limited, so they reserve an exit
        # unconditionally; only YouTube items claim the per-exit window (cross-pod
        # exclusion + spacing/backoff) at reserve time.
        reserve = (
            self._reserve_direct_exit
            if media_request.search_result.search_type == SearchType.DIRECT
            else self._reserve_youtube_exit
        )
        egress: DownloadEgress | None = await self._egress.acquire(reserve)
        if egress is None:
            # Pool mode with every exit in-flight or backed off (HttpProxyEgress never
            # returns None). Returning RETRYABLE requeues the item, but the driver loop
            # re-pops immediately — so yield briefly here rather than tight-spinning
            # pop -> reserve-fail -> requeue until an exit frees.
            await sleep(_IDLE_POLL_BACKOFF_SECONDS)
            return self._make_error_result(
                DownloadErrorType.NO_EXIT_AVAILABLE, media_request, None, 'No egress exit available')
        if egress.exit_name is not None:
            # Pool mode: name the exit this download leaves from (the span carries
            # it too, but this is greppable without a tracing backend).
            self.logger.info('Download egress via exit %s', egress.exit_name)
        # Mark IN_PROGRESS only now — an exit is leased and the download is about to
        # run, so a contended (NO_EXIT_AVAILABLE) request never reaches this and stays
        # QUEUED in the bundle.
        if self._broker is not None:
            await self._broker.update_request_status(
                str(media_request.uuid), LifecycleStatusUpdate(event=LifecycleEvent.IN_PROGRESS)
            )
        try:
            return await self._create_source(media_request, max_retries, egress)
        finally:
            self._egress.release(egress)

    async def _create_source(self, media_request: MediaRequest, max_retries: int, egress: DownloadEgress) -> DownloadResult:
        '''
        Download through an acquired egress + post-process. Calls update_tracking on
        the result; PCM conversion runs after it so the backoff timer reflects
        download time only.
        '''
        loop = asyncio.get_running_loop()
        # Isolate concurrent (pool-mode) downloads: two downloads of the SAME video
        # otherwise share the per-video scratch path (%(id)s) and clobber each
        # other — one unlinks the file mid-convert. Redirect this download's home to
        # a per-request subdir; the filename stays per-video so the S3 cache key is
        # unchanged. Safe to mutate the leased client's paths — an exit is held by
        # one download at a time.
        scratch_home = None
        if self._egress.is_pool:
            scratch_home = self._download_dir / str(media_request.uuid)
            scratch_home.mkdir(parents=True, exist_ok=True)
            egress.client.params['paths'] = {'home': str(scratch_home)}
        try:
            to_run = partial(self.__prepare_data_source, media_request=media_request,
                             max_retries=max_retries, egress=egress)
            # to_thread, not run_in_executor: it hands the thread this task's trace context, so the
            # download's spans are children of the claimed item's span instead of roots of their own traces.
            result = await asyncio.to_thread(to_run)
            # An unattempted request (proxy down) must not feed the exit's failure
            # ZSET or extend its backoff window: the exit did nothing wrong.
            if result.status.error_type == DownloadErrorType.NO_EXIT_AVAILABLE:
                # Pace the requeue like the no-exit-leased path, or a down proxy
                # spins pop -> fail -> requeue as fast as the connect is refused.
                await sleep(_IDLE_POLL_BACKOFF_SECONDS)
            else:
                await self.update_tracking(result, egress.exit_name)
            if result.status.success and result.file_name is not None:
                try:
                    expected_duration = (result.ytdlp_data or {}).get('duration')
                    pcm_path = await asyncio.to_thread(edit_audio_file, result.file_name, self.normalize_audio, self.logging_config, expected_duration)
                    post_process_timestamp = datetime.now(timezone.utc)
                    self.logger.info(
                        'Audio post-processing complete: file=%s download_ts=%s post_process_ts=%s',
                        pcm_path, result.download_timestamp, post_process_timestamp,
                    )
                    result = result.model_copy(update={
                        'file_name': pcm_path,
                        # The PCM is what gets uploaded and cached, so the cache
                        # must size THAT, not the compressed download it came
                        # from. s16le/48k stereo runs ~12x the size of a 128 kbps
                        # source; leaving the pre-conversion size here made
                        # max_cache_size_mb evict against a number an order of
                        # magnitude too small, so the bucket ran ~12x its cap.
                        'file_size_bytes': pcm_path.stat().st_size,
                        'post_process_timestamp': post_process_timestamp,
                    })
                except AudioProcessingError as error:
                    self.logger.warning('Audio processing failed for %s', result.file_name)
                    result = result.model_copy(update={
                        'status': DownloadStatus(
                            success=False,
                            error_type=DownloadErrorType.RETRYABLE,
                            user_message='Audio processing failed for download',
                            error_detail=str(error),
                        ),
                    })
                # Finally upload result to s3 and update the filepath
                result.file_name = await self.__upload_s3(result.file_name)
            return result
        finally:
            # In S3 mode the media was uploaded and its local copy unlinked, so the
            # per-request subdir holds only leftover scratch — remove it. (Non-S3 dev
            # mode keeps the file in download_dir and never opens a subdir.)
            if scratch_home is not None and self.bucket_name:
                await loop.run_in_executor(None, partial(shutil.rmtree, scratch_home, ignore_errors=True))
