'''
Abstract base class for the media broker plus the cog-facing BrokerClient
Protocol.

MediaBrokerBase is the broker *engine* interface — the Redis-backed engine
and the test-only AsyncioBroker both satisfy it.

BrokerClient is the cog-facing handle.  HttpBrokerClient forwards calls to the
broker pod's BrokerHttpServer; the cog only depends on BrokerClient.
'''
import asyncio
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, List, Protocol

from opentelemetry.trace import SpanKind

from discord_core.types.download import DownloadResult, LifecycleStatusUpdate
from discord_core.types.media_download import MediaDownload
from discord_core.types.media_request import MediaRequest
from discord_core.utils.otel import async_otel_span_wrapper
from discord_core.interfaces.database_protocols import VideoCacheStore
from discord_core.interfaces.result_queue import DownloadResultQueue

from discord_core.interfaces.broker_client_protocol import BrokerClient
from discord_core.interfaces.player_session_store import PlayerSessionStore
from discord_core.types.checkout_result import CheckoutResult

from discord_broker.workers.cache_eviction import count_entries, evict_unlinked, sweep_cache
from discord_broker.workers.cache_manifest import CACHE_KEY_PREFIX, read_manifest
from discord_broker.workers.media_bundle import BundleRenderer, BundleState

# 'main' is the one logger with an OTLP handler at INFO; __name__ loggers only reach root, which ships WARNING and up.
logger = logging.getLogger('main')

#: The least time between two sweeps of the cache bucket for orphans, which list it whole.
SWEEP_INTERVAL_SECONDS = 600

# Object key prefixes (discord-bot#1188). The downloader keys a song under QUEUE_KEY_PREFIX while the
# buckets are split, and the broker moves it to CACHE_KEY_PREFIX in the cache bucket once it has
# played. The downloader and the gateway hold the same two strings; the pods cannot import each other.
QUEUE_KEY_PREFIX = 'queue/'


def bucket_for_key(key: str, bucket_name: str | None, cache_bucket_name: str | None) -> str | None:
    '''
    The bucket an object key lives in.

    The buckets are split (discord-bot#1188) when cache_bucket_name is set: bucket_name is then the
    queue bucket. Which one an object is in is decided by its key, not recorded per object: keys under
    cache/ are in the cache bucket and everything else in the queue bucket. Objects and catalog rows
    from before the split are all cache/ keys in what is now the cache bucket, so nothing is moved.
    Without cache_bucket_name there is one bucket and every key is in bucket_name, as before.
    '''
    if cache_bucket_name and str(key).startswith(CACHE_KEY_PREFIX):
        return cache_bucket_name
    return bucket_name

# Re-exported so callers that already import DownloadResultQueue from
# broker_protocols keep working.  The canonical home is interfaces/result_queue.py
# — kept separate to avoid dragging the broker engine's deps into the dispatcher
# pod, which only needs the Redis WorkQueue/BundleStore from workers/redis_queues.
# CheckoutResult is re-exported for the same reason, and moved for a stronger one:
# it is a plain dataclass that HttpBrokerClient needs, and leaving it here forced
# the HTTP client to import this module — and with it s3_client, which the
# slim search image does not need.  BrokerClient moved to
# interfaces/broker_client_protocol on the same argument.
#
# Those three moves were all made to escape *this* module's imports.  Both deps they
# were escaping are gone from this import chain: annotating video_cache against the
# VideoCacheStore Protocol instead of VideoCacheClient dropped sqlalchemy, and
# discord_core's S3 client (reached via delete_file_async) no longer imports boto3, only
# requests and aiohttp.  The escapes stay: re-homing a type that other modules now import from
# its canonical location would be churn.
__all__ = ['DownloadResultQueue', 'CheckoutResult', 'BrokerClient']


class BundleDispatchSink(Protocol):
    '''Subset of dispatcher methods the broker uses to push bundle UI updates.

    Both MessageDispatcher (dispatcher pod) and HttpDispatchClient
    (broker pod) satisfy it without extending — duck-typed.
    '''
    def update_mutable(self, key: str, guild_id: int, content: list,
                       channel_id: int | None,
                       sticky: bool = True, delete_after: int | None = None) -> Any:
        '''Edit (or send) the mutable Discord message for the given key.'''

    def remove_mutable(self, key: str) -> Any:
        '''Delete the mutable Discord message(s) for the given key.'''

    def update_mutable_channel(self, key: str, guild_id: int, new_channel_id: int) -> Any:
        '''Move the mutable Discord message for the given key to another channel.'''

    def send_message(self, guild_id: int, channel_id: int, content: str,
                     delete_after: int | None = None,
                     allow_404: bool = False,
                     span_context: dict | None = None) -> Any:
        '''Send a plain Discord message (not part of a mutable bundle).'''


class Zone(Enum):
    '''Lifecycle zone for a tracked media item.'''
    IN_FLIGHT = 'in_flight'
    AVAILABLE = 'available'
    CHECKED_OUT = 'checked_out'


@dataclass
class BrokerEntry:
    '''Single entry in the broker registry.'''
    request: MediaRequest
    download: MediaDownload | None = None
    zone: Zone = Zone.IN_FLIGHT
    checked_out_by: int | None = None


@dataclass
class PlayingTrack:
    '''The track a guild's player is playing, as the broker last heard from the gateway.'''
    uuid: str
    started_at: float
    gateway_id: str
    entry: BrokerEntry | None = None


@dataclass
class GuildQueue:
    '''
    A guild's queue, hydrated: entries in play order, not bare uuids.

    version moves on every queue mutation.  items skips uuids whose entry is gone (evicted, or
    expired) -- they are dead weight in the list and a claim will drop them.
    '''
    version: int = 0
    items: List[BrokerEntry] = field(default_factory=list)
    playing: PlayingTrack | None = None
    skip_for: str | None = None
    closed: bool = False
    text_channel_id: int | None = None


@dataclass
class ClaimedTrack:
    '''A track the gateway has taken off the queue and is about to play.'''
    entry: BrokerEntry
    checkout: CheckoutResult


class BundleFlowMixin:
    '''The bundle calls the search pod makes while it expands a `!play` input (#1356).

    Kept apart from MediaBrokerBase so that class stays under the public-method limit. It leans on the
    base's bundle storage and lock, which every subclass of both provides.
    '''

    async def set_bundle_total(self, bundle_uuid: str, total: int) -> None:
        '''Record how many requests the bundle will receive.

        The bundle finalizes itself when that many are attached, which may be right now.
        An unknown bundle is a no-op (it already finished and was dropped, or was deleted).
        '''
        async with self._bundle_lock(bundle_uuid):
            state = await self._load_bundle(bundle_uuid)
            if state is None:
                logger.warning('set_bundle_total called for unknown bundle %s', bundle_uuid)
                return
            renderer = BundleRenderer(state)
            renderer.set_expected_total(total)
            await self._save_bundle(renderer.state)
            await self._render_and_dispatch_bundle_locked(bundle_uuid)

    async def stop_bundle(self, bundle_uuid: str) -> None:
        '''Mark the bundle stopped: requests registered on it from now on are discarded.'''
        async with self._bundle_lock(bundle_uuid):
            state = await self._load_bundle(bundle_uuid)
            if state is None:
                logger.warning('stop_bundle called for unknown bundle %s', bundle_uuid)
                return
            state.stopped = True
            await self._save_bundle(state)

    async def fail_bundle_input(self, bundle_uuid: str, message: str) -> None:
        '''The input behind this bundle could not be expanded: drop the bundle and tell the channel why.'''
        async with self._bundle_lock(bundle_uuid):
            state = await self._load_bundle(bundle_uuid)
            if state is None:
                logger.warning('fail_bundle_input called for unknown bundle %s', bundle_uuid)
                return
            if self.dispatcher is not None:
                self.dispatcher.remove_mutable(f'request_bundle-{bundle_uuid}')
                self.dispatcher.send_message(
                    state.guild_id, state.channel_id, message,
                    delete_after=self.message_delete_after,
                )
            await self._drop_bundle(bundle_uuid)


class MediaBrokerBase(BundleFlowMixin, PlayerSessionStore, ABC):
    '''
    Abstract base for media broker implementations.

    Provides shared cache helpers (check_cache, cache_cleanup) as concrete
    template methods that call the abstract can_evict_base. All other broker
    operations are declared as abstract methods.

    Concrete subclasses must set video_cache, bucket_name and cache_bucket_name in __init__.
    '''

    video_cache: VideoCacheStore | None
    bucket_name: str | None
    cache_bucket_name: str | None

    # ------------------------------------------------------------------
    # Shared cache helpers (template methods)
    #
    # Concrete on the base: RedisBroker and the test-only AsyncioBroker share
    # this eviction body, so it lives here rather than being duplicated per impl.
    # ------------------------------------------------------------------

    async def check_cache(self, media_request: MediaRequest) -> MediaDownload | None:
        '''
        Return a cached MediaDownload for the request URL, or None if no cache hit.

        One read of the URL's manifest in the cache bucket. The guild's link is written before the hit is
        served, so an eviction between here and the player's fetch cannot delete what it is about to play.
        '''
        if not self.video_cache:
            return None
        manifest = await read_manifest(self.cache_bucket_name, str(media_request.search_result.resolved_search_string))
        if manifest is None:
            return None
        await self.video_cache.touch_link(media_request.guild_id, manifest.audio_key, manifest.file_size_bytes)
        return manifest.to_download(media_request)

    async def get_cache_count(self) -> int:
        '''Return how many songs the cache holds (its manifests), or 0 if no cache is configured.'''
        if not self.video_cache:
            return 0
        return await count_entries(self)

    async def cache_cleanup(self) -> bool:
        '''Evict stale cache entries, and now and then sweep up orphans. Returns True if anything was removed.'''
        removed = await self.evict_cache()
        if self.video_cache and time.monotonic() - self._last_sweep >= SWEEP_INTERVAL_SECONDS:
            self._last_sweep = time.monotonic()
            async with async_otel_span_wrapper('music.broker.cache_sweep', kind=SpanKind.INTERNAL) as span:
                swept = await sweep_cache(self)
                span.set_attribute('music.broker.swept_count', swept)
            if swept:
                logger.info('Broker :: Cache sweep removed %s orphaned entries', swept)
            removed += swept
        return removed > 0

    async def evict_cache(self, evict_all: bool = False) -> int:
        '''
        Evict cache entries and return how many were removed.

        evict_all : Drop every guild's links instead of only the ones over the limits.
            Objects a queue or player still holds are skipped as always; the sweep removes them once they are free.
        '''
        if not self.video_cache:
            return 0
        async with async_otel_span_wrapper('music.broker.cache_cleanup', kind=SpanKind.INTERNAL) as span:
            span.set_attribute('music.broker.evict_all', evict_all)
            dropped = await self.video_cache.evict_links(evict_all=evict_all)
            removed = await evict_unlinked(self, dropped)
            span.set_attributes({'music.broker.links_dropped': len(dropped), 'music.broker.evicted_count': removed})
            if dropped:
                logger.info('Broker :: Cache eviction dropped %s links and removed %s cached songs', len(dropped), removed)
            return removed

    # ------------------------------------------------------------------
    # Abstract interface
    # ------------------------------------------------------------------

    @abstractmethod
    async def register_request(self, media_request: MediaRequest) -> None:
        '''Register a new MediaRequest entering the pipeline. Idempotent.'''

    @abstractmethod
    async def update_request_status(self, request_uuid: str, update: LifecycleStatusUpdate) -> None:
        '''Apply a lifecycle status update from the download worker.'''

    @abstractmethod
    async def register_download_result(self, result: DownloadResult) -> MediaDownload:
        '''Create a MediaDownload from a completed DownloadResult and register it.'''

    @abstractmethod
    async def register_download(self, media_download: MediaDownload) -> None:
        '''Associate a completed download with its request and move it to AVAILABLE.'''

    @abstractmethod
    async def checkout(self, media_request_uuid: str, guild_id: int) -> CheckoutResult | None:
        '''Mark an entry CHECKED_OUT; returns a CheckoutResult with s3_key
        (the bot downloads from S3), or None if the entry is unknown.'''

    @abstractmethod
    async def remove(self, media_request_uuid: str) -> None:
        '''Remove an entry from the registry without touching any files.'''

    @abstractmethod
    async def release(self, media_request_uuid: str) -> None:
        '''Release a CHECKED_OUT entry and clean up the guild-specific file.'''

    @abstractmethod
    async def discard(self, media_request_uuid: str) -> None:
        '''Remove an entry that was registered but could not be enqueued.'''

    @abstractmethod
    async def can_evict_request(self, media_request_uuid: str) -> bool:
        '''True if the guild-specific copy for this request is safe to delete.'''

    @abstractmethod
    async def can_evict_base(self, webpage_url: str) -> bool:
        '''True if the shared cached base file for this URL is safe to delete.'''

    @abstractmethod
    async def get_entry(self, media_request_uuid: str) -> BrokerEntry | None:
        '''Return the registry entry for a given UUID, or None if not present.'''

    @abstractmethod
    async def get_checked_out_by(self, guild_id: int) -> List[BrokerEntry]:
        '''Return all entries currently checked out by the given guild.'''

    # Player-session persistence is inherited from PlayerSessionStore — it is
    # player state the broker merely hosts, not media-broker business, so it
    # lives in its own module rather than widening this interface.

    # ------------------------------------------------------------------
    # Bundle lifecycle (broker-owned MultiMediaRequestBundle replacement)
    #
    # The lifecycle methods below are concrete and route storage through the
    # abstract _load_bundle / _save_bundle / _drop_bundle hooks each impl
    # provides.  Keeping the orchestration here avoids duplicating the
    # "construct renderer, mutate, persist" pattern across AsyncioBroker
    # and RedisBroker.
    # ------------------------------------------------------------------

    def __init__(self, video_cache: VideoCacheStore | None = None,
                 bucket_name: str | None = None,
                 cache_bucket_name: str | None = None,
                 dispatcher: 'BundleDispatchSink | None' = None,
                 message_delete_after: int | None = None):
        '''Common construction for all broker impls.

        dispatcher: pushes bundle-UI updates to Discord.  None disables UI
        emission (helper methods short-circuit) so unit tests can run without
        one.

        message_delete_after: seconds after which Discord auto-expires a
        finished bundle's "Completed N/N" summary (and the failure
        summary).  None leaves them until manually removed.
        '''
        if video_cache is not None and not cache_bucket_name:
            # A cached song is committed when it is promoted out of the queue bucket (#1571), so the cache
            # needs the split buckets. Without them there is no promotion to hang the commit on.
            logger.warning('The video cache needs music.storage.cache_bucket_name; running without a cache')
            video_cache = None
        self.video_cache = video_cache
        self._last_sweep = float('-inf')
        self.bucket_name = bucket_name
        self.cache_bucket_name = cache_bucket_name
        self.dispatcher = dispatcher
        self.message_delete_after = message_delete_after
        # Per-bundle locks for the in-memory default impl.  Without
        # serialisation, register_request and the download worker's
        # lifecycle pushes can both read the same snapshot, both modify
        # it, and the loser's update gets silently dropped — that's the
        # bug behind "playlist queue with 3 items only counts 2".  The
        # RedisBroker override switches to a redis-backed lock so the
        # serialisation works across multiple broker pods in HA.
        self._bundle_locks: dict[str, asyncio.Lock] = {}

    def _bundle_lock(self, bundle_uuid: str):
        '''Return an async context manager serializing mutations to bundle_uuid.

        Default implementation is a process-local asyncio.Lock — correct for
        in-memory brokers (AsyncioBroker) and for single-pod deployments of
        any other impl.  RedisBroker overrides this to use a redis-side
        SET NX EX lock so multiple broker pods stay in sync.'''
        lock = self._bundle_locks.get(bundle_uuid)
        if lock is None:
            lock = asyncio.Lock()
            self._bundle_locks[bundle_uuid] = lock
        return lock

    @abstractmethod
    async def _load_bundle(self, bundle_uuid: str) -> BundleState | None:
        '''Read the bundle state from the impl's storage, or None if absent.'''

    @abstractmethod
    async def _save_bundle(self, state: BundleState) -> None:
        '''Persist the bundle state in the impl's storage.'''

    @abstractmethod
    async def _drop_bundle(self, bundle_uuid: str) -> None:
        '''Delete the bundle from the impl's storage.'''

    @abstractmethod
    async def list_bundles_for_guild(self, guild_id: int) -> list[str]:
        '''Return uuids of every bundle currently stored for this guild.

        Point-in-time snapshot; bundles may be added or removed concurrently.
        Used by the cog on guild cleanup to know which bundles to tear down.
        '''

    async def _render_and_dispatch_bundle(self, bundle_uuid: str) -> None:
        '''Re-render a bundle and push its content to the dispatcher.

        Idempotent — safe to call repeatedly.  Always advances counters /
        stored_status based on the latest lifecycle stages; dispatch + summary
        emission are skipped when no dispatcher is wired.  No-op when the
        bundle is absent or shut down.

        The whole load-render-save flow runs under the per-bundle lock so it
        is serialised against concurrent register_request / lifecycle pushes
        — otherwise a stale snapshot can overwrite a freshly-added request.
        '''
        async with self._bundle_lock(bundle_uuid):
            await self._render_and_dispatch_bundle_locked(bundle_uuid)

    async def _render_and_dispatch_bundle_locked(self, bundle_uuid: str) -> None:
        '''Body of _render_and_dispatch_bundle, expected to be called with the
        per-bundle lock already held.  Helpers that already hold the lock
        (register_request etc.) call this directly to avoid re-entry.'''
        state = await self._load_bundle(bundle_uuid)
        if state is None or state.is_shutdown:
            return
        renderer = BundleRenderer(state)
        renderer.update_request_status()
        # Persist counter / stored_status updates regardless of dispatcher —
        # tests and HA-mode consumers may inspect state without a dispatcher
        # ever firing.
        await self._save_bundle(renderer.state)
        if self.dispatcher is None:
            return
        # Defer dispatches during the enqueue phase of multi-track bundles.
        # create_bundle has already dispatched the initial "Processing X"
        # banner; without this guard, every register_request + lifecycle push
        # in the loop would re-edit the Discord message, racing cache hits
        # and downloads to produce visual jitter.  finalize_bundle flips
        # all_requests_enqueued=True and is the next dispatch.
        if (state.has_search_banner and not state.all_requests_enqueued
                and state.bundled_requests):
            return
        content = renderer.print()
        # A finished bundle's "Completed N/N" summary is dispatched with a
        # delete_after so Discord auto-expires it (the pre-broker behaviour).
        # But that delete_after makes the message dispatcher drop its mutable
        # tracking for the key, so a *second* finished-render — which fires for
        # every later lifecycle push on a bundled request (e.g. as a playlist
        # plays through) — would create a fresh duplicate summary instead of
        # editing the original.  Dispatch the terminal summary exactly once.
        final_summary = renderer.finished
        already_dispatched_final = final_summary and renderer.state.summary_dispatched
        if content and not already_dispatched_final:
            self.dispatcher.update_mutable(
                f'request_bundle-{bundle_uuid}',
                renderer.state.guild_id, content, renderer.state.channel_id,
                sticky=False,
                delete_after=self.message_delete_after if final_summary else None,
            )
            if final_summary:
                renderer.state.summary_dispatched = True
        # Best-effort failure summary — a separate Discord message, not an edit,
        # so it goes through send_message.
        failure = renderer.get_failure_summary()
        if failure:
            for msg in failure:
                self.dispatcher.send_message(
                    renderer.state.guild_id, renderer.state.channel_id, msg,
                    delete_after=self.message_delete_after,
                )
        # Resave to preserve sent flags after summary emission.
        await self._save_bundle(renderer.state)
        # Single-track bundles render to '' once their request reaches a
        # terminal stage — there's no banner to keep visible.  Without this
        # the previous IN_PROGRESS render ("Downloading…")
        # sits forever as a stale Discord message.  Tear it down here so the
        # cog doesn't have to chase per-completion cleanup.
        # Multi-track bundles keep their final "Completed N/N" summary (content
        # is non-empty); it was dispatched above with delete_after, so Discord
        # auto-expires it — the pre-broker behaviour — and the bundle stays
        # tracked (queryable) until then.
        if not content and renderer.finished:
            self.dispatcher.remove_mutable(f'request_bundle-{bundle_uuid}')
            await self._drop_bundle(bundle_uuid)

    async def _maybe_render_bundle(self, media_request: MediaRequest | None) -> None:
        '''Render the request's bundle if it has one.'''
        if media_request is None or not media_request.bundle_uuid:
            return
        await self._render_and_dispatch_bundle(media_request.bundle_uuid)

    async def create_bundle(self, guild_id: int, channel_id: int,
                            input_string: str | None = None,
                            has_search_banner: bool = False,
                            bundle_uuid: str | None = None) -> str:
        '''Create a new bundle and return its uuid.

        input_string drives the placeholder / banner row; has_search_banner
        flips the bundle into multi-track mode where the banner persists and
        carries progress counters.

        bundle_uuid lets the caller pick the uuid, so a retried create is the same bundle:
        when one with that uuid already exists it is returned untouched and nothing is
        dispatched again.
        '''
        fields = {'guild_id': guild_id, 'channel_id': channel_id,
                  'input_string': input_string, 'has_search_banner': has_search_banner}
        if bundle_uuid is not None:
            fields['uuid'] = bundle_uuid
        state = BundleState(**fields)
        async with self._bundle_lock(state.uuid):
            if bundle_uuid is not None and await self._load_bundle(bundle_uuid) is not None:
                return bundle_uuid
            # Constructing the renderer seeds row 0 (placeholder or banner);
            # we only persist the BundleState — the table is rebuilt on demand.
            BundleRenderer(state)
            await self._save_bundle(state)
            # Initial dispatch — user sees the "Processing X" banner immediately.
            # Subsequent register_request / lifecycle pushes during the enqueue
            # loop are suppressed by the defer guard so the message doesn't
            # churn before finalize_bundle.
            await self._render_and_dispatch_bundle_locked(state.uuid)
        return state.uuid

    async def finalize_bundle(self, bundle_uuid: str) -> None:
        '''Lock pagination on a bundle: mark all_requests_enqueued and trigger
        the first full render.  Called once after every register_request for
        the bundle has been issued.'''
        async with self._bundle_lock(bundle_uuid):
            state = await self._load_bundle(bundle_uuid)
            if state is None:
                logger.warning('finalize_bundle called for unknown bundle %s', bundle_uuid)
                return
            renderer = BundleRenderer(state)
            renderer.all_requests_added()
            await self._save_bundle(renderer.state)
            await self._render_and_dispatch_bundle_locked(bundle_uuid)

    async def delete_bundle(self, bundle_uuid: str) -> None:
        '''Tear down a bundle: tell the dispatcher to drop its Discord messages
        and wipe the broker's stored state.'''
        async with self._bundle_lock(bundle_uuid):
            if self.dispatcher is not None:
                self.dispatcher.remove_mutable(f'request_bundle-{bundle_uuid}')
            await self._drop_bundle(bundle_uuid)
