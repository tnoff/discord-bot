'''
The player queue, as the broker serves it: queue state joined to the entries behind it.

RedisBroker owns media lifecycle (IN_FLIGHT -> AVAILABLE -> CHECKED_OUT); GuildQueueRegistry owns
the ordered per-guild lists.  This class is the join: a queued track is an AVAILABLE entry whose
uuid is on the guild's list, and the playing track is the entry CHECKED_OUT by the guild, named
by the now-playing record.  Keeping it a separate class keeps both of those small, and means the
player queue can change without touching how media moves through the broker.
'''
import asyncio
import logging
from contextvars import Context
from typing import Awaitable, Callable

from opentelemetry.trace import SpanKind

from discord_core.cogs.music_helpers.common import MultipleMutableType
from discord_core.types.checkout_result import CheckoutResult
from discord_core.types.media_download import MediaDownload, media_download_attributes
from discord_core.utils.otel import async_otel_span_wrapper, capture_span_context, span_links_from_context

from discord_broker.interfaces.broker_protocols import (
    BrokerEntry, BundleDispatchSink, ClaimedTrack, GuildQueue, PlayingTrack, Zone, bucket_for_key,
)
from discord_broker.workers.guild_queue_registry import ENQUEUE_OK, GuildQueueRegistry
from discord_broker.workers.play_order import play_order_messages
# Not public API, but it is the one definition of how a download is stored, and a history item
# has to match it so the history worker can rebuild a MediaDownload from either.
from discord_broker.workers.redis_broker import RedisBroker, _download_to_dict

logger = logging.getLogger(__name__)


class GuildQueueBroker:
    '''
    Per-guild player queue operations over a RedisBroker's entries.

    Results that can fail for ordinary reasons (queue full, track already gone) are returned, not
    raised: callers turn them into user-facing messages.
    '''

    def __init__(self, broker: RedisBroker, queues: GuildQueueRegistry,
                 dispatcher: BundleDispatchSink | None = None, record_plays: bool = False,
                 ensure_history_playlist: Callable[[int], Awaitable[int]] | None = None,
                 retire_download: Callable[[MediaDownload | None, bool], Awaitable[None]] | None = None):
        '''
        dispatcher: where the play-order message is pushed.  None disables the message entirely
        (the queue still works), the way the broker's bundle UI does without a dispatcher.
        record_plays: queue every track that plays out for the history worker (workers/
        history_worker).  Off when the broker has no db pod to record them in, so records do not
        pile up in Redis with nothing to drain them.
        ensure_history_playlist: called, off the request, when a gateway opens a guild, so the guild's
        history playlist exists from the first command and holds playlist index 0 (the history worker
        creates it on the first play otherwise). Best-effort: a failure is logged and never fails the
        open. None when there is no db pod.
        retire_download: called, off the request, with a track's download and whether it played to the
        end, once its queue entry is gone; RedisBroker.retire_download moves a played song from the
        queue bucket into the cache and deletes what is left. None when the buckets are not split.
        '''
        self._broker = broker
        self._queues = queues
        self._dispatcher = dispatcher
        self._record_plays = record_plays
        self._ensure_history_playlist = ensure_history_playlist
        self._retire_download = retire_download
        # Strong references: the loop holds a running task only weakly.
        self._ensures: set[asyncio.Task] = set()
        self._retiring: set[asyncio.Task] = set()

    @staticmethod
    def _play_order_key(guild_id: int) -> str:
        return f'{MultipleMutableType.PLAY_ORDER.value}-{guild_id}'

    async def _render(self, guild_id: int) -> None:
        '''
        Push the guild's play-order message to its text channel.

        Called after every change to the queue or the playing track, so the message is always the
        broker's current view.  An empty queue with nothing playing renders as no content, which
        the dispatcher treats as removing the message.  A guild nobody has opened has no channel,
        so there is nowhere to send it.
        '''
        if self._dispatcher is None:
            return
        queue = await self.get_queue(guild_id)
        if queue.text_channel_id is None:
            return
        self._dispatcher.update_mutable(self._play_order_key(guild_id), guild_id,
                                        play_order_messages(queue), queue.text_channel_id)

    async def enqueue(self, guild_id: int, media_request_uuid: str, max_size: int = 0) -> str:
        '''
        Queue an AVAILABLE entry for the guild's player.

        Returns one of the registry's ENQUEUE_* results: ok, closed, full or duplicate.  The
        entry must already be registered with register_download.
        '''
        result = await self._queues.queue_enqueue(guild_id, media_request_uuid, max_size)
        if result == ENQUEUE_OK:
            await self._render(guild_id)
        return result

    async def get_queue(self, guild_id: int) -> GuildQueue:
        '''The guild's queue, now-playing track and pending skip, with entries loaded.'''
        state = await self._queues.queue_state(guild_id)
        uuids = list(state.queue)
        playing_uuid = state.playing['uuid'] if state.playing else None
        if playing_uuid:
            uuids.append(playing_uuid)
        by_uuid = dict(zip(uuids, await self._broker.get_entries(uuids)))

        items = []
        for uuid in state.queue:
            entry = by_uuid[uuid]
            if entry is None:
                logger.warning('Guild %s queue holds %s but its entry is gone', guild_id, uuid)
                continue
            items.append(entry)
        playing = None
        if state.playing:
            playing = PlayingTrack(
                uuid=playing_uuid,
                started_at=float(state.playing['started_at']),
                gateway_id=state.playing['gateway_id'],
                entry=by_uuid[playing_uuid],
            )
        return GuildQueue(version=state.version, items=items, playing=playing,
                          skip_for=state.skip_for, closed=state.closed,
                          text_channel_id=state.text_channel_id)

    async def poll(self, guild_id: int) -> tuple[int, str | None]:
        '''Cheap change check for the gateway: (queue version, uuid a skip is pending for).'''
        return await self._queues.queue_poll(guild_id)

    async def remove(self, guild_id: int, media_request_uuid: str) -> BrokerEntry | None:
        '''
        Take a track out of the queue and drop its entry.

        Returns the entry that was removed, or None if it was not queued (it started playing, or
        was removed, between the caller looking at the queue and getting here).
        '''
        entry = await self._broker.get_entry(media_request_uuid)
        if not await self._queues.queue_remove(guild_id, media_request_uuid):
            return None
        await self._broker.remove(media_request_uuid)
        await self._render(guild_id)
        return entry

    async def bump(self, guild_id: int, media_request_uuid: str) -> BrokerEntry | None:
        '''Move a queued track to the head of the queue. None if it was not queued.'''
        entry = await self._broker.get_entry(media_request_uuid)
        if not await self._queues.queue_bump(guild_id, media_request_uuid):
            return None
        await self._render(guild_id)
        return entry

    async def shuffle(self, guild_id: int) -> bool:
        '''Shuffle the guild's queue.'''
        shuffled = await self._queues.queue_shuffle(guild_id)
        if shuffled:
            await self._render(guild_id)
        return shuffled

    def _spawn_retire(self, download, played: bool) -> None:
        '''
        Dispose of a song's queue-bucket object off the request that ended its queue entry.

        A promotion downloads and re-uploads the whole file, which is too long to make a finishing
        track's request wait for. The task's failure is logged by the callback, not raised.
        '''
        if self._retire_download is None:
            return
        # An empty context and a link, not the request's context: the task outlives the request that ended the entry,
        # so under it the clean-up would be a child of a span long since finished.
        task = asyncio.create_task(self._retire(download, played, capture_span_context()), context=Context())
        self._retiring.add(task)
        task.add_done_callback(self._retire_done)

    async def _retire(self, download, played: bool, requested_by: dict | None) -> None:
        '''Run the clean-up under a span of its own, linked to the request that asked for it; a failure is ERROR.'''
        async with async_otel_span_wrapper('broker.retire_download', kind=SpanKind.INTERNAL,
                                           attributes={**media_download_attributes(download), 'played': played},
                                           links=span_links_from_context(requested_by)):
            await self._retire_download(download, played)

    async def wait_for_retired(self) -> None:
        '''
        Wait for the queue-bucket clean-ups started so far, e.g. before the process exits.

        A clean-up that failed has already been logged by its callback, so it is not raised here.
        '''
        await asyncio.gather(*self._retiring, return_exceptions=True)

    def _retire_done(self, task: asyncio.Task) -> None:
        self._retiring.discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.warning('Retiring a queue-bucket object failed', exc_info=task.exception())

    async def clear(self, guild_id: int) -> int:
        '''Empty the guild's queue, dropping every entry that was in it. Returns how many.'''
        uuids = await self._queues.queue_clear(guild_id)
        for uuid in uuids:
            entry = await self._broker.get_entry(uuid)
            await self._broker.remove(uuid)
            if entry is not None:
                self._spawn_retire(entry.download, played=False)
        if uuids:
            await self._render(guild_id)
        return len(uuids)

    async def claim_next(self, guild_id: int, gateway_id: str) -> ClaimedTrack | None:
        '''
        Take the guild's next track and mark it as playing, or None if the queue is empty.

        Pop, checkout and confirm are separate steps, so a gateway that dies partway through
        is picked up by the next call: the registry hands the same uuid back, and an entry
        already checked out by this guild is accepted rather than refused.  Entries that have
        vanished or cannot be checked out are dropped and the next one tried.
        '''
        while True:
            uuid = await self._queues.queue_claim_next(guild_id)
            if uuid is None:
                return None
            entry = await self._broker.get_entry(uuid)
            checkout = None
            if entry is not None:
                if entry.zone is Zone.CHECKED_OUT and entry.checked_out_by == guild_id:
                    checkout = self._checkout_result(entry)
                else:
                    checkout = await self._broker.checkout(uuid, guild_id)
            if checkout is None:
                logger.warning('Dropping unplayable queued track %s in guild %s', uuid, guild_id)
                await self._queues.drop_claim(guild_id)
                if entry is not None:
                    await self._broker.release(uuid)
                continue
            if not await self._queues.confirm_claim(guild_id, uuid, gateway_id):
                # The guild was closed (or the claim dropped) while we were checking out.
                await self._broker.release(uuid)
                return None
            claimed = ClaimedTrack(entry=await self._broker.get_entry(uuid), checkout=checkout)
            await self._render(guild_id)
            return claimed

    def _checkout_result(self, entry: BrokerEntry) -> CheckoutResult | None:
        '''CheckoutResult for an entry already checked out, None when it has no file to hand over.'''
        if entry.download is None or not entry.download.file_path:
            return None
        key = str(entry.download.file_path)
        return CheckoutResult(s3_key=key, bucket_name=bucket_for_key(key, self._broker.bucket_name, self._broker.cache_bucket_name))

    async def heartbeat(self, guild_id: int, media_request_uuid: str) -> bool:
        '''Keep the guild's now-playing record alive. False if that track is no longer playing.'''
        return await self._queues.playing_heartbeat(guild_id, media_request_uuid)

    async def skip(self, guild_id: int, media_request_uuid: str) -> str:
        '''
        Request a skip of the guild's playing track, if it is still media_request_uuid.

        Returns one of the registry's SKIP_* results.  The gateway acts on it; nothing here
        stops audio.
        '''
        return await self._queues.request_skip(guild_id, media_request_uuid)

    async def finish(self, guild_id: int, media_request_uuid: str, skipped: bool,
                     history_cap: int) -> None:
        '''
        The gateway is done with a track: play ended or it was skipped.

        Clears the now-playing and skip markers, adds the track to the guild's history unless
        it was skipped, then releases its entry.  History is written first because the release
        deletes the entry it is built from.

        With split buckets, a track that played to the end is then moved into the cache (see
        RedisBroker.retire_download) and a skipped one is just deleted from the queue bucket.
        '''
        history_item = None
        entry = await self._broker.get_entry(media_request_uuid)
        if not skipped:
            if entry is not None:
                history_item = {
                    'uuid': media_request_uuid,
                    'guild_id': guild_id,
                    'requester_name': entry.request.requester_name,
                    'requester_id': entry.request.requester_id,
                    'added_from_history': entry.request.added_from_history,
                    **(_download_to_dict(entry.download) if entry.download else {}),
                }
        await self._queues.finish_track(guild_id, media_request_uuid, skipped, history_item, history_cap,
                                        emit_event=self._record_plays)
        await self._broker.release(media_request_uuid)
        if entry is not None:
            self._spawn_retire(entry.download, played=not skipped)
        await self._render(guild_id)

    async def get_history(self, guild_id: int) -> list[dict]:
        '''Tracks that played to the end in this guild, oldest first.'''
        return await self._queues.history_items(guild_id)

    async def close(self, guild_id: int) -> int:
        '''
        Shut the guild's player state down and release everything it held.

        Further enqueues are refused until open.  Returns how many entries were released.
        '''
        queued, claimed, playing = await self._queues.queue_close(guild_id)
        uuids = [uuid for uuid in (playing, claimed, *queued) if uuid]
        for uuid in uuids:
            entry = await self._broker.get_entry(uuid)
            await self._broker.release(uuid)
            if entry is not None:
                self._spawn_retire(entry.download, played=False)
        await self._render(guild_id)
        return len(uuids)

    def _spawn_ensure_history_playlist(self, guild_id: int) -> None:
        '''Make sure the guild has a history playlist, without making the caller wait for the db pod.'''
        if self._ensure_history_playlist is None:
            return

        async def ensure() -> None:
            try:
                await self._ensure_history_playlist(guild_id)
            except Exception:
                # The first recorded play creates it anyway; opening the guild must not depend on it.
                logger.warning('Could not ensure the history playlist for guild %s', guild_id, exc_info=True)

        task = asyncio.create_task(ensure())
        self._ensures.add(task)
        task.add_done_callback(self._ensures.discard)

    async def open(self, guild_id: int, text_channel_id: int) -> str | None:
        '''
        A gateway takes ownership of the guild's player.

        Reopens a closed guild, points the play-order message at text_channel_id (moving the
        existing message if the channel changed), and puts a track the previous owner never
        finished back at the head of the queue.  Returns that track's uuid, or None.
        '''
        previous, recovered = await self._queues.queue_open(guild_id, text_channel_id)
        self._spawn_ensure_history_playlist(guild_id)
        if previous is not None and previous != text_channel_id and self._dispatcher is not None:
            self._dispatcher.update_mutable_channel(self._play_order_key(guild_id), guild_id,
                                                    text_channel_id)
        if recovered is not None:
            # The recovered track is back at the head of the queue, which the message should show.
            await self._render(guild_id)
        return recovered
