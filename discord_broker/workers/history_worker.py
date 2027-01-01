'''
Records tracks that played out: the broker's port of MusicPlayer's post-play loop.

The gateway used to do this itself, from an in-process queue its player filled: count the play in
the guild's analytics, then add the track to the guild's history playlist.  Both are db-pod calls,
so the work moved here with the queue.  `finish` pushes a play record onto a Redis list when a
track plays out (skipped tracks are never recorded, as before) and this drains it.

Playback never waits on this.  A db that is slow or down delays the history, not the music:
records wait in Redis and are retried.  That is better than what it replaces, where a failure lost
the record outright.  The worker claims a record rather than popping it (``history_event_claims``):
it is moved onto the process's own processing list and stays there until it is written, and another
pod's reaper puts a dead process's list back.  Delivery is therefore at-least-once: a worker that is
slow past its lease can have a record written a second time by another pod, which costs one extra
play count at worst.  A shutdown is not a crash: a record cut off by the pod's drain budget is put
back on the list.

A record that can never succeed (no URL to store, say) would block everything behind it if it were
retried forever, so errors are split: ones that say the db could not answer are retried, up to
MAX_ATTEMPTS, and anything else is logged and dropped.
'''
import asyncio
import logging
from enum import Enum

import aiohttp
from opentelemetry.trace.status import StatusCode

from discord_core.exceptions import DatabaseUnavailable
from discord_core.types.playlist import PlaylistItemWrite
from discord_core.utils.loop_health import LoopHealth
from discord_core.utils.otel import consumer_span
from discord_core.utils.queue_depth import WAITING, HeadAges, publish_queue_depth

from discord_broker.workers.guild_queue_registry import GuildQueueRegistry

logger = logging.getLogger(__name__)

LOOP_HISTORY_WORKER = 'history_worker'
# The queue this worker consumes, as `queue_depth` names it.
HISTORY_QUEUE = 'history_event'
# Longest an idle worker waits for a wake token before it looks again; a token is left for every play record
# queued or put back, so this only bounds a token that could not be written.
DEFAULT_IDLE_INTERVAL_SECONDS = 5.0
DEFAULT_ERROR_BACKOFF_SECONDS = 5.0
DEFAULT_REAP_INTERVAL_SECONDS = 30.0
MAX_ATTEMPTS = 5

# The db could not answer, or the call to it failed in transit: worth trying again.
TRANSIENT_ERRORS = (DatabaseUnavailable, aiohttp.ClientError, asyncio.TimeoutError)


class Outcome(Enum):
    '''What one pass over the record list did.'''
    IDLE = 'idle'    # nothing waiting
    DONE = 'done'    # a record was recorded, or dropped as unrecordable
    RETRY = 'retry'  # a record could not be written yet and was put back


class HistoryWorker:
    '''Drains the play-record list into the db pod.'''

    def __init__(self, queues: GuildQueueRegistry, playlists, analytics, max_size: int,
                 idle_interval: float = DEFAULT_IDLE_INTERVAL_SECONDS,
                 error_backoff: float = DEFAULT_ERROR_BACKOFF_SECONDS,
                 max_attempts: int = MAX_ATTEMPTS, reap_interval: float = DEFAULT_REAP_INTERVAL_SECONDS):
        '''
        playlists : something with ensure_history_playlist / record_history_item
        analytics : something with record_play
        max_size : ceiling on a history playlist's item count (music.playlist.server_playlist_max_size)
        '''
        self._queues = queues
        self._playlists = playlists
        self._analytics = analytics
        self._max_size = max_size
        self._idle_interval = idle_interval
        self._error_backoff = error_backoff
        self._max_attempts = max_attempts
        self._reap_interval = reap_interval
        self._history_playlist_ids: dict[int, int] = {}
        self._depth = 0
        # The list stores no queue time, so the oldest wait is how long its head has been watched.
        self._head_ages = HeadAges()
        self._oldest_wait = 0.0
        publish_queue_depth('history_event', lambda: {WAITING: self._depth}, lambda: self._oldest_wait)

    async def ensure_history_playlist(self, guild_id: int) -> int:
        '''The guild's history playlist, created if need be and asked for once per guild per process.'''
        if guild_id not in self._history_playlist_ids:
            self._history_playlist_ids[guild_id] = await self._playlists.ensure_history_playlist(guild_id)
        return self._history_playlist_ids[guild_id]

    async def _record(self, event: dict) -> None:
        '''
        Write one play record.  Mutates `event` to remember what already succeeded, so a retry does
        not count the same play twice when only the playlist write failed.
        '''
        guild_id = int(event['guild_id'])
        if not event.get('analytics_done'):
            await self._analytics.record_play(guild_id, int(event.get('duration') or 0),
                                              bool(event.get('cache_hit')))
            event['analytics_done'] = True
        # A track replayed from history is not added to history again.
        if event.get('added_from_history'):
            return
        # A play with no URL cannot be put in a playlist; say so rather than store an empty row.
        if not event.get('webpage_url'):
            raise ValueError('play record has no webpage_url')
        item = PlaylistItemWrite(video_url=event['webpage_url'], title=event.get('title'),
                                 uploader=event.get('uploader'))
        playlist_id = await self.ensure_history_playlist(guild_id)
        if not await self._playlists.record_history_item(
                playlist_id, item, self._max_size, guild_id=guild_id):
            # The playlist was deleted since we looked it up. The next record asks again.
            del self._history_playlist_ids[guild_id]
            logger.warning('History playlist %s for guild %s no longer exists, dropping %s',
                           playlist_id, guild_id, event.get('webpage_url'))

    async def process_one(self) -> Outcome:
        '''Take one record and write it; see Outcome.'''
        event = await self._queues.pop_history_event()
        if event is None:
            return Outcome.IDLE
        async with consumer_span('broker.record_history_event', HISTORY_QUEUE,
                                 attributes={'discord.guild': int(event.get('guild_id') or 0)}) as span:
            try:
                await self._record(event)
            except asyncio.CancelledError:
                # Only the pod's shutdown cancels the worker, once its drain budget is spent. Put the record
                # back for the next pod; `event` remembers what already succeeded, so the play is not
                # counted twice.
                logger.warning('Recording play of %s in guild %s cancelled at shutdown, putting it back',
                               event.get('webpage_url'), event.get('guild_id'))
                await self._queues.retry_history_event(event)
                raise
            except TRANSIENT_ERRORS as exc:
                span.set_status(StatusCode.ERROR)
                event['attempts'] = int(event.get('attempts', 0)) + 1
                if event['attempts'] >= self._max_attempts:
                    logger.error('Giving up recording play of %s in guild %s after %s attempts: %s',
                                 event.get('webpage_url'), event.get('guild_id'), event['attempts'], exc)
                    await self._queues.ack_history_event()
                    return Outcome.DONE
                logger.warning('Could not record play of %s in guild %s (attempt %s of %s), will retry: %s',
                               event.get('webpage_url'), event.get('guild_id'), event['attempts'],
                               self._max_attempts, exc)
                await self._queues.retry_history_event(event)
                return Outcome.RETRY
            except Exception:
                span.set_status(StatusCode.ERROR)
                logger.exception('Dropping unrecordable play record %s', event)
                await self._queues.ack_history_event()
                return Outcome.DONE
            await self._queues.ack_history_event()
            return Outcome.DONE

    async def run(self, stop_event: asyncio.Event, health: LoopHealth) -> None:
        '''
        Drain until stop_event is set; busy while there are records, waiting for a wake token when idle.

        ``health`` is the worker's loop-health entry, registered (and its heartbeat gauge published) by the pod.
        '''
        reap_at = 0.0
        loop = asyncio.get_running_loop()
        while not stop_event.is_set():
            try:
                await self._queues.refresh_history_lease()
                if loop.time() >= reap_at:
                    reap_at = loop.time() + self._reap_interval
                    reaped = await self._queues.reap_history_events()
                    if reaped:
                        logger.warning('Put back %s play record(s) held by a worker that is gone', reaped)
                outcome = await self.process_one()
            except Exception:
                logger.exception('HistoryWorker :: pass failed')
                health.record_error()
                outcome = Outcome.RETRY
            if outcome is Outcome.DONE:
                health.record_success()
                continue
            if outcome is Outcome.IDLE:
                health.record_success()
            else:
                health.record_error()
            await self._refresh_depth()
            if outcome is Outcome.IDLE and await self._wait_for_record(stop_event):
                continue
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._error_backoff)
            except asyncio.TimeoutError:
                pass

    async def _wait_for_record(self, stop_event: asyncio.Event) -> bool:
        '''
        Block until a play record is queued, shutdown or the idle interval; False if the wait itself failed.

        Called outside run()'s pass guard, where an error would end the worker with nothing logged, so a
        failure is logged and the caller backs off instead.
        '''
        try:
            await self._queues.wait_for_history_event(self._idle_interval, stop_event)
        except Exception:
            logger.exception('HistoryWorker :: wait for a play record failed, backing off')
            return False
        return True

    async def close(self) -> None:
        '''Close the db clients' HTTP sessions.'''
        await self._playlists.close()
        await self._analytics.close()

    async def _refresh_depth(self) -> None:
        try:
            self._depth, head = await self._queues.history_event_backlog()
            self._oldest_wait = self._head_ages.observe_one(head)
        except Exception:
            logger.exception('HistoryWorker :: could not read the record backlog')
