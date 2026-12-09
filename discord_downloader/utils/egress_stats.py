'''
Long-term per-exit outcome counts, written to object storage.

Mimir and Tempo keep data for a short window on purpose, so a slow-burning problem with one
egress exit is invisible once it ages out.  ``EgressStatsTracker`` keeps counts per
``(exit, outcome)`` in memory and, every few minutes, writes them as one small JSONL object:

    egress-stats/<yyyy-mm-dd>/<instance>-<hhmmss>.jsonl

Objects are written once and never updated, so downloader pods running side by side cannot
race on a key.  A separate job rolls each finished day up (see tnoff/discord-bot#1327).

Counting is per attempt, not per request, and never touches the download path's outcome: a
failed flush keeps its counts for the next one and only logs.
'''
import asyncio
import json
import socket
import tempfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Awaitable, Callable

from s3_client.aio import upload_file_async

from discord_core.types.download import DownloadErrorType, DownloadResult
from discord_core.utils.common import LoggingConfig, get_logger

KEY_PREFIX = 'egress-stats'
DEFAULT_FLUSH_INTERVAL_SECONDS = 300.0

OUTCOME_SUCCESS = 'success'
OUTCOME_NETWORK_UNREACHABLE = 'network_unreachable'
OUTCOME_TIMED_OUT = 'timed_out'
OUTCOME_BOT_FLAGGED = 'bot_flagged'
OUTCOME_OTHER_ERROR = 'other_error'
# Not a download outcome: the background IP probe through this exit failed.
OUTCOME_PROBE_FAILED = 'probe_failed'

# Failures that say something about the exit. Checked in order against the error detail.
_ERROR_MARKERS = (
    ('Network unreachable', OUTCOME_NETWORK_UNREACHABLE),
    ('timed out', OUTCOME_TIMED_OUT),
)
# Only these error types can be the exit's fault. A private or too-long video, or an item that
# was never attempted, says nothing about the exit and is not counted.
_EXIT_ERROR_TYPES = frozenset({
    DownloadErrorType.RETRYABLE,
    DownloadErrorType.RETRY_LIMIT_EXCEEDED,
    DownloadErrorType.BOT_FLAGGED,
})


def classify_outcome(result: DownloadResult) -> str | None:
    '''
    The outcome to count for one download attempt, or None when it says nothing about the exit.
    '''
    if result.status.success:
        return OUTCOME_SUCCESS
    error_type = result.status.error_type
    if error_type not in _EXIT_ERROR_TYPES:
        return None
    if error_type == DownloadErrorType.BOT_FLAGGED:
        return OUTCOME_BOT_FLAGGED
    detail = result.status.error_detail or ''
    for marker, outcome in _ERROR_MARKERS:
        if marker in detail:
            return outcome
    return OUTCOME_OTHER_ERROR


async def flush_until_stopped(flush: Callable[[], Awaitable], stop_event: asyncio.Event,
                              interval: float) -> None:
    '''Call ``flush`` every ``interval`` seconds until ``stop_event`` is set, then once more.'''
    while True:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
        await flush()
        if stop_event.is_set():
            return


class EgressStatsTracker:
    '''
    In-memory ``(exit, outcome)`` counts, flushed to ``bucket_name`` as write-once JSONL objects.

    All methods run on the event loop, so the counter needs no lock: ``flush`` swaps it out in
    one synchronous step before its first await.
    '''

    def __init__(self, bucket_name: str, instance_id: str | None = None,
                 clock: Callable[[], datetime] | None = None, logging_config: LoggingConfig | None = None,
                 recent=None):
        '''
        bucket_name : bucket the objects are written to.
        instance_id : names this pod in the key; defaults to the hostname (the pod name).
        clock : returns the current UTC time (injectable for tests).
        logging_config : the pod's logging config.  The logger comes from ``get_logger`` like the
            download client's, because a bare module logger inherits the root's WARNING level and
            the INFO line after a flush would never be emitted.
        recent : optional ``RecentOutcomes``; every counted outcome is also handed to it, so the
            sweep can judge by the last N attempts (see egress_recent).
        '''
        self.logger = get_logger('egress_stats', logging_config)
        self._bucket_name = bucket_name
        self._instance_id = instance_id or socket.gethostname()
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._recent = recent
        self._counts: Counter = Counter()
        self._window_start: datetime | None = None

    @property
    def recent(self):
        '''The ``RecentOutcomes`` fed alongside the counts, or None.'''
        return self._recent

    def record(self, exit_name: str | None, outcome: str | None) -> None:
        '''
        Count one outcome for an exit.  Ignored without an exit (the fixed proxy has no exit
        name) or without an outcome (an attempt that says nothing about the exit).
        '''
        if exit_name is None or outcome is None:
            return
        if self._window_start is None:
            self._window_start = self._clock()
        self._counts[(exit_name, outcome)] += 1
        if self._recent is not None:
            self._recent.record(exit_name, outcome)

    def record_result(self, result: DownloadResult, exit_name: str | None) -> None:
        '''Classify a finished download attempt and count it.'''
        self.record(exit_name, classify_outcome(result))

    def record_probe_failure(self, exit_name: str) -> None:
        '''Count a failed background probe through an exit.'''
        self.record(exit_name, OUTCOME_PROBE_FAILED)

    def _key(self, window_end: datetime) -> str:
        return (f'{KEY_PREFIX}/{window_end:%Y-%m-%d}/'
                f'{self._instance_id}-{window_end:%H%M%S}.jsonl')

    def _lines(self, counts: Counter, window_start: datetime, window_end: datetime) -> str:
        return ''.join(
            json.dumps({
                'exit': exit_name,
                'outcome': outcome,
                'count': count,
                'window_start': window_start.isoformat(),
                'window_end': window_end.isoformat(),
            }, sort_keys=True) + '\n'
            for (exit_name, outcome), count in sorted(counts.items()))

    async def flush(self) -> bool:
        '''
        Write the counts since the last flush.  Returns True when there was nothing to write
        or the upload succeeded.  A failed upload folds the counts back in for the next flush
        and never raises.
        '''
        if not self._counts:
            return True
        counts, window_start = self._counts, self._window_start
        self._counts, self._window_start = Counter(), None
        window_end = self._clock()
        key = self._key(window_end)
        try:
            with tempfile.TemporaryDirectory() as tmp_dir:
                path = Path(tmp_dir) / 'stats.jsonl'
                await asyncio.to_thread(
                    path.write_text, self._lines(counts, window_start, window_end), encoding='utf-8')
                await upload_file_async(self._bucket_name, path, key)
        except Exception as exc:  # pylint: disable=broad-exception-caught
            self.logger.warning('EgressStatsTracker :: flush to %s failed (%s); keeping counts', key, exc)
            self._counts.update(counts)
            self._window_start = min(window_start, self._window_start or window_start)
            return False
        self.logger.info('EgressStatsTracker :: wrote %d counts (%d attempts) to %s',
                    len(counts), sum(counts.values()), key)
        return True

    async def run(self, stop_event: asyncio.Event,
                  interval: float = DEFAULT_FLUSH_INTERVAL_SECONDS) -> None:
        '''Flush every ``interval`` seconds until stop_event is set, then once more.'''
        await flush_until_stopped(self.flush, stop_event, interval)
