'''Tests for EgressStatsTracker: per-exit outcome counts written to object storage.'''
import asyncio
import itertools
import json
import logging
from datetime import datetime, timezone

import pytest

from discord_core.types.download import DownloadErrorType, DownloadResult, DownloadStatus
from testing.helpers import fake_source_dict, generate_fake_context

from discord_downloader.utils import egress_stats
from discord_downloader.utils.egress_stats import EgressStatsTracker, classify_outcome

T0 = datetime(2026, 12, 5, 8, 0, 0, tzinfo=timezone.utc)
T1 = datetime(2026, 12, 5, 8, 5, 0, tzinfo=timezone.utc)


def _result(success, error_type=None, error_detail=None):
    '''A DownloadResult carrying the given status.'''
    return DownloadResult(
        status=DownloadStatus(success=success, error_type=error_type, error_detail=error_detail),
        media_request=fake_source_dict(generate_fake_context()),
        ytdlp_data=None, file_name=None)


@pytest.mark.parametrize('result,expected', [
    (_result(True), 'success'),
    (_result(False, DownloadErrorType.BOT_FLAGGED, 'Sign in to confirm'), 'bot_flagged'),
    (_result(False, DownloadErrorType.RETRYABLE, "Socks5Error(3, 'Network unreachable')"),
     'network_unreachable'),
    (_result(False, DownloadErrorType.RETRY_LIMIT_EXCEEDED, 'Connection to x timed out'), 'timed_out'),
    (_result(False, DownloadErrorType.RETRYABLE, 'boom'), 'other_error'),
    (_result(False, DownloadErrorType.RETRYABLE), 'other_error'),
    # Not the exit's fault, or never attempted: not counted.
    (_result(False, DownloadErrorType.PRIVATE_VIDEO, 'private'), None),
    (_result(False, DownloadErrorType.TOO_LONG, 'long'), None),
    (_result(False, DownloadErrorType.NO_EXIT_AVAILABLE), None),
])
def test_classify_outcome(result, expected):
    '''Failures that say something about the exit are bucketed; the rest are skipped.'''
    assert classify_outcome(result) == expected


def _tracker(mocker):
    '''A tracker with a fake clock and a mocked upload.'''
    times = itertools.chain([T0], itertools.repeat(T1))
    upload = mocker.patch.object(egress_stats, 'upload_file_async', new=mocker.AsyncMock())
    uploaded = []

    async def capture(bucket, path, key):
        uploaded.append((bucket, key, path.read_text(encoding='utf-8')))
        return True
    upload.side_effect = capture
    tracker = EgressStatsTracker('stats-bucket', instance_id='pod-a', clock=lambda: next(times))
    return tracker, upload, uploaded


@pytest.mark.asyncio
async def test_flush_writes_one_jsonl_object_per_window(mocker):
    '''Counts are written once, keyed by day, pod and flush time, one line per (exit, outcome).'''
    tracker, upload, uploaded = _tracker(mocker)
    tracker.record('us-dal-wg-001', 'success')
    tracker.record('us-dal-wg-001', 'success')
    tracker.record('us-dal-wg-001', 'network_unreachable')
    tracker.record_result(_result(True), 'us-sea-wg-001')
    tracker.record_probe_failure('us-dal-wg-001')

    assert await tracker.flush() is True

    upload.assert_awaited_once()
    bucket, key, body = uploaded[0]
    assert bucket == 'stats-bucket'
    assert key == 'egress-stats/2026-12-05/pod-a-080500.jsonl'
    rows = [json.loads(line) for line in body.splitlines()]
    assert [(r['exit'], r['outcome'], r['count']) for r in rows] == [
        ('us-dal-wg-001', 'network_unreachable', 1),
        ('us-dal-wg-001', 'probe_failed', 1),
        ('us-dal-wg-001', 'success', 2),
        ('us-sea-wg-001', 'success', 1),
    ]
    assert rows[0]['window_start'] == T0.isoformat()
    assert rows[0]['window_end'] == T1.isoformat()


@pytest.mark.asyncio
async def test_flush_logs_what_it_wrote(mocker, caplog):
    '''A successful flush leaves one line saying how much went where.'''
    tracker, _, _ = _tracker(mocker)
    tracker.record('x', 'success')
    tracker.record('x', 'success')
    tracker.record('y', 'bot_flagged')
    with caplog.at_level('INFO', logger=tracker.logger.name):
        await tracker.flush()
    assert 'wrote 2 counts (3 attempts) to egress-stats/2026-12-05/pod-a-080500.jsonl' in caplog.text


def test_logger_emits_info_whatever_the_root_level(mocker):
    '''A bare module logger inherits the root's WARNING level and drops the flush line; this one does not.'''
    tracker, _, _ = _tracker(mocker)
    assert logging.getLogger().getEffectiveLevel() > logging.INFO
    assert tracker.logger.isEnabledFor(logging.INFO)


@pytest.mark.asyncio
async def test_flush_with_nothing_to_write_uploads_nothing(mocker):
    '''An idle window writes no object.'''
    tracker, upload, _ = _tracker(mocker)
    assert await tracker.flush() is True
    upload.assert_not_awaited()


@pytest.mark.asyncio
async def test_flush_resets_counts(mocker):
    '''Each object holds only the attempts since the previous flush.'''
    tracker, upload, _ = _tracker(mocker)
    tracker.record('a', 'success')
    await tracker.flush()
    await tracker.flush()
    assert upload.await_count == 1


def test_record_ignores_missing_exit_or_outcome(mocker):
    '''The fixed proxy has no exit name, and some attempts have no outcome: neither is counted.'''
    tracker, _, _ = _tracker(mocker)
    tracker.record(None, 'success')
    tracker.record('a', None)
    assert not tracker._counts  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_failed_upload_keeps_the_counts_for_the_next_flush(mocker):
    '''A flush that fails does not lose its counts, does not raise, and merges with new ones.'''
    tracker, upload, uploaded = _tracker(mocker)
    upload.side_effect = RuntimeError('store down')
    tracker.record('a', 'success')

    assert await tracker.flush() is False

    tracker.record('a', 'success')

    async def capture(bucket, path, key):
        uploaded.append((bucket, key, path.read_text(encoding='utf-8')))
    upload.side_effect = capture
    assert await tracker.flush() is True
    assert json.loads(uploaded[0][2])['count'] == 2


@pytest.mark.asyncio
async def test_failed_upload_with_a_newer_window_keeps_the_older_start(mocker):
    '''Counts recorded while a flush fails keep the earliest window start.'''
    tracker, upload, uploaded = _tracker(mocker)

    async def fail_after_new_record(*_args):
        tracker.record('b', 'success')
        raise RuntimeError('store down')
    upload.side_effect = fail_after_new_record
    tracker.record('a', 'success')
    assert await tracker.flush() is False

    async def capture(_bucket, path, _key):
        uploaded.append((None, None, path.read_text(encoding='utf-8')))
    upload.side_effect = capture
    await tracker.flush()
    assert json.loads(uploaded[0][2].splitlines()[0])['window_start'] == T0.isoformat()


def test_default_instance_id_is_the_hostname(mocker):
    '''Without an explicit id, the key names the pod by hostname.'''
    mocker.patch.object(egress_stats.socket, 'gethostname', return_value='discord-downloader-0')
    tracker = EgressStatsTracker('b', clock=lambda: T1)
    assert tracker._key(T1) == 'egress-stats/2026-12-05/discord-downloader-0-080500.jsonl'  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_run_flushes_each_interval_and_once_on_shutdown(mocker):
    '''run() flushes on every tick; the flush that follows the stop signal is the last.'''
    tracker, _, _ = _tracker(mocker)
    flush = mocker.patch.object(tracker, 'flush', new=mocker.AsyncMock())
    stop = asyncio.Event()

    async def stop_after_two_ticks(*_args):
        if flush.await_count == 2:
            stop.set()
    flush.side_effect = stop_after_two_ticks

    await tracker.run(stop, interval=0.001)

    assert flush.await_count == 2


@pytest.mark.asyncio
async def test_run_flushes_immediately_when_stopped_during_the_wait(mocker):
    '''A stop signal that arrives during the wait still produces the final flush.'''
    tracker, _, _ = _tracker(mocker)
    flush = mocker.patch.object(tracker, 'flush', new=mocker.AsyncMock())
    stop = asyncio.Event()
    stop.set()

    await tracker.run(stop, interval=60)
    assert flush.await_count == 1


def test_counted_outcomes_are_also_handed_to_the_recent_outcomes(mocker):
    '''What the tracker counts, RecentOutcomes buffers: same exit, same outcome, nothing extra.'''
    recent = mocker.Mock()
    tracker = EgressStatsTracker('stats-bucket', instance_id='pod-a', recent=recent)
    tracker.record('a', 'success')
    tracker.record(None, 'success')
    tracker.record('a', None)
    tracker.record_probe_failure('b')
    assert recent.record.call_args_list == [mocker.call('a', 'success'), mocker.call('b', 'probe_failed')]
    assert tracker.recent is recent
