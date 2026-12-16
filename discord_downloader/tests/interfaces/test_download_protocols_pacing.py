"""Per-driver pause after a download, and the log line that tells paused and unpaused drivers apart."""
import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from discord_core.types.download import DownloadErrorType
from discord_downloader.interfaces import download_protocols
from discord_downloader.interfaces.download_protocols import DRIVER_PACING

from testing.fakes.asyncio_download_worker import AsyncioDownloadWorker


def _result(success, error_type=None):
    return SimpleNamespace(status=SimpleNamespace(success=success, error_type=error_type))


@pytest.fixture(name='worker')
def fixture_worker(mocker):
    """A fake worker whose logger records info calls."""
    worker = AsyncioDownloadWorker(None, Path('/tmp'))
    worker.logger = mocker.Mock()
    return worker


@pytest.mark.asyncio()
async def test_finish_attempt_without_pause_only_logs(worker, mocker):
    """No pause configured: one log line with pause=0.0s and no waiting."""
    wait_for = mocker.patch.object(download_protocols.asyncio, 'wait_for')
    await worker._finish_attempt(_result(True), asyncio.Event())  # pylint: disable=protected-access
    wait_for.assert_not_called()
    assert worker.logger.info.call_args.args[1:] == (0, 'success', 0.0)


@pytest.mark.asyncio()
async def test_finish_attempt_names_the_failure(worker):
    """A failed attempt logs the error type; one with no error type logs 'failed'."""
    await worker._finish_attempt(_result(False, DownloadErrorType.BOT_FLAGGED), asyncio.Event())  # pylint: disable=protected-access
    assert worker.logger.info.call_args.args[2] == 'bot_flagged'
    await worker._finish_attempt(_result(False), asyncio.Event())  # pylint: disable=protected-access
    assert worker.logger.info.call_args.args[2] == 'failed'


@pytest.mark.asyncio()
async def test_finish_attempt_pauses_within_the_range(worker, mocker):
    """A paused driver waits a random time in [min, max] and logs it with its driver number."""
    DRIVER_PACING.set((2, (3.0, 4.0)))
    wait_for = mocker.patch.object(download_protocols.asyncio, 'wait_for', side_effect=asyncio.TimeoutError)
    await worker._finish_attempt(_result(True), asyncio.Event())  # pylint: disable=protected-access
    timeout = wait_for.call_args.kwargs['timeout']
    assert 3.0 <= timeout <= 4.0
    args = worker.logger.info.call_args.args
    assert args[1] == 2 and args[3] == pytest.approx(timeout)
    wait_for.call_args.args[0].close()


@pytest.mark.asyncio()
async def test_finish_attempt_pause_ends_at_shutdown(worker):
    """The pause is the shutdown event's wait with a timeout, so it returns at once when it is set."""
    DRIVER_PACING.set((0, (30.0, 30.0)))
    event = asyncio.Event()
    event.set()
    await asyncio.wait_for(worker._finish_attempt(_result(True), event), timeout=1)  # pylint: disable=protected-access
