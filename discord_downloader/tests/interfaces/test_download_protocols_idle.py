import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from discord_downloader.interfaces import download_protocols

from testing.fakes.asyncio_download_worker import AsyncioDownloadWorker
from testing.fakes.worker_requests import queue_request


@pytest.mark.asyncio()
async def test_run_idle_empty_queue_backs_off(mocker):
    """run() sleeps the idle backoff (not every iteration) when both input queues
    are empty and no backoff is active — cutting idle busy-loop churn."""
    sleep_mock = mocker.patch('discord_downloader.interfaces.download_protocols.sleep')
    worker = AsyncioDownloadWorker(None, Path('/tmp'))
    assert worker.backoff_seconds_remaining is None  # else-branch (no backoff)
    await worker.run(asyncio.Event())
    sleep_mock.assert_awaited_once_with(download_protocols._IDLE_POLL_BACKOFF_SECONDS)  # pylint: disable=protected-access


@pytest.mark.asyncio()
async def test_run_idle_backoff_active_empty_queue_backs_off(mocker):
    """With backoff active but nothing queued, run() reaches the merged-empty path
    after the backoff wait and applies the idle backoff sleep before returning."""
    sleep_mock = mocker.patch('discord_downloader.interfaces.download_protocols.sleep')
    worker = AsyncioDownloadWorker(None, Path('/tmp'))
    # Future timestamp → backoff_seconds_remaining truthy → backoff branch taken.
    worker.wait_timestamp = datetime.now(timezone.utc).timestamp() + 3600
    assert worker.backoff_seconds_remaining
    # backoff_wait has its own dedicated tests; stub it to "elapsed, no DIRECT item"
    # so control falls through to the real (empty) merged_get_nowait idle path.
    mocker.patch.object(worker, 'backoff_wait', new=AsyncMock(return_value=None))
    await worker.run(asyncio.Event())
    sleep_mock.assert_awaited_once_with(download_protocols._IDLE_POLL_BACKOFF_SECONDS)  # pylint: disable=protected-access


@pytest.mark.asyncio()
async def test_run_idle_during_shutdown_does_not_sleep(mocker):
    """With shutdown already under way the default idle wait returns without sleeping."""
    sleep_mock = mocker.patch('discord_downloader.interfaces.download_protocols.sleep')
    worker = AsyncioDownloadWorker(None, Path('/tmp'))
    stop = asyncio.Event()
    stop.set()
    await worker.run(stop)
    sleep_mock.assert_not_awaited()


@pytest.mark.asyncio()
async def test_run_reaps_claims_before_it_pops_and_holds_a_popped_request_while_it_is_processed(mocker):
    """The loop looks for requests whose pod is gone before taking new work, and the request it takes is held
    for as long as _process runs (a queue in memory has nothing to hold, so the defaults are no-ops)."""
    worker = AsyncioDownloadWorker(None, Path('/tmp'))
    request = queue_request(guild_id=7)
    await worker.submit(7, request)
    events = []

    async def reap(on_drop):
        assert on_drop.__name__ == '_report_dropped'  # what a request given up on is reported through
        events.append('reap')
        return 0

    @asynccontextmanager
    async def holding(media_request):
        events.append(('hold', media_request))
        try:
            yield
        finally:
            events.append('release')

    async def process(media_request, span):  # pylint: disable=unused-argument
        events.append('process')

    mocker.patch.object(worker, 'reap_claims', reap)
    mocker.patch.object(worker, 'holding', holding)
    mocker.patch.object(worker, '_process', process)
    await worker.run(asyncio.Event())
    assert events == ['reap', ('hold', request), 'process', 'release']


@pytest.mark.asyncio()
async def test_a_queue_in_memory_has_nothing_to_hold_or_reap():
    """The defaults: holding is transparent and no claims are ever left to reap."""
    worker = AsyncioDownloadWorker(None, Path('/tmp'))
    ran = []
    async with worker.holding(queue_request(guild_id=7)):
        ran.append(True)
    assert ran == [True]
    assert await worker.reap_claims() == 0
