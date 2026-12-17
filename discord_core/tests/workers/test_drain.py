import asyncio
import logging

import pytest

from discord_core.workers.drain import drain_tasks

POD_LOGGER = logging.getLogger('discord_core.tests.drain')


@pytest.mark.asyncio
async def test_no_tasks_or_only_finished_tasks_cancel_nothing(caplog):
    finished = asyncio.create_task(asyncio.sleep(0))
    await finished
    with caplog.at_level(logging.INFO, logger=POD_LOGGER.name):
        cancelled = [await drain_tasks([], 1, POD_LOGGER, 'Pod'),
                     await drain_tasks([finished], 1, POD_LOGGER, 'Pod')]
    assert cancelled == [0, 0]
    # Nothing was waited on, so nothing is announced
    assert not caplog.records


@pytest.mark.asyncio
async def test_tasks_that_finish_in_time_run_to_completion_and_are_announced(caplog):
    release = asyncio.Event()
    results = []

    async def job(name):
        await release.wait()
        results.append(name)

    tasks = [asyncio.create_task(job(name)) for name in ('first', 'second')]
    asyncio.get_running_loop().call_soon(release.set)
    with caplog.at_level(logging.INFO, logger=POD_LOGGER.name):
        assert await drain_tasks(tasks, 5, POD_LOGGER, 'Main :: Downloader') == 0
    assert sorted(results) == ['first', 'second']
    assert [(record.levelname, record.getMessage()) for record in caplog.records] == [
        ('INFO', 'Main :: Downloader :: waiting up to 5s for 2 task(s) to finish')]


@pytest.mark.asyncio
async def test_only_the_tasks_past_the_budget_are_cancelled(caplog):
    quick_done = asyncio.Event()
    never = asyncio.Event()

    async def quick():
        quick_done.set()

    tasks = [asyncio.create_task(quick()), asyncio.create_task(never.wait()), asyncio.create_task(never.wait())]
    with caplog.at_level(logging.INFO, logger=POD_LOGGER.name):
        assert await drain_tasks(tasks, 0.01, POD_LOGGER, 'Search') == 2
    assert quick_done.is_set()
    assert [task.cancelled() for task in tasks] == [False, True, True]
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert warnings == ['Search :: drain budget of 0s spent, cancelling 2 task(s) mid-work']


@pytest.mark.asyncio
async def test_a_cancelled_task_finishes_its_cleanup_before_drain_returns():
    # What the put-back on CancelledError relies on: the caller closes Redis only after this returns
    cleaned_up = []

    async def holds_an_item():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await asyncio.sleep(0.01)
            cleaned_up.append('put back')
            raise

    task = asyncio.create_task(holds_an_item())
    assert await drain_tasks([task], 0.01, POD_LOGGER, 'Pod') == 1
    assert cleaned_up == ['put back']
    assert task.cancelled()
