import asyncio
from logging import getLogger

import pytest

from discord_commands.workers.drain import drain_tasks

LOGGER = getLogger('test')


@pytest.mark.asyncio
async def test_nothing_to_wait_for_returns_at_once():
    done = asyncio.create_task(asyncio.sleep(0))
    await done
    assert await drain_tasks([done], 5, LOGGER, 'Job') == 0
    assert await drain_tasks([], 5, LOGGER, 'Job') == 0


@pytest.mark.asyncio
async def test_a_task_that_finishes_inside_the_budget_is_not_cancelled(caplog):
    gate = asyncio.Event()

    async def work():
        await gate.wait()
        return 'finished'
    task = asyncio.create_task(work())
    asyncio.get_running_loop().call_later(0.01, gate.set)
    with caplog.at_level('WARNING'):
        assert await drain_tasks([task], 5, LOGGER, 'Job') == 0
    assert task.result() == 'finished'
    assert 'mid-work' not in caplog.text


@pytest.mark.asyncio
async def test_a_task_past_the_budget_is_cancelled_with_a_warning(caplog):
    task = asyncio.create_task(asyncio.Event().wait())
    with caplog.at_level('WARNING'):
        assert await drain_tasks([task], 0.01, LOGGER, 'Job') == 1
    assert task.cancelled()
    assert 'Job :: drain budget of 0s spent, cancelling 1 task(s) mid-work' in caplog.text
