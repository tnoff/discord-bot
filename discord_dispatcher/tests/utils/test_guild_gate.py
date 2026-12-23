import asyncio

import pytest

from discord_dispatcher.utils.guild_gate import GuildGate


async def worker(gate, guild_id, name, log, hold=0.01):
    async with gate.hold(guild_id):
        log.append(f'{name}:start')
        await asyncio.sleep(hold)
        log.append(f'{name}:end')


@pytest.mark.asyncio
async def test_a_guild_runs_one_at_a_time_in_the_order_they_asked():
    gate = GuildGate()
    log = []
    tasks = [asyncio.create_task(worker(gate, 1, name, log)) for name in 'abc']
    await asyncio.gather(*tasks)
    assert log == ['a:start', 'a:end', 'b:start', 'b:end', 'c:start', 'c:end']


@pytest.mark.asyncio
async def test_different_guilds_do_not_wait_for_each_other():
    gate = GuildGate()
    log = []
    await asyncio.gather(worker(gate, 1, 'a', log), worker(gate, 2, 'b', log))
    assert log[:2] == ['a:start', 'b:start']


@pytest.mark.asyncio
async def test_a_failure_hands_the_lane_on_and_a_cancelled_waiter_does_not_hold_it():
    gate = GuildGate()
    log = []

    async def fails():
        async with gate.hold(1):
            raise RuntimeError('boom')

    with pytest.raises(RuntimeError):
        await fails()
    await worker(gate, 1, 'after-failure', log)

    async with gate.hold(1):
        waiter = asyncio.create_task(worker(gate, 1, 'cancelled', log))
        await asyncio.sleep(0)
        assert gate.waiting(1) == 2
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
    await worker(gate, 1, 'last', log)
    assert log == ['after-failure:start', 'after-failure:end', 'last:start', 'last:end']


@pytest.mark.asyncio
async def test_a_guild_with_nothing_using_it_leaves_nothing_behind():
    gate = GuildGate()
    await worker(gate, 7, 'a', [])
    assert gate.waiting(7) == 0
    assert not gate._locks and not gate._users  # pylint: disable=protected-access
