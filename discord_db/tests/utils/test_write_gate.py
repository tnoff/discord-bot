import asyncio

import pytest

from discord_db.utils.write_gate import WriteGate, serialized


class Store:
    '''A store with one write method that records when it runs; stores can share the counters.'''

    def __init__(self, write_gate=None, counters=None):
        self.write_gate = write_gate or WriteGate()
        self.counters = counters if counters is not None else {'running': 0, 'most': 0, 'order': []}

    @serialized
    async def write(self, name, fail=False):
        '''A write that yields the loop in the middle, as a read-then-write does.'''
        counters = self.counters
        counters['running'] += 1
        counters['most'] = max(counters['most'], counters['running'])
        await asyncio.sleep(0.005)
        counters['order'].append(name)
        counters['running'] -= 1
        if fail:
            raise RuntimeError(name)
        return name


@pytest.mark.asyncio
async def test_writes_take_turns_in_the_order_they_asked():
    '''However many ask at once, one runs at a time, and they run first come, first served.'''
    store = Store()
    await asyncio.gather(*(store.write(number) for number in range(10)))
    assert store.counters['most'] == 1
    assert store.counters['order'] == list(range(10))


@pytest.mark.asyncio
async def test_a_write_returns_what_its_method_returns():
    '''The gate is invisible to the caller.'''
    assert await Store().write('a') == 'a'


@pytest.mark.asyncio
async def test_a_failing_write_gives_up_its_turn():
    '''The next write is not left waiting on one that raised.'''
    store = Store()
    results = await asyncio.gather(store.write('bad', fail=True), store.write('good'), return_exceptions=True)
    assert isinstance(results[0], RuntimeError)
    assert results[1] == 'good'


@pytest.mark.asyncio
async def test_a_cancelled_write_gives_up_its_turn():
    '''A request that is cancelled while it holds the gate does not hold it for ever.'''
    store = Store()
    first = asyncio.create_task(store.write('first'))
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert await asyncio.wait_for(store.write('second'), timeout=1) == 'second'


@pytest.mark.asyncio
async def test_stores_sharing_a_gate_take_turns_with_each_other():
    '''The gate is the pod's, not one store's: writes through different stores do not overlap either.'''
    gate, counters = WriteGate(), {'running': 0, 'most': 0, 'order': []}
    first, second = Store(gate, counters), Store(gate, counters)
    await asyncio.gather(first.write('a'), second.write('b'))
    assert counters['most'] == 1


@pytest.mark.asyncio
async def test_stores_with_their_own_gates_do_not_wait_for_each_other():
    '''A store left on its default gate (a test's) is independent of another's.'''
    counters = {'running': 0, 'most': 0, 'order': []}
    first, second = Store(counters=counters), Store(counters=counters)
    await asyncio.gather(first.write('a'), second.write('b'))
    assert counters['most'] == 2
