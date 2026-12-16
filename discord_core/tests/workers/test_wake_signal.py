'''Tests for the wake hint beside a Redis work queue.'''
import asyncio
import logging

import pytest
from redis.exceptions import RedisError

from discord_core.clients.redis_client import RedisManager
from discord_core.workers.wake_signal import ERROR_PAUSE_SECONDS, WAKE_LIST_CAP, WakeSignal

KEY = 'wtest:wake'


@pytest.fixture(name='signal')
def _signal(redis_client):
    '''A signal over the shared fake Redis.'''
    return WakeSignal(RedisManager.from_client(redis_client), KEY)


def test_key_is_exposed(signal):
    '''The token list's key is readable, so a consumer can be pointed at it.'''
    assert signal.key == KEY


@pytest.mark.asyncio
async def test_notify_then_wait_takes_the_token(signal, redis_client):
    '''A token left before the wait is taken at once, and used up.'''
    await signal.notify()
    assert await signal.wait(1.0) is True
    assert await redis_client.llen(KEY) == 0


@pytest.mark.asyncio
async def test_wait_wakes_on_a_later_notify(signal):
    '''A worker already blocked is woken by a submit that comes after.'''
    waiter = asyncio.create_task(signal.wait(5.0))
    await asyncio.sleep(0.05)
    assert not waiter.done()
    await signal.notify()
    assert await asyncio.wait_for(waiter, 2.0) is True


@pytest.mark.asyncio
async def test_wait_times_out_without_a_token(signal):
    '''No token in the window: the wait returns False and the caller pops anyway.'''
    assert await signal.wait(0.05) is False


@pytest.mark.asyncio
@pytest.mark.parametrize('timeout', [0, -1])
async def test_non_positive_timeout_does_not_block(signal, timeout):
    '''BLPOP's 0 means forever, so a zero or negative wait returns False without asking Redis.'''
    await signal.notify()
    assert await asyncio.wait_for(signal.wait(timeout), 1.0) is False


@pytest.mark.asyncio
async def test_notify_caps_the_list(signal, redis_client):
    '''Tokens pushed while nobody listens stop at the cap.'''
    for _ in range(WAKE_LIST_CAP + 10):
        await signal.notify()
    assert await redis_client.llen(KEY) == WAKE_LIST_CAP


@pytest.mark.asyncio
async def test_notify_count_leaves_that_many_tokens(signal, redis_client):
    '''One notify can wake several drivers sharing the key.'''
    await signal.notify(3)
    assert await redis_client.llen(KEY) == 3


@pytest.mark.asyncio
async def test_custom_cap(redis_client):
    '''The cap is per signal.'''
    small = WakeSignal(RedisManager.from_client(redis_client), KEY, cap=2)
    await small.notify(5)
    assert await redis_client.llen(KEY) == 2


@pytest.mark.asyncio
async def test_wait_with_stop_event_takes_a_token(signal):
    '''A token still wakes the wait when a stop event is given and unset.'''
    await signal.notify()
    assert await signal.wait(1.0, asyncio.Event()) is True


@pytest.mark.asyncio
async def test_wait_with_stop_event_times_out(signal):
    '''No token and no stop: False after the timeout.'''
    assert await signal.wait(0.05, asyncio.Event()) is False


@pytest.mark.asyncio
async def test_stop_event_ends_the_wait_early(signal):
    '''Shutdown does not have to wait out the timeout.'''
    stop = asyncio.Event()
    waiter = asyncio.create_task(signal.wait(30.0, stop))
    await asyncio.sleep(0.05)
    stop.set()
    assert await asyncio.wait_for(waiter, 2.0) is False


@pytest.mark.asyncio
async def test_stop_already_set_returns_without_waiting(signal, redis_client):
    '''A stop that is already set leaves the tokens alone.'''
    await signal.notify()
    stop = asyncio.Event()
    stop.set()
    assert await signal.wait(30.0, stop) is False
    assert await redis_client.llen(KEY) == 1


@pytest.mark.asyncio
async def test_cancelled_wait_leaves_no_task_behind(signal):
    '''Cancelling the wait cancels the blocked pop under it.'''
    waiter = asyncio.create_task(signal.wait(30.0, asyncio.Event()))
    await asyncio.sleep(0.05)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter


@pytest.mark.asyncio
async def test_notify_quietly_leaves_the_tokens_and_says_so(signal, redis_client):
    '''The quiet write is the ordinary write when Redis answers.'''
    assert await signal.notify_quietly(2) is True
    assert await redis_client.llen(KEY) == 2


@pytest.mark.asyncio
async def test_notify_quietly_logs_a_redis_error_and_does_not_raise(signal, mocker, caplog):
    '''A token that cannot be left must not fail the submit that stored the work.'''
    mocker.patch.object(signal, 'notify', side_effect=RedisError('connection lost'))
    with caplog.at_level(logging.WARNING):
        assert await signal.notify_quietly() is False
    assert KEY in caplog.text and 'connection lost' in caplog.text


@pytest.mark.asyncio
async def test_notify_quietly_still_raises_what_is_not_a_redis_error(signal, mocker):
    '''Only the transport failing is forgiven; a bug is not hidden.'''
    mocker.patch.object(signal, 'notify', side_effect=ValueError('bug'))
    with pytest.raises(ValueError):
        await signal.notify_quietly()


@pytest.mark.asyncio
async def test_a_wait_is_held_under_the_clients_socket_timeout(signal, redis_client, mocker):
    '''
    A BLPOP allowed to run as long as the socket read timeout is failed by the client as a TimeoutError
    before the server answers, so the wait is cut a margin short of it.
    '''
    redis_client.connection_pool.connection_kwargs['socket_timeout'] = 5
    blpop = mocker.spy(redis_client, 'blpop')
    assert await signal.wait(5.0) is False
    assert blpop.call_args.kwargs['timeout'] == 4.0
    await signal.wait(0.1)
    assert blpop.call_args.kwargs['timeout'] == 0.1


@pytest.mark.asyncio
async def test_a_wait_without_a_socket_timeout_is_left_as_asked(signal, redis_client, mocker):
    '''A client with no socket timeout (None) has nothing to stay under.'''
    redis_client.connection_pool.connection_kwargs['socket_timeout'] = None
    blpop = mocker.spy(redis_client, 'blpop')
    await signal.wait(0.2)
    assert blpop.call_args.kwargs['timeout'] == 0.2


@pytest.mark.asyncio
async def test_a_redis_error_during_the_wait_ends_it_quietly_after_a_pause(signal, redis_client, mocker, caplog):
    '''A timeout or dropped connection mid-wait must not error the worker loop: it logs and returns.'''
    mocker.patch.object(redis_client, 'blpop', side_effect=RedisError('Timeout reading'))
    slept = mocker.patch('discord_core.workers.wake_signal.asyncio.sleep')
    with caplog.at_level(logging.WARNING):
        assert await signal.wait(5.0) is False
    assert 'carrying on to the queue' in caplog.text
    slept.assert_awaited_once_with(ERROR_PAUSE_SECONDS)
