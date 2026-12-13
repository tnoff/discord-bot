'''Tests for DispatchClientBase — the shared base class for dispatch clients.'''
import asyncio

import pytest

from discord_core.clients.dispatch_client_base import DispatchClientBase, DispatchRemoteError, RESULT_QUEUE_MAX_SIZE
from discord_core.types.dispatch_request import (
    DeleteRequest,
    FetchChannelHistoryRequest,
    FetchGuildEmojisRequest,
    SendRequest,
)


class _ConcreteClient(DispatchClientBase):
    '''Minimal concrete subclass for testing the base class.'''

    def __init__(self):
        self._cog_queues = {}
        self.sent = []
        self.deleted = []

    def _handle_send(self, request):
        self.sent.append(request)

    def _handle_delete(self, request):
        self.deleted.append(request)

    async def _do_fetch_history(self, params: dict) -> dict:
        return {'guild_id': params['guild_id'], 'channel_id': params['channel_id'], 'messages': []}

    async def _do_fetch_emojis(self, params: dict) -> dict:
        return {'guild_id': params['guild_id'], 'emojis': []}


# ---------------------------------------------------------------------------
# Abstract transport stubs
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_do_fetch_history_raises_not_implemented():
    '''_do_fetch_history raises NotImplementedError when not overridden by a subclass.'''
    base = DispatchClientBase.__new__(DispatchClientBase)
    with pytest.raises(NotImplementedError):
        await base._do_fetch_history({})  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_do_fetch_emojis_raises_not_implemented():
    '''_do_fetch_emojis raises NotImplementedError when not overridden by a subclass.'''
    base = DispatchClientBase.__new__(DispatchClientBase)
    with pytest.raises(NotImplementedError):
        await base._do_fetch_emojis({})  # pylint: disable=protected-access


def test_handle_send_raises_not_implemented():
    '''_handle_send raises NotImplementedError when not overridden by a subclass.'''
    base = DispatchClientBase.__new__(DispatchClientBase)
    with pytest.raises(NotImplementedError):
        base._handle_send(SendRequest(guild_id=1, channel_id=2, content='x'))  # pylint: disable=protected-access


def test_handle_delete_raises_not_implemented():
    '''_handle_delete raises NotImplementedError when not overridden by a subclass.'''
    base = DispatchClientBase.__new__(DispatchClientBase)
    with pytest.raises(NotImplementedError):
        base._handle_delete(DeleteRequest(guild_id=1, channel_id=2, message_id=3))  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# Unregistered cog queue early-return guards (lines 58, 82)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_submit_history_request_drops_when_cog_not_registered():
    '''_submit_history_request returns immediately when the cog queue is not registered.'''
    client = _ConcreteClient()
    request = FetchChannelHistoryRequest(cog_name='unregistered', guild_id=1, channel_id=2, limit=10)
    # Should return without error and without putting anything in any queue
    await client._submit_history_request(request)  # pylint: disable=protected-access
    assert len(client._cog_queues) == 0  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_submit_emojis_request_drops_when_cog_not_registered():
    '''_submit_emojis_request returns immediately when the cog queue is not registered.'''
    client = _ConcreteClient()
    request = FetchGuildEmojisRequest(cog_name='unregistered', guild_id=1)
    await client._submit_emojis_request(request)  # pylint: disable=protected-access
    assert len(client._cog_queues) == 0  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_register_cog_queue_returns_asyncio_queue():
    '''register_cog_queue stores and returns an asyncio.Queue for the named cog.'''
    client = _ConcreteClient()
    q = client.register_cog_queue('my_cog')
    assert isinstance(q, asyncio.Queue)
    assert client._cog_queues['my_cog'] is q  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# Bounded queue + non-blocking delivery (drop-on-full instead of leaking)
# ---------------------------------------------------------------------------

def test_register_cog_queue_is_bounded():
    '''register_cog_queue caps the queue so a dead consumer can't leak unboundedly.'''
    client = _ConcreteClient()
    q = client.register_cog_queue('c')
    assert q.maxsize == RESULT_QUEUE_MAX_SIZE


def test_deliver_enqueues_when_room():
    '''_deliver enqueues the result when the queue has room.'''
    client = _ConcreteClient()
    q = asyncio.Queue(maxsize=2)
    client._deliver(q, 'r', 'markov')  # pylint: disable=protected-access
    assert q.get_nowait() == 'r'


def test_deliver_drops_and_logs_when_full(mocker):
    '''_deliver drops (and warns) instead of blocking/leaking when the queue is full.'''
    mock_logger = mocker.patch('discord_core.clients.dispatch_client_base.logger')
    client = _ConcreteClient()
    q = asyncio.Queue(maxsize=1)
    q.put_nowait('first')
    client._deliver(q, 'second', 'markov')  # pylint: disable=protected-access
    assert q.qsize() == 1  # 'second' dropped, not enqueued
    assert q.get_nowait() == 'first'
    mock_logger.warning.assert_called_once()


# ---------------------------------------------------------------------------
# Awaitable fetches: the answer in the same step, no cog queue
# ---------------------------------------------------------------------------

class _FailingClient(_ConcreteClient):
    '''Fails the way the dispatcher reports a failure, or the way a dead transport does.'''

    def __init__(self, error):
        super().__init__()
        self.error = error

    async def _do_fetch_history(self, params: dict) -> dict:
        raise self.error

    async def _do_fetch_emojis(self, params: dict) -> dict:
        raise self.error


@pytest.mark.asyncio
async def test_fetch_history_returns_the_result_without_a_queue():
    '''No cog is registered and nothing is delivered: the caller gets the result back.'''
    client = _ConcreteClient()
    request = FetchChannelHistoryRequest(cog_name='unregistered', guild_id=1, channel_id=2, limit=10,
                                         span_context={'traceparent': 'x'})
    result = await client.fetch_history(request)
    assert (result.guild_id, result.channel_id, result.messages, result.error) == (1, 2, [], None)
    assert result.span_context == {'traceparent': 'x'}


@pytest.mark.asyncio
async def test_fetch_emojis_returns_the_result_without_a_queue():
    client = _ConcreteClient()
    result = await client.fetch_emojis(FetchGuildEmojisRequest(cog_name='unregistered', guild_id=4,
                                                               span_context={'traceparent': 'y'}))
    assert (result.guild_id, result.emojis, result.error) == (4, [], None)
    assert result.span_context == {'traceparent': 'y'}


@pytest.mark.asyncio
async def test_a_dispatcher_error_comes_back_on_the_result():
    '''One shape for the caller to handle, as on a queue: the error is on the result, not raised.'''
    error = DispatchRemoteError('gone', status=404)
    client = _FailingClient(error)
    history = await client.fetch_history(FetchChannelHistoryRequest(
        cog_name='c', guild_id=1, channel_id=2, limit=10, after_message_id=77))
    assert history.error is error
    assert (history.messages, history.after_message_id) == ([], 77)
    emojis = await client.fetch_emojis(FetchGuildEmojisRequest(cog_name='c', guild_id=1))
    assert emojis.error is error
    assert emojis.emojis == []


@pytest.mark.asyncio
async def test_a_dead_transport_is_raised_not_swallowed():
    '''Only a failure the dispatcher reported becomes a result; an unreachable one is the caller's to see.'''
    client = _FailingClient(ConnectionError('no route'))
    with pytest.raises(ConnectionError):
        await client.fetch_history(FetchChannelHistoryRequest(cog_name='c', guild_id=1, channel_id=2, limit=10))
    with pytest.raises(ConnectionError):
        await client.fetch_emojis(FetchGuildEmojisRequest(cog_name='c', guild_id=1))
