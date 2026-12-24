'''Tests for DispatchClientBase — the shared base class for dispatch clients.'''
import asyncio

import pytest

from discord_core.clients.dispatch_client_base import DispatchClientBase, RESULT_QUEUE_MAX_SIZE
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
        self._background = set()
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


@pytest.mark.asyncio
async def test_a_cog_queue_can_be_peeked_for_its_oldest_result():
    '''The head is the next result a consumer takes, without taking it; an empty queue has none.'''
    q = _ConcreteClient().register_cog_queue('my_cog')
    assert q.head() is None
    q.put_nowait('first')
    q.put_nowait('second')
    assert q.head() == 'first'
    assert q.qsize() == 2
    assert await q.get() == 'first'
    assert q.head() == 'second'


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


@pytest.mark.asyncio
async def test_draining_with_nothing_in_flight_returns_at_once():
    '''Closing a client that has no fetch running does not wait.'''
    client = _ConcreteClient()
    await asyncio.wait_for(client._drain_background(30), timeout=1)  # pylint: disable=protected-access
