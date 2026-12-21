'''
Tests for HttpDispatchClient — tested against a real DispatchHttpServer.
'''
import asyncio

import aiohttp
import pytest
from aiohttp.test_utils import TestClient, TestServer

from discord_core.utils.otel import AttributeNaming
from discord_core.utils.circuit_breaker import CircuitBreakerOpenError

from discord_core.clients import http_client_base, http_dispatch_client
from discord_core.clients.dispatch_client_base import DispatchRemoteError
from discord_core.clients.http_dispatch_client import HttpDispatchClient
from discord_core.routes import dispatch as dispatch_routes
from discord_core.types.dispatch_request import (
    DeleteRequest,
    FetchChannelHistoryRequest,
    FetchGuildEmojisRequest,
    SendRequest,
)
from discord_core.types.dispatch_result import ChannelHistoryResult, GuildEmojisResult
from discord_core.types.dispatch_responses import FetchHistoryResponse

from discord_dispatcher.servers.dispatch_server import DispatchHttpServer
from testing.helpers import FakeDispatchServer, FakeRedisDispatchQueue
from testing.api_paths import under

# The two label keys the request counter sets. Spelled through the enum rather
# than as literals so that renaming either fails here, where the assertion is,
# instead of quietly moving the series out from under the dashboards.
OUTCOME = AttributeNaming.OUTCOME.value
PATH = AttributeNaming.PATH.value


def _make_setup():
    result_store: dict = {}
    dispatcher = FakeDispatchServer(result_store)
    redis_queue = FakeRedisDispatchQueue(result_store)
    server = DispatchHttpServer(dispatcher, redis_queue)
    return dispatcher, server


async def _wait_for_call(dispatcher, name, timeout=5.0):
    '''
    Poll until the dispatcher records a `name` call, or fail after `timeout`.

    Fire-and-forget client methods schedule the POST via asyncio.create_task and
    return immediately, so there is no handle to await. A fixed sleep races the
    background task against a slow/contended CI runner (and against session
    teardown); polling fails fast on a real regression but tolerates a slow box.
    '''
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if any(c[0] == name for c in dispatcher.calls):
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f'no {name} call within {timeout}s; calls={dispatcher.calls}')


# ---------------------------------------------------------------------------
# Lifecycle
# ---------------------------------------------------------------------------

def _fail_the_call(mocker, error):
    '''Make the retry wrapper raise `error`, wherever the client under test looks it up.

    Core 3.71 makes the dispatch client's calls in HttpClientMixin; before that the client imported the
    wrapper itself. These tests run against both (the pinned core, and the branch's own), so patch the
    module that has it. One target once the pin has moved past 3.70.
    '''
    for module in (http_dispatch_client, http_client_base):
        if hasattr(module, 'async_retry_broker_command'):
            mocker.patch.object(module, 'async_retry_broker_command', side_effect=error)
            return
    raise AssertionError('no module imports async_retry_broker_command')


@pytest.mark.asyncio
async def test_start_is_a_noop():
    '''start() is a no-op — there is no background poller to run.'''
    client = HttpDispatchClient('http://localhost:9999')
    await client.start()
    await client.close()


@pytest.mark.asyncio
async def test_close_session():
    '''close() closes an externally-supplied session.'''
    session = aiohttp.ClientSession()
    client = HttpDispatchClient('http://localhost:9999', session=session)
    await client.close()
    assert session.closed


@pytest.mark.asyncio
async def test_lazy_session_creation():
    '''_get_session() creates a session on first call when none was supplied.'''
    client = HttpDispatchClient('http://localhost:9999')
    session = client._get_session()  # pylint:disable=protected-access
    assert session is not None
    await client.close()


# ---------------------------------------------------------------------------
# register_cog_queue
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_register_cog_queue_returns_queue():
    '''register_cog_queue returns an asyncio.Queue for the named cog.'''
    client = HttpDispatchClient('http://localhost:9999')
    q = client.register_cog_queue('my_cog')
    assert isinstance(q, asyncio.Queue)


# ---------------------------------------------------------------------------
# Fire-and-forget methods
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_send_message_posts_to_server():
    '''send_message fire-and-forget POSTs to /dispatch/send on the server.'''
    dispatcher, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        client.send_message(1, 2, 'hello')
        await _wait_for_call(dispatcher, 'send_message')


@pytest.mark.asyncio
async def test_delete_message_posts_to_server():
    '''delete_message fire-and-forget POSTs to /dispatch/delete on the server.'''
    dispatcher, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        client.delete_message(1, 2, 999)
        await _wait_for_call(dispatcher, 'delete_message')


@pytest.mark.asyncio
async def test_update_mutable_posts_to_server():
    '''update_mutable fire-and-forget POSTs to /dispatch/update_mutable on the server.'''
    dispatcher, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        client.update_mutable('k', 1, ['msg'], 2)
        await _wait_for_call(dispatcher, 'update_mutable')


@pytest.mark.asyncio
async def test_update_mutable_empty_content_routes_to_remove():
    '''update_mutable with empty content routes to remove_mutable instead.'''
    dispatcher, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        client.update_mutable('k', 1, [], 2)
        await _wait_for_call(dispatcher, 'remove_mutable')


@pytest.mark.asyncio
async def test_remove_mutable_posts_to_server():
    '''remove_mutable fire-and-forget POSTs to /dispatch/remove_mutable on the server.'''
    dispatcher, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        client.remove_mutable('k')
        await _wait_for_call(dispatcher, 'remove_mutable')


@pytest.mark.asyncio
async def test_update_mutable_channel_posts_to_server():
    '''update_mutable_channel fire-and-forget POSTs to /dispatch/update_mutable_channel.'''
    dispatcher, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        client.update_mutable_channel('k', 1, 99)
        await _wait_for_call(dispatcher, 'update_mutable_channel')


# ---------------------------------------------------------------------------
# submit_request routing
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_submit_request_send():
    '''submit_request routes a SendRequest to send_message on the server.'''
    dispatcher, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        await client.submit_request(SendRequest(
            guild_id=1, channel_id=2, content='hi',
        ))
        await _wait_for_call(dispatcher, 'send_message')


@pytest.mark.asyncio
async def test_submit_request_delete():
    '''submit_request routes a DeleteRequest to delete_message on the server.'''
    dispatcher, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        await client.submit_request(DeleteRequest(
            guild_id=1, channel_id=2, message_id=3,
        ))
        await _wait_for_call(dispatcher, 'delete_message')


# ---------------------------------------------------------------------------
# Awaitable fetch via submit_request
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_submit_request_fetch_history_delivers_to_cog_queue():
    '''FetchChannelHistoryRequest submission delivers a ChannelHistoryResult to the cog queue.'''
    _, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        q = client.register_cog_queue('my_cog')
        await client.submit_request(FetchChannelHistoryRequest(
            cog_name='my_cog', guild_id=1, channel_id=2, limit=50,
        ))
        result = await asyncio.wait_for(q.get(), timeout=5.0)
    assert isinstance(result, ChannelHistoryResult)
    assert result.guild_id == 1
    assert result.channel_id == 2


@pytest.mark.asyncio
async def test_submit_request_fetch_emojis_delivers_to_cog_queue():
    '''FetchGuildEmojisRequest submission delivers a GuildEmojisResult to the cog queue.'''
    _, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        q = client.register_cog_queue('my_cog')
        await client.submit_request(FetchGuildEmojisRequest(
            cog_name='my_cog', guild_id=1,
        ))
        result = await asyncio.wait_for(q.get(), timeout=5.0)
    assert isinstance(result, GuildEmojisResult)
    assert result.guild_id == 1


@pytest.mark.asyncio
async def test_fetch_history_error_delivers_error_result_to_queue():
    '''If the result payload contains an error key, a ChannelHistoryResult with error is delivered.'''
    result_store: dict = {}
    dispatcher = FakeDispatchServer(result_store)

    # Override enqueue to store an error result instead
    async def _enqueue_error(request_id, *_args, **_kwargs):
        result_store[request_id] = {'error': 'something went wrong'}

    dispatcher.enqueue_fetch_history = _enqueue_error

    redis_queue = FakeRedisDispatchQueue(result_store)
    server = DispatchHttpServer(dispatcher, redis_queue)
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        q = client.register_cog_queue('my_cog')
        await client.submit_request(FetchChannelHistoryRequest(
            cog_name='my_cog', guild_id=1, channel_id=2, limit=10,
        ))
        result = await asyncio.wait_for(q.get(), timeout=5.0)
    assert isinstance(result, ChannelHistoryResult)
    assert result.error is not None


@pytest.mark.asyncio
async def test_fetch_emojis_error_delivers_error_result_to_queue():
    '''If fetch_emojis result payload contains an error key, a GuildEmojisResult with error is delivered.'''
    result_store: dict = {}
    dispatcher = FakeDispatchServer(result_store)

    async def _enqueue_error(request_id, *_args, **_kwargs):
        result_store[request_id] = {'error': 'emoji fetch failed'}

    dispatcher.enqueue_fetch_emojis = _enqueue_error

    redis_queue = FakeRedisDispatchQueue(result_store)
    server = DispatchHttpServer(dispatcher, redis_queue)
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        q = client.register_cog_queue('my_cog')
        await client.submit_request(FetchGuildEmojisRequest(
            cog_name='my_cog', guild_id=1,
        ))
        result = await asyncio.wait_for(q.get(), timeout=5.0)
    assert isinstance(result, GuildEmojisResult)
    assert result.error is not None


@pytest.mark.asyncio
async def test_http_returns_none_for_non_json_response(mocker):
    '''_http returns None when the response content-type is not application/json.'''
    mock_resp = mocker.AsyncMock()
    mock_resp.content_type = 'text/plain'
    mock_resp.raise_for_status = mocker.Mock()
    mock_resp.__aenter__ = mocker.AsyncMock(return_value=mock_resp)
    mock_resp.__aexit__ = mocker.AsyncMock(return_value=False)
    mock_session = mocker.MagicMock()
    mock_session.closed = False
    mock_session.request = mocker.MagicMock(return_value=mock_resp)
    client = HttpDispatchClient('http://localhost:9999')
    client._session = mock_session  # pylint: disable=protected-access
    result = await client._http('POST', 'http://localhost:9999/test', {})  # pylint: disable=protected-access
    assert result is None


@pytest.mark.asyncio
async def test_post_failure_logs_error_and_does_not_raise(mocker):
    '''_post swallows and logs exceptions so fire-and-forget callers are not affected.'''
    _fail_the_call(mocker, RuntimeError('connection refused'))
    client = HttpDispatchClient('http://localhost:9999')
    # Should not raise even though the underlying call failed
    await client._post(dispatch_routes.SEND, {'guild_id': 1, 'channel_id': 2, 'content': 'hi'})  # pylint: disable=protected-access
    await client.close()


@pytest.mark.asyncio
async def test_poll_result_raises_dispatch_remote_error_on_timeout(mocker):
    '''_poll_result raises DispatchRemoteError after _POLL_TIMEOUT elapses with no result.'''
    mocker.patch('discord_core.clients.http_dispatch_client._POLL_TIMEOUT', 0)
    _, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        with pytest.raises(DispatchRemoteError, match='poll timeout'):
            await client._poll_result('nonexistent-id')  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_poll_result_sleeps_and_retries_until_result_available(mocker):
    '''_poll_result retries with backoff (lines 194-195) when the result is not yet ready.'''
    mocker.patch('discord_core.clients.http_dispatch_client._POLL_INTERVAL_BASE', 0)

    result_store: dict = {}

    class _DelayedQueue:
        '''Returns None on the first call, then the result on subsequent calls.'''

        def __init__(self):
            self._count = 0

        async def get_result(self, _request_id):
            '''Return None until the second call, then the ready result.'''
            self._count += 1
            return result_store.get('ready') if self._count >= 2 else None

    dispatcher = FakeDispatchServer(result_store)
    server = DispatchHttpServer(dispatcher, _DelayedQueue())
    result_store['ready'] = {'guild_id': 7, 'channel_id': 8, 'messages': []}

    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        payload = await client._poll_result('ready')  # pylint: disable=protected-access

    assert payload == {'guild_id': 7, 'channel_id': 8, 'messages': []}


# ---------------------------------------------------------------------------
# Circuit breaker integration
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_post_when_breaker_open_does_not_raise_and_skips_call(mocker):
    '''_post with breaker OPEN logs + records breaker_open metric but does not propagate.'''
    breaker = mocker.patch('discord_core.clients.http_dispatch_client._BREAKER')
    breaker.call = mocker.AsyncMock(side_effect=CircuitBreakerOpenError('open'))
    counter = mocker.patch('discord_core.clients.http_dispatch_client._REQUEST_COUNTER')
    client = HttpDispatchClient('http://localhost:9999')
    # Must not raise — fire-and-forget contract
    await client._post(dispatch_routes.SEND, {'guild_id': 1, 'channel_id': 2, 'content': 'hi'})  # pylint: disable=protected-access
    await client.close()
    counter.add.assert_called_with(1, {OUTCOME: 'breaker_open', PATH: under('discord_dispatcher', '/dispatch/send')})


@pytest.mark.asyncio
async def test_submit_fetch_when_breaker_open_propagates(mocker):
    '''_submit_fetch propagates CircuitBreakerOpenError so awaitable callers see the failure.'''
    breaker = mocker.patch('discord_core.clients.http_dispatch_client._BREAKER')
    breaker.call = mocker.AsyncMock(side_effect=CircuitBreakerOpenError('open'))
    counter = mocker.patch('discord_core.clients.http_dispatch_client._REQUEST_COUNTER')
    client = HttpDispatchClient('http://localhost:9999')
    with pytest.raises(CircuitBreakerOpenError):
        await client._submit_fetch(dispatch_routes.FETCH_HISTORY, {'guild_id': 1},  # pylint: disable=protected-access
                                   FetchHistoryResponse)
    await client.close()
    counter.add.assert_called_with(1, {OUTCOME: 'breaker_open', PATH: under('discord_dispatcher', '/dispatch/fetch_history')})


@pytest.mark.asyncio
async def test_post_success_records_metric(mocker):
    '''A successful _post call records a success result on the request counter.'''
    counter = mocker.patch('discord_core.clients.http_dispatch_client._REQUEST_COUNTER')
    dispatcher, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        await client._post(dispatch_routes.SEND, {'guild_id': 1, 'channel_id': 2, 'content': 'hi'})  # pylint: disable=protected-access
    assert any(c[0] == 'send_message' for c in dispatcher.calls)
    # Counter recorded a success
    assert mocker.call(1, {OUTCOME: 'success', PATH: under('discord_dispatcher', '/dispatch/send')}) in counter.add.call_args_list


@pytest.mark.asyncio
async def test_post_underlying_failure_records_failure_metric(mocker):
    '''A non-breaker exception path records outcome=failure and stays silent (fire-and-forget).'''
    _fail_the_call(mocker, RuntimeError('connection refused'))
    counter = mocker.patch('discord_core.clients.http_dispatch_client._REQUEST_COUNTER')
    client = HttpDispatchClient('http://localhost:9999')
    await client._post(dispatch_routes.SEND, {'guild_id': 1, 'channel_id': 2, 'content': 'hi'})  # pylint: disable=protected-access
    await client.close()
    counter.add.assert_called_with(1, {OUTCOME: 'failure', PATH: under('discord_dispatcher', '/dispatch/send')})


@pytest.mark.asyncio
async def test_submit_fetch_underlying_failure_records_failure_metric_and_propagates(mocker):
    '''_submit_fetch records outcome=failure and propagates non-breaker exceptions.'''
    _fail_the_call(mocker, RuntimeError('connection refused'))
    counter = mocker.patch('discord_core.clients.http_dispatch_client._REQUEST_COUNTER')
    client = HttpDispatchClient('http://localhost:9999')
    with pytest.raises(RuntimeError, match='connection refused'):
        await client._submit_fetch(dispatch_routes.FETCH_HISTORY, {'guild_id': 1},  # pylint: disable=protected-access
                                   FetchHistoryResponse)
    await client.close()
    counter.add.assert_called_with(1, {OUTCOME: 'failure', PATH: under('discord_dispatcher', '/dispatch/fetch_history')})


@pytest.mark.asyncio
async def test_poll_result_when_breaker_open_propagates(mocker):
    '''_poll_result propagates CircuitBreakerOpenError + records breaker_open metric.'''
    breaker = mocker.patch('discord_core.clients.http_dispatch_client._BREAKER')
    breaker.call = mocker.AsyncMock(side_effect=CircuitBreakerOpenError('open'))
    counter = mocker.patch('discord_core.clients.http_dispatch_client._REQUEST_COUNTER')
    client = HttpDispatchClient('http://localhost:9999')
    with pytest.raises(CircuitBreakerOpenError):
        await client._poll_result('any-id')  # pylint: disable=protected-access
    await client.close()
    counter.add.assert_called_with(1, {OUTCOME: 'breaker_open', PATH: under('discord_dispatcher', '/dispatch/results')})


@pytest.mark.asyncio
async def test_poll_result_underlying_failure_records_failure_metric_and_propagates(mocker):
    '''_poll_result records outcome=failure and propagates non-breaker exceptions.'''
    _fail_the_call(mocker, RuntimeError('boom'))
    counter = mocker.patch('discord_core.clients.http_dispatch_client._REQUEST_COUNTER')
    client = HttpDispatchClient('http://localhost:9999')
    with pytest.raises(RuntimeError, match='boom'):
        await client._poll_result('any-id')  # pylint: disable=protected-access
    await client.close()
    counter.add.assert_called_with(1, {OUTCOME: 'failure', PATH: under('discord_dispatcher', '/dispatch/results')})


@pytest.mark.asyncio
async def test_poll_result_timeout_records_timeout_metric(mocker):
    '''
    _poll_result records outcome=timeout before raising.

    The one outcome of the four with no assertion on it, which is why it was
    also the one left spelling its label key by hand after the others moved to
    the enum.
    '''
    mocker.patch('discord_core.clients.http_dispatch_client._POLL_TIMEOUT', 0)
    counter = mocker.patch('discord_core.clients.http_dispatch_client._REQUEST_COUNTER')
    _, server = _make_setup()
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpDispatchClient(str(tc.make_url('')), session=tc.session)
        with pytest.raises(DispatchRemoteError, match='poll timeout'):
            await client._poll_result('nonexistent-id')  # pylint: disable=protected-access
    counter.add.assert_called_with(1, {OUTCOME: 'timeout', PATH: under('discord_dispatcher', '/dispatch/results')})
