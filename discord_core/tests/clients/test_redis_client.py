from unittest.mock import AsyncMock, MagicMock
import pytest
import fakeredis.aioredis
import redis
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff

from discord_core.clients import redis_client as redis_client_module
from discord_core.clients.redis_client import RedisManager
from discord_core.utils.common import GeneralConfig, RedisSentinelConfig

from discord_core.workers.redis_queues import (
    BUNDLE_KEY_PREFIX,
    save_bundle,
    delete_bundle,
    load_all_bundles,
)


@pytest.mark.asyncio
async def test_save_and_load_bundle():
    '''save_bundle then load_all_bundles returns the original dict.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True, protocol=2)
    bundle_dict = {'guild_id': 1, 'channel_id': 2, 'sticky_messages': True, 'message_contexts': []}
    await save_bundle(client, 'key1', bundle_dict)
    result = await load_all_bundles(client)
    assert 'key1' in result
    assert result['key1'] == bundle_dict


@pytest.mark.asyncio
async def test_delete_bundle():
    '''delete_bundle removes the key so load_all_bundles returns empty.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True, protocol=2)
    bundle_dict = {'guild_id': 1, 'channel_id': 2, 'sticky_messages': True, 'message_contexts': []}
    await save_bundle(client, 'key1', bundle_dict)
    await delete_bundle(client, 'key1')
    result = await load_all_bundles(client)
    assert result == {}


@pytest.mark.asyncio
async def test_load_all_bundles_empty():
    '''load_all_bundles returns {} when Redis has no bundle keys.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True, protocol=2)
    result = await load_all_bundles(client)
    assert result == {}


@pytest.mark.asyncio
async def test_load_all_bundles_multiple():
    '''load_all_bundles returns all saved bundles.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True, protocol=2)
    bundle_a = {'guild_id': 1, 'channel_id': 2, 'sticky_messages': True, 'message_contexts': []}
    bundle_b = {'guild_id': 3, 'channel_id': 4, 'sticky_messages': False, 'message_contexts': []}
    await save_bundle(client, 'key_a', bundle_a)
    await save_bundle(client, 'key_b', bundle_b)
    result = await load_all_bundles(client)
    assert 'key_a' in result
    assert 'key_b' in result
    assert result['key_a'] == bundle_a
    assert result['key_b'] == bundle_b


@pytest.mark.asyncio
async def test_load_all_bundles_ignores_unrelated_keys():
    '''Keys without the bundle prefix are not returned.'''
    client = fakeredis.aioredis.FakeRedis(decode_responses=True, protocol=2)
    await client.set('some_other_key', 'value')
    bundle_dict = {'guild_id': 1, 'channel_id': 2, 'sticky_messages': True, 'message_contexts': []}
    await save_bundle(client, 'key1', bundle_dict)
    result = await load_all_bundles(client)
    assert list(result.keys()) == ['key1']
    assert BUNDLE_KEY_PREFIX + 'key1' not in result


# ---------------------------------------------------------------------------
# RedisManager
# ---------------------------------------------------------------------------

def test_redis_manager_client_raises_before_start():
    '''client property raises RuntimeError when start() has not been called.'''
    manager = RedisManager('redis://localhost:6379/0')
    with pytest.raises(RuntimeError, match='has not been started'):
        _ = manager.client


@pytest.mark.asyncio
async def test_redis_manager_start_opens_connection(mocker):
    '''start() calls aioredis.from_url with the resilience kwargs and stores the client.'''
    fake_client = AsyncMock()
    mock_from_url = mocker.patch(
        'discord_core.clients.redis_client.aioredis.from_url',
        return_value=fake_client,
    )
    retry_spy = mocker.spy(redis_client_module, 'Retry')
    manager = RedisManager('redis://localhost:6379/0')
    await manager.start()
    assert manager.client is fake_client
    mock_from_url.assert_called_once()
    args, kwargs = mock_from_url.call_args
    assert args == ('redis://localhost:6379/0',)
    assert kwargs['decode_responses'] is True
    assert kwargs['max_connections'] == redis_client_module.DEFAULT_MAX_CONNECTIONS
    assert kwargs['health_check_interval'] == 30
    assert kwargs['socket_keepalive'] is True
    assert kwargs['socket_connect_timeout'] == 5
    assert kwargs['socket_timeout'] == redis_client_module.SOCKET_TIMEOUT_SECONDS
    assert kwargs['retry_on_error'] == [
        redis.exceptions.ConnectionError, redis.exceptions.TimeoutError,
    ]
    assert isinstance(kwargs['retry'], Retry)
    # Retry was built as Retry(ExponentialBackoff(), 3) — assert without touching internals.
    retry_spy.assert_called_once()
    (backoff_arg, retries_arg), _ = retry_spy.call_args
    assert isinstance(backoff_arg, ExponentialBackoff)
    assert retries_arg == 3


@pytest.mark.asyncio
async def test_redis_manager_close_calls_aclose_and_clears_client():
    '''close() calls aclose() on the underlying client and sets it to None.'''
    fake_client = AsyncMock()
    manager = RedisManager.from_client(fake_client)
    await manager.close()
    fake_client.aclose.assert_awaited_once()
    with pytest.raises(RuntimeError):
        _ = manager.client


@pytest.mark.asyncio
async def test_redis_manager_close_noop_when_not_started():
    '''close() is safe to call when start() has never been called.'''
    manager = RedisManager('redis://localhost:6379/0')
    await manager.close()  # should not raise


@pytest.mark.asyncio
async def test_redis_manager_start_uses_sentinel(mocker):
    '''start() with sentinels builds a Sentinel and resolves the primary via master_for.'''
    fake_client = AsyncMock()
    mock_sentinel = MagicMock()
    mock_sentinel.master_for.return_value = fake_client
    mock_sentinel_cls = mocker.patch(
        'discord_core.clients.redis_client.Sentinel',
        return_value=mock_sentinel,
    )
    manager = RedisManager(sentinels=[('redis-sentinel', 26379)], service_name='mymaster')
    await manager.start()
    assert manager.client is fake_client
    # Sentinel constructed with our addrs + snappy sentinel-connect kwargs.
    (sentinels_arg,), sentinel_kwargs = mock_sentinel_cls.call_args
    assert sentinels_arg == [('redis-sentinel', 26379)]
    assert sentinel_kwargs['sentinel_kwargs'] == {
        'socket_connect_timeout': 5, 'socket_keepalive': True,
    }
    # master_for resolves 'mymaster' with the shared resilience kwargs.
    (service_arg,), master_kwargs = mock_sentinel.master_for.call_args
    assert service_arg == 'mymaster'
    assert master_kwargs['decode_responses'] is True
    assert master_kwargs['health_check_interval'] == 30
    assert master_kwargs['socket_keepalive'] is True
    assert master_kwargs['socket_connect_timeout'] == 5
    assert master_kwargs['retry_on_error'] == [
        redis.exceptions.ConnectionError, redis.exceptions.TimeoutError,
    ]
    assert isinstance(master_kwargs['retry'], Retry)


@pytest.mark.asyncio
async def test_redis_manager_close_also_closes_sentinels(mocker):
    '''close() aclose()s the client and every Sentinel connection, then clears them.'''
    fake_client = AsyncMock()
    sentinel_conn_a = AsyncMock()
    sentinel_conn_b = AsyncMock()
    mock_sentinel = MagicMock()
    mock_sentinel.master_for.return_value = fake_client
    mock_sentinel.sentinels = [sentinel_conn_a, sentinel_conn_b]
    mocker.patch('discord_core.clients.redis_client.Sentinel', return_value=mock_sentinel)
    manager = RedisManager(sentinels=[('redis-sentinel', 26379)], service_name='mymaster')
    await manager.start()
    await manager.close()
    fake_client.aclose.assert_awaited_once()
    sentinel_conn_a.aclose.assert_awaited_once()
    sentinel_conn_b.aclose.assert_awaited_once()
    with pytest.raises(RuntimeError):
        _ = manager.client


@pytest.mark.asyncio
async def test_from_general_config_uses_sentinel_when_configured(mocker):
    '''from_general_config prefers Sentinel HA when redis_sentinel is set.'''
    gc = GeneralConfig(
        discord_token='t',
        redis_sentinel=RedisSentinelConfig(sentinels=['redis-sentinel:26379']),
    )
    mock_sentinel = MagicMock()
    mock_sentinel.master_for.return_value = AsyncMock()
    sentinel_cls = mocker.patch(
        'discord_core.clients.redis_client.Sentinel',
        return_value=mock_sentinel,
    )
    manager = RedisManager.from_general_config(gc)
    await manager.start()
    (sentinels_arg,), _ = sentinel_cls.call_args
    assert sentinels_arg == [('redis-sentinel', 26379)]
    assert mock_sentinel.master_for.call_args[0][0] == 'mymaster'


@pytest.mark.asyncio
async def test_from_general_config_falls_back_to_url(mocker):
    '''from_general_config uses the direct URL when no Sentinel config is present.'''
    gc = GeneralConfig(discord_token='t', redis_url='redis://localhost:6379/0')
    mock_from_url = mocker.patch(
        'discord_core.clients.redis_client.aioredis.from_url',
        return_value=AsyncMock(),
    )
    manager = RedisManager.from_general_config(gc)
    await manager.start()
    args, _ = mock_from_url.call_args
    assert args == ('redis://localhost:6379/0',)


@pytest.mark.asyncio
async def test_redis_manager_max_connections_is_configurable(mocker):
    '''A max_connections passed to the manager reaches the connection pool.'''
    mock_from_url = mocker.patch('discord_core.clients.redis_client.aioredis.from_url', return_value=AsyncMock())
    manager = RedisManager('redis://localhost:6379/0', max_connections=7)
    await manager.start()
    assert mock_from_url.call_args.kwargs['max_connections'] == 7
