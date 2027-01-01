from unittest.mock import MagicMock, patch

import pytest

from discord_core.cli._lib import pod_setup
from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig


def test_require_redis_manager_needs_redis():
    '''Without a redis url or sentinel the pod refuses to start.'''
    with pytest.raises(DiscordBotException, match='Redis required for search HA mode'):
        pod_setup.require_redis_manager(GeneralConfig(), 'search')


def test_require_redis_manager_builds_manager():
    '''A configured redis url yields a RedisManager.'''
    manager = pod_setup.require_redis_manager(GeneralConfig(redis_url='redis://localhost:6379'), 'search')
    assert isinstance(manager, RedisManager)


def test_require_redis_manager_accepts_sentinel():
    '''A sentinel config alone also satisfies the redis requirement.'''
    config = GeneralConfig(redis_sentinel={'sentinels': ['sentinel-a:26379']})
    assert isinstance(pod_setup.require_redis_manager(config, 'downloader'), RedisManager)


@pytest.mark.parametrize('monitoring', [
    None,
    {'otlp': {'enabled': False}},
    {'otlp': {'enabled': False}, 'health_server': {'enabled': False}},
])
def test_build_redis_health_server_disabled_returns_none(monitoring):
    '''No enabled health_server block means no server.'''
    config = GeneralConfig(monitoring=monitoring)
    assert pod_setup.build_redis_health_server(config, MagicMock(), 'search') is None


def test_build_redis_health_server_enabled_uses_config():
    '''An enabled health_server builds the ping server with the configured port, bind address and pod.'''
    config = GeneralConfig(monitoring={
        'otlp': {'enabled': False},
        'health_server': {'enabled': True, 'port': 9191, 'bind_address': '127.0.0.1'},
    })
    manager = MagicMock()
    with patch.object(pod_setup, 'RedisPingHealthServer') as server_cls:
        result = pod_setup.build_redis_health_server(config, manager, 'search')
    assert result is server_cls.return_value
    server_cls.assert_called_once_with(manager, port=9191, bind_address='127.0.0.1', pod='search')


def test_enabled_health_server_config_returns_the_block_when_enabled():
    '''The enabled block is handed back as is, so a caller reads port and bind address from it.'''
    config = GeneralConfig(monitoring={
        'otlp': {'enabled': False},
        'health_server': {'enabled': True, 'port': 9191, 'bind_address': '127.0.0.1'},
    })
    health = pod_setup.enabled_health_server_config(config)
    assert (health.port, health.bind_address) == (9191, '127.0.0.1')


@pytest.mark.parametrize('monitoring', [None, {'otlp': {'enabled': False}},
                                        {'otlp': {'enabled': False}, 'health_server': {'enabled': False}}])
def test_enabled_health_server_config_is_none_unless_enabled(monitoring):
    '''No monitoring, no health_server block, or a disabled one all read as "off".'''
    assert pod_setup.enabled_health_server_config(GeneralConfig(monitoring=monitoring)) is None


def test_server_bind_defaults_to_every_interface_and_the_given_port():
    '''An absent block is the default host and the pod's own default port.'''
    assert pod_setup.server_bind({'general': {}}, 'search_server', 8084) == ('0.0.0.0', 8084)
    assert pod_setup.server_bind({}, 'search_server', 8084) == ('0.0.0.0', 8084)


def test_server_bind_reads_host_and_port_from_the_named_block():
    '''The named block wins, and a port written as a string is an int.'''
    settings = {'general': {'search_server': {'host': '127.0.0.1', 'port': '9000'}, 'other_server': {'port': 1}}}
    assert pod_setup.server_bind(settings, 'search_server', 8084) == ('127.0.0.1', 9000)
    assert pod_setup.server_bind(settings, 'other_server', 8084) == ('0.0.0.0', 1)


def test_server_bind_treats_an_empty_block_as_absent():
    '''`search_server:` with nothing under it is None in YAML, and still means the defaults.'''
    assert pod_setup.server_bind({'general': {'search_server': None}}, 'search_server', 8084) == ('0.0.0.0', 8084)


def test_load_pod_config_enables_request_spans_before_it_reads_the_config():
    '''The spans are switched on first, so a client built while the config loads is already traced by route.'''
    order = []
    with patch.object(pod_setup, 'enable_request_spans', side_effect=lambda: order.append('spans')), \
            patch.object(pod_setup, 'parse_and_validate_config',
                         side_effect=lambda path: order.append(path) or ({'general': {}}, 'general-config')) as parse:
        result = pod_setup.load_pod_config('pod.yml')
    assert order == ['spans', 'pod.yml']
    parse.assert_called_once_with('pod.yml')
    assert result == ({'general': {}}, 'general-config')


def test_database_http_urls_reads_the_list_or_the_single_url():
    '''One URL is a one-shard db; a list is a sharded one, in shard order.'''
    assert pod_setup.database_http_urls({'database_http_urls': ['http://a', 'http://b']}) == ['http://a', 'http://b']
    assert pod_setup.database_http_urls({'database_http_url': 'http://a'}) == ['http://a']
    assert not pod_setup.database_http_urls({})
    assert not pod_setup.database_http_urls({'database_http_urls': [], 'database_http_url': None})


def test_database_http_urls_refuses_both_settings():
    '''Two ways to say the same thing would leave one of them silently ignored.'''
    with pytest.raises(DiscordBotException, match='not both'):
        pod_setup.database_http_urls({'database_http_urls': ['http://a'], 'database_http_url': 'http://b'})
