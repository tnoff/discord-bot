import asyncio
import signal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from discord_core.cli._lib import pod_runner, worker_pod
from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import DiscordBotException, ExitEarlyException
from discord_core.utils.common import GeneralConfig
from discord_core.utils.loop_health import LOOP_HEALTH, LoopHealth
from discord_core.utils.otel import MetricNaming
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase


@pytest.fixture(autouse=True, name='no_lifecycle_gauge')
def _no_lifecycle_gauge():
    '''Keep the real meter out of these tests.'''
    with patch('discord_core.utils.pod_lifecycle.create_observable_gauge') as gauge:
        yield gauge


@pytest.fixture(autouse=True)
def clean_registry():
    '''Keep the process-wide loop-health registry empty around each test.'''
    LOOP_HEALTH.reset()
    yield
    LOOP_HEALTH.reset()


def test_require_redis_manager_needs_redis():
    '''Without a redis url or sentinel the pod refuses to start.'''
    with pytest.raises(DiscordBotException, match='Redis required for search HA mode'):
        worker_pod.require_redis_manager(GeneralConfig(), 'search')


def test_require_redis_manager_builds_manager():
    '''A configured redis url yields a RedisManager.'''
    manager = worker_pod.require_redis_manager(GeneralConfig(redis_url='redis://localhost:6379'), 'search')
    assert isinstance(manager, RedisManager)


def test_require_redis_manager_accepts_sentinel():
    '''A sentinel config alone also satisfies the redis requirement.'''
    config = GeneralConfig(redis_sentinel={'sentinels': ['sentinel-a:26379']})
    assert isinstance(worker_pod.require_redis_manager(config, 'downloader'), RedisManager)


def test_require_broker_url_returns_url():
    '''The configured broker url is returned.'''
    settings = {'music': {'broker_client': {'url': 'http://broker:8080'}}}
    assert worker_pod.require_broker_url(settings, 'search') == 'http://broker:8080'


@pytest.mark.parametrize('settings', [
    {},
    {'music': {}},
    {'music': {'broker_client': None}},
    {'music': {'broker_client': {'url': ''}}},
])
def test_require_broker_url_missing_raises(settings):
    '''Any shape lacking music.broker_client.url fails with a clear message.'''
    with pytest.raises(DiscordBotException, match='music.broker_client.url required for search HA mode'):
        worker_pod.require_broker_url(settings, 'search')


@pytest.mark.parametrize('monitoring', [
    None,
    {'otlp': {'enabled': False}},
    {'otlp': {'enabled': False}, 'health_server': {'enabled': False}},
])
def test_build_redis_health_server_disabled_returns_none(monitoring):
    '''No enabled health_server block means no server.'''
    config = GeneralConfig(monitoring=monitoring)
    assert worker_pod.build_redis_health_server(config, MagicMock(), 'search') is None


def test_build_redis_health_server_enabled_uses_config():
    '''An enabled health_server builds the ping server with the configured port, bind address and pod.'''
    config = GeneralConfig(monitoring={
        'otlp': {'enabled': False},
        'health_server': {'enabled': True, 'port': 9191, 'bind_address': '127.0.0.1'},
    })
    manager = MagicMock()
    with patch.object(worker_pod, 'RedisPingHealthServer') as server_cls:
        result = worker_pod.build_redis_health_server(config, manager, 'search')
    assert result is server_cls.return_value
    server_cls.assert_called_once_with(manager, port=9191, bind_address='127.0.0.1', pod='search')


@pytest.mark.asyncio
async def test_drive_loop_records_success_until_stopped():
    '''Each iteration records success; the loop ends once the stop event is set.'''
    stop = asyncio.Event()
    health = MagicMock(spec=LoopHealth)
    calls = []

    async def iteration(event):
        calls.append(event)
        if len(calls) == 3:
            stop.set()

    await worker_pod.drive_loop(iteration, stop, MagicMock(), health, 'failed')
    assert calls == [stop] * 3
    assert health.record_success.call_count == 3
    health.record_error.assert_not_called()


@pytest.mark.asyncio
async def test_drive_loop_exit_early_breaks_without_success():
    '''ExitEarlyException ends the loop without recording success or error.'''
    health = MagicMock(spec=LoopHealth)
    iteration = AsyncMock(side_effect=ExitEarlyException)
    await worker_pod.drive_loop(iteration, asyncio.Event(), MagicMock(), health, 'failed')
    iteration.assert_awaited_once()
    health.record_success.assert_not_called()
    health.record_error.assert_not_called()


@pytest.mark.asyncio
async def test_drive_loop_logs_error_and_retries():
    '''An unexpected error is logged, recorded, backed off, and the loop carries on.'''
    stop = asyncio.Event()
    health = MagicMock(spec=LoopHealth)
    driver_logger = MagicMock()
    attempts = []

    async def iteration(_event):
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError('redis blip')
        stop.set()

    with patch.object(worker_pod.asyncio, 'sleep', new=AsyncMock()) as sleep:
        await worker_pod.drive_loop(iteration, stop, driver_logger, health, 'consumer failed')
    assert len(attempts) == 2
    health.record_error.assert_called_once_with()
    health.record_success.assert_called_once_with()
    driver_logger.exception.assert_called_once_with('consumer failed')
    sleep.assert_awaited_once_with(1)


@pytest.mark.asyncio
async def test_stale_block_sweep_warns_with_how_many_it_cleared():
    '''The sweep removes the leftovers and says how many, so a restored snapshot's blocks are not silent.'''
    worker = MagicMock()
    worker.clear_stale_guild_blocks = AsyncMock(return_value=2)
    with patch.object(worker_pod, 'logger') as log:
        await worker_pod.stale_block_sweep(worker, 'Downloader')()
    worker.clear_stale_guild_blocks.assert_awaited_once()
    log.warning.assert_called_once()
    assert log.warning.call_args.args[1:] == ('Downloader', 2)


@pytest.mark.asyncio
async def test_stale_block_sweep_finding_nothing_is_quiet():
    '''A sweep that removes nothing logs no warning, which is every start after the first.'''
    worker = MagicMock()
    worker.clear_stale_guild_blocks = AsyncMock(return_value=0)
    with patch.object(worker_pod, 'logger') as log:
        await worker_pod.stale_block_sweep(worker, 'Search')()
    log.warning.assert_not_called()
