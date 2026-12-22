'''
RedisPingHealthServer: liveness and readiness both ask Redis, bounded so a hung Redis answers 503.

How long an outage is ridden out before the pod is restarted is the kubelet's liveness threshold, not this class.
'''
import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from discord_core.servers import redis_health_server
from discord_core.servers.redis_health_server import RedisPingHealthServer
from discord_core.tests.servers.test_health_server_base import _probe
from discord_core.utils.loop_health import LOOP_HEALTH


@pytest.fixture(name='loops', autouse=True)
def _loops():
    '''Every test starts and ends with no registered loops, whatever it registers.'''
    LOOP_HEALTH.reset()
    yield LOOP_HEALTH
    LOOP_HEALTH.reset()


def _server(ping):
    redis_manager = MagicMock()
    redis_manager.client.ping = ping
    return RedisPingHealthServer(redis_manager, pod='dispatcher')


async def _never_answers():
    await asyncio.Event().wait()


@pytest.mark.asyncio
async def test_liveness_fails_while_redis_is_down():
    '''Both probes ask Redis: a pod that cannot reach the store it works from is not healthy.'''
    ping = AsyncMock(side_effect=ConnectionError('redis is away'))

    status, payload = await _probe(_server(ping), b'/health')

    assert (status, payload) == (503, {'status': 'unavailable', 'redis': 'unavailable'})


@pytest.mark.asyncio
async def test_liveness_is_ok_while_redis_answers():
    assert await _probe(_server(AsyncMock(return_value=True)), b'/health') == (200, {'status': 'ok'})


@pytest.mark.asyncio
async def test_liveness_does_not_wait_on_a_redis_that_hangs(mocker):
    '''A Service with no ready endpoints hangs the connect. The bound turns that into a 503 inside the probe
    timeout, rather than a probe that times out and is counted the same way.'''
    mocker.patch.object(redis_health_server, 'READINESS_PING_TIMEOUT_SECONDS', 0.05)

    status, _ = await asyncio.wait_for(_probe(_server(AsyncMock(side_effect=_never_answers)), b'/health'), timeout=2)

    assert status == 503


@pytest.mark.asyncio
@pytest.mark.parametrize('path', [b'/health', b'/', b'/anything'])
async def test_every_non_readiness_path_is_liveness(path):
    '''HealthServerBase treats any path that is not a readiness one as liveness, and it asks Redis too.'''
    status, _ = await _probe(_server(AsyncMock(side_effect=ConnectionError('redis is away'))), path)

    assert status == 503


@pytest.mark.asyncio
@pytest.mark.parametrize('path', [b'/ready', b'/readyz', b'/readiness'])
async def test_readiness_is_ok_when_redis_answers(path):
    ping = AsyncMock(return_value=True)

    status, payload = await _probe(_server(ping), path)

    assert (status, payload) == (200, {'status': 'ok'})
    ping.assert_awaited_once()


@pytest.mark.asyncio
async def test_readiness_is_unavailable_when_redis_raises():
    status, payload = await _probe(_server(AsyncMock(side_effect=ConnectionError('redis is away'))), b'/ready')

    assert (status, payload) == (503, {'status': 'unavailable', 'redis': 'unavailable'})


@pytest.mark.asyncio
async def test_readiness_is_unavailable_when_redis_hangs(mocker):
    '''The bound is what keeps a hung ping from holding the request open past the probe timeout.'''
    mocker.patch.object(redis_health_server, 'READINESS_PING_TIMEOUT_SECONDS', 0.05)

    status, payload = await asyncio.wait_for(
        _probe(_server(AsyncMock(side_effect=_never_answers)), b'/ready'), timeout=2)

    assert (status, payload) == (503, {'status': 'unavailable', 'redis': 'unavailable'})


@pytest.mark.asyncio
async def test_a_stalled_loop_still_fails_liveness(loops):
    '''A wedged consumer loop fails liveness even while Redis answers.'''
    health = loops.register('consumer', stale_after_seconds=0)
    health.mark_running()
    await asyncio.sleep(0.01)

    status, payload = await _probe(_server(AsyncMock(return_value=True)), b'/health')

    assert status == 503
    assert payload['loops']['consumer'] != 'ok'
