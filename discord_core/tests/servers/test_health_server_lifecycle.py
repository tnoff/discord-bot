'''
What the pod's lifecycle phase does to the health endpoints.

Liveness must not fail a pod for stopping its loops on purpose, and readiness is true only while the
pod is running. A pod that never began (every pod that has not adopted the lifecycle) is unaffected.
'''
import pytest

from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase

from discord_core.tests.servers.test_health_server_base import _AlwaysOk, _probe


def _stalled_loop():
    '''Register a loop whose last success is long past its staleness window.'''
    now = [0.0]
    LOOP_HEALTH.register('consumer', stale_after_seconds=10, time_func=lambda: now[0])
    now[0] = 100.0


@pytest.mark.asyncio
async def test_a_pod_that_never_began_answers_exactly_as_before(mocker):
    mocker.patch('discord_core.utils.pod_lifecycle.create_observable_gauge')
    server = _AlwaysOk(port=0, bind_address='127.0.0.1', pod='downloader')
    assert await _probe(server, b'/health') == (200, {'status': 'ok'})
    assert await _probe(server, b'/ready') == (200, {'status': 'ok'})


@pytest.mark.asyncio
async def test_a_stalled_loop_still_fails_liveness_while_the_pod_is_running(mocker):
    mocker.patch('discord_core.utils.pod_lifecycle.create_observable_gauge')
    POD_LIFECYCLE.begin('downloader')
    POD_LIFECYCLE.advance(Phase.RUNNING)
    _stalled_loop()
    status, payload = await _probe(_AlwaysOk(port=0, bind_address='127.0.0.1', pod='downloader'))
    assert status == 503
    assert payload['loops'] == {'consumer': 'stalled'}


@pytest.mark.asyncio
async def test_a_long_drain_does_not_fail_liveness_however_stale_the_loops_get(mocker):
    '''The loops read as stopped, not stalled, for as long as the pod drains.'''
    mocker.patch('discord_core.utils.pod_lifecycle.create_observable_gauge')
    POD_LIFECYCLE.begin('downloader')
    POD_LIFECYCLE.advance(Phase.RUNNING)
    _stalled_loop()
    POD_LIFECYCLE.advance(Phase.DRAINING)
    status, payload = await _probe(_AlwaysOk(port=0, bind_address='127.0.0.1', pod='downloader'))
    assert status == 200
    assert payload == {'status': 'ok', 'loops': {'consumer': 'stopped'}, 'phase': 'draining'}


@pytest.mark.asyncio
async def test_readiness_follows_the_phase_and_names_it_when_not_ready(mocker):
    mocker.patch('discord_core.utils.pod_lifecycle.create_observable_gauge')
    server = _AlwaysOk(port=0, bind_address='127.0.0.1', pod='db')
    POD_LIFECYCLE.begin('db')
    seen = [await _probe(server, b'/ready')]
    for phase in (Phase.RUNNING, Phase.DRAINING, Phase.CLOSING):
        POD_LIFECYCLE.advance(phase)
        seen.append(await _probe(server, b'/ready'))
    assert seen == [
        (503, {'status': 'unavailable', 'phase': 'starting'}),
        (200, {'status': 'ok'}),
        (503, {'status': 'unavailable', 'phase': 'draining'}),
        (503, {'status': 'unavailable', 'phase': 'closing'})]


@pytest.mark.asyncio
async def test_liveness_is_not_affected_by_a_pod_that_is_still_starting(mocker):
    mocker.patch('discord_core.utils.pod_lifecycle.create_observable_gauge')
    POD_LIFECYCLE.begin('db')
    status, payload = await _probe(_AlwaysOk(port=0, bind_address='127.0.0.1', pod='db'), b'/health')
    assert status == 200
    assert payload == {'status': 'ok', 'phase': 'starting'}
