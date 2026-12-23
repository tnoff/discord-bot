'''
pod_ready_check: recorded once per probe, for every pod, after loop health.

Two properties, and the second is a bug fix rather than a refactor. The broker
and db health servers used to count inside their own `_check`, which runs BEFORE
`_apply_loop_health` folds in background-loop state -- so a stalled consumer loop
made the endpoint return 503 while the metric still said 'ok'. The other four
pods counted nothing at all, which is why only two of six appeared in Mimir.
'''
import asyncio
import json

import pytest

from discord_core.servers.health_server_base import HealthServerBase
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import AttributeNaming
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase


class _AlwaysOk(HealthServerBase):
    '''Minimal health server whose dependency is always reachable.'''

    async def _check(self):
        return True, {}


async def _probe(server, path=b'/health'):
    '''Drive one request through _handle and return (status, payload).'''
    reader = asyncio.StreamReader()
    reader.feed_data(b'GET ' + path + b' HTTP/1.1\r\n\r\n')
    reader.feed_eof()
    written = []

    class _Writer:
        def write(self, data):
            written.append(data)

        async def drain(self):
            return None

        def close(self):
            return None

        async def wait_closed(self):
            return None

    await server._handle(reader, _Writer())  # pylint: disable=protected-access
    raw = b''.join(written)
    status = int(raw.split(b' ', 2)[1])
    body = raw.split(b'\r\n\r\n', 1)[1]
    return status, json.loads(body)


@pytest.mark.asyncio
async def test_every_pod_records_its_own_name(mocker):
    '''
    The pod label comes from the server, so no pod reports anonymously.

    RedisPingHealthServer fronts BOTH the downloader and the search pod, which is
    why `pod` is a constructor argument rather than a class attribute -- a shared
    default would file two pods under one series, which is exactly the collision
    the naming scheme exists to prevent.
    '''
    counter = mocker.patch('discord_core.servers.health_server_base._POD_READY_CHECK_COUNTER')
    for pod in ('downloader', 'search'):
        counter.reset_mock()
        await _probe(_AlwaysOk(port=0, bind_address='127.0.0.1', pod=pod))
        assert counter.add.call_args.args[1][AttributeNaming.POD.value] == pod


@pytest.mark.asyncio
async def test_a_stalled_loop_makes_the_metric_agree_with_the_status(mocker):
    '''
    The metric and the HTTP status can no longer disagree.

    This is the case the old placement got wrong: `_check` says the dependency is
    fine, a registered loop is stalled, the endpoint 503s -- and the counter had
    already recorded 'ok' because it ran first.
    '''
    counter = mocker.patch('discord_core.servers.health_server_base._POD_READY_CHECK_COUNTER')
    mocker.patch.object(HealthServerBase, '_apply_loop_health',
                        staticmethod(lambda ok, extra: (False, extra)))
    status, _ = await _probe(_AlwaysOk(port=0, bind_address='127.0.0.1', pod='broker'))
    assert status == 503
    assert counter.add.call_args.args[1][AttributeNaming.OUTCOME.value] == 'unavailable', (
        'the metric reported healthy while the endpoint reported 503'
    )


@pytest.mark.asyncio
async def test_one_observation_per_probe(mocker):
    '''Not one per _check plus another for the readiness path.'''
    counter = mocker.patch('discord_core.servers.health_server_base._POD_READY_CHECK_COUNTER')
    await _probe(_AlwaysOk(port=0, bind_address='127.0.0.1', pod='bot'), path=b'/ready')
    assert counter.add.call_count == 1


class _Server:
    '''Stands in for one of the pod's HTTP servers.'''

    def __init__(self, serving):
        self.is_serving = serving


@pytest.mark.asyncio
async def test_readiness_waits_for_the_pods_servers_to_be_bound(mocker):
    '''RUNNING is advanced as soon as the servers are scheduled, so readiness also asks that each is accepting.'''
    mocker.patch('discord_core.utils.pod_lifecycle.create_observable_gauge')
    POD_LIFECYCLE.begin('broker')
    POD_LIFECYCLE.advance(Phase.RUNNING)
    bound = _Server(serving=False)
    server = _AlwaysOk(port=0, bind_address='127.0.0.1', pod='broker')
    server.track_servers([bound])
    assert await _probe(server, b'/ready') == (503, {'status': 'unavailable', 'servers_not_serving': ['_Server']})
    bound.is_serving = True
    assert await _probe(server, b'/ready') == (200, {'status': 'ok'})


@pytest.mark.asyncio
async def test_liveness_does_not_ask_whether_the_servers_are_bound(mocker):
    '''A server still binding must not get the pod killed.'''
    mocker.patch('discord_core.utils.pod_lifecycle.create_observable_gauge')
    server = _AlwaysOk(port=0, bind_address='127.0.0.1', pod='broker')
    server.track_servers([_Server(serving=False)])
    assert (await _probe(server, b'/health'))[0] == 200


@pytest.mark.asyncio
async def test_each_probe_is_counted_under_the_probe_it_answered(mocker):
    '''A liveness check is not a readiness check: the series says which one failed.'''
    counter = mocker.patch('discord_core.servers.health_server_base._POD_READY_CHECK_COUNTER')
    server = _AlwaysOk(port=0, bind_address='127.0.0.1', pod='search')
    await _probe(server, b'/health')
    await _probe(server, b'/ready')
    assert [call.args[1][AttributeNaming.PROBE.value] for call in counter.add.call_args_list] == [
        'liveness', 'readiness']


@pytest.mark.asyncio
async def test_a_stalled_loop_that_does_not_gate_is_named_but_does_not_fail_the_probe():
    '''The payload says the backup is stalled; liveness stays 200. A gating loop beside it still 503s.'''
    now = [0.0]
    LOOP_HEALTH.register('backup', stale_after_seconds=60, time_func=lambda: now[0], gating=False)
    core = LOOP_HEALTH.register('core', stale_after_seconds=60, time_func=lambda: now[0])
    now[0] = 61.0
    core.record_success()
    status, payload = await _probe(_AlwaysOk(port=0, bind_address='127.0.0.1', pod='p'))
    assert status == 200
    assert payload['loops'] == {'backup': 'stalled', 'core': 'ok'}
    now[0] = 130.0
    status, payload = await _probe(_AlwaysOk(port=0, bind_address='127.0.0.1', pod='p'))
    assert status == 503
    assert payload['loops']['core'] == 'stalled'
