'''
The health server base: what a probe answers, and what it folds in (loop health, the pod lifecycle, the servers a
pod fronts).
'''
import asyncio
import json

import pytest

from discord_core.servers.health_server_base import HealthServerBase
from discord_core.utils.loop_health import LOOP_HEALTH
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
