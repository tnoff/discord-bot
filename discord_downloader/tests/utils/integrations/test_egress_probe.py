'''Tests for ExitProbe / MullvadExitProbe — the downloader's egress-exit probe.'''
import asyncio

import aiohttp
import pytest
from opentelemetry.instrumentation.utils import is_instrumentation_enabled

from discord_core.exceptions import DiscordBotException

from discord_downloader.utils.integrations.egress_probe import (
    EXIT_PROBE_TYPES, MULLVAD_JSON_URL, MullvadExitProbe, UNKNOWN_EXIT,
    PoolExitIpProbe, _default_session_factory, build_exit_probe, cached_exit_attributes,
    cached_exit_hostname,
)


class _FakeResponse:
    '''aiohttp-response-shaped async context manager returning a fixed payload.'''

    def __init__(self, payload, raise_exc=None):
        self._payload = payload
        self._raise_exc = raise_exc

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    def raise_for_status(self):
        '''Mimic aiohttp's raise_for_status, raising the configured error.'''
        if self._raise_exc is not None:
            raise self._raise_exc

    async def json(self):
        '''Return the canned JSON payload.'''
        return self._payload


class _FakeSession:
    '''aiohttp-session-shaped async context manager recording get() calls.'''

    def __init__(self, response):
        self._response = response
        self.get_calls = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    def get(self, url, proxy=None):
        '''Record the URL + proxy and hand back the canned response.'''
        self.get_calls.append((url, proxy))
        return self._response


def _probe(payload=None, raise_exc=None, proxy='http://discord-vpn:8888'):
    '''Return (probe, session) wired to a fake session returning payload.'''
    session = _FakeSession(_FakeResponse(payload or {}, raise_exc=raise_exc))
    probe = MullvadExitProbe(proxy, session_factory=lambda: session)
    return probe, session


@pytest.mark.asyncio
async def test_refresh_caches_hostname_and_ip_through_proxy():
    '''refresh() caches the exit hostname + IP and requests through the proxy.'''
    probe, session = _probe({'mullvad_exit_ip_hostname': 'us-lax-wg-101', 'ip': '1.2.3.4'})
    await probe.refresh()
    assert probe.exit_hostname == 'us-lax-wg-101'
    assert probe.exit_ip == '1.2.3.4'
    assert session.get_calls == [(MULLVAD_JSON_URL, 'http://discord-vpn:8888')]


@pytest.mark.asyncio
async def test_refresh_failsafe_on_non_dict_payload():
    '''A non-dict JSON body (e.g. a list) normalizes to unknown, never raises.'''
    probe, _ = _probe(['not', 'a', 'dict'])
    await probe.refresh()
    assert probe.exit_hostname is None
    assert probe.exit_ip is None
    assert cached_exit_attributes(probe) == (UNKNOWN_EXIT, UNKNOWN_EXIT)


@pytest.mark.asyncio
async def test_refresh_failsafe_on_non_string_fields():
    '''Null / non-string fields normalize to None (=> unknown downstream).'''
    probe, _ = _probe({'mullvad_exit_ip_hostname': None, 'ip': 12345})
    await probe.refresh()
    assert probe.exit_hostname is None
    assert probe.exit_ip is None


@pytest.mark.asyncio
async def test_refresh_strips_and_drops_blank_fields():
    '''Padded values are stripped; whitespace-only fields collapse to None.'''
    probe, _ = _probe({'mullvad_exit_ip_hostname': '  us-lax-wg-101  ', 'ip': '   '})
    await probe.refresh()
    assert probe.exit_hostname == 'us-lax-wg-101'
    assert probe.exit_ip is None


@pytest.mark.asyncio
async def test_refresh_raises_on_http_error():
    '''A non-2xx response propagates out of refresh() (run() is what swallows it).'''
    probe, _ = _probe(raise_exc=aiohttp.ClientResponseError(None, None, status=502))
    with pytest.raises(aiohttp.ClientResponseError):
        await probe.refresh()
    # Never-probed cache stays None.
    assert probe.exit_hostname is None
    assert probe.exit_ip is None


@pytest.mark.asyncio
async def test_run_swallows_error_and_keeps_last_value(mocker):
    '''run() keeps the last-known exit when a later refresh fails, never raising.'''
    probe, _ = _probe({'mullvad_exit_ip_hostname': 'se-sto-wg-001', 'ip': '9.9.9.9'})
    await probe.refresh()  # seed a known-good value
    stop = asyncio.Event()

    async def _boom():
        stop.set()
        raise RuntimeError('proxy down')

    mocker.patch.object(probe, 'refresh', side_effect=_boom)
    await probe.run(stop, interval=0.001)  # must not raise
    # Last-known value survived the failed refresh.
    assert probe.exit_hostname == 'se-sto-wg-001'
    assert probe.exit_ip == '9.9.9.9'


@pytest.mark.asyncio
async def test_run_refreshes_each_tick_until_stopped(mocker):
    '''run() refreshes across ticks (exercising the inter-tick wait) then exits.'''
    probe, _ = _probe()
    stop = asyncio.Event()
    calls = {'n': 0}

    async def _refresh():
        calls['n'] += 1
        if calls['n'] == 2:
            stop.set()

    mocker.patch.object(probe, 'refresh', side_effect=_refresh)
    await probe.run(stop, interval=0.001)
    assert calls['n'] == 2


def test_build_exit_probe_none_when_unconfigured():
    '''A falsy egress_probe config disables attribution (no probe built).'''
    assert build_exit_probe(None, 'http://discord-vpn:8888') is None
    assert build_exit_probe('', None) is None


def test_build_exit_probe_selects_mullvad():
    '''egress_probe=mullvad builds a MullvadExitProbe wired to the proxy.'''
    probe = build_exit_probe('mullvad', 'http://discord-vpn:8888')
    assert isinstance(probe, MullvadExitProbe)
    assert probe.PROBE_URL == MULLVAD_JSON_URL
    assert 'mullvad' in EXIT_PROBE_TYPES


def test_build_exit_probe_unknown_type_raises():
    '''An unknown egress_probe fails loudly rather than silently disabling.'''
    with pytest.raises(DiscordBotException):
        build_exit_probe('nordvpn', None)


def test_cached_exit_attributes_none_probe():
    '''A None probe (in-process/bot path) attributes both fields to unknown.'''
    assert cached_exit_attributes(None) == (UNKNOWN_EXIT, UNKNOWN_EXIT)


@pytest.mark.asyncio
async def test_cached_exit_attributes_partial_falls_back():
    '''A missing IP field falls back to unknown while the hostname is kept.'''
    probe, _ = _probe({'mullvad_exit_ip_hostname': 'us-lax-wg-101'})
    await probe.refresh()
    assert cached_exit_attributes(probe) == ('us-lax-wg-101', UNKNOWN_EXIT)


def test_cached_exit_hostname_unknown_when_never_probed():
    '''cached_exit_hostname on a fresh probe reads unknown.'''
    probe, _ = _probe()
    assert cached_exit_hostname(probe) == UNKNOWN_EXIT


@pytest.mark.asyncio
async def test_default_session_factory_builds_client_session():
    '''The default factory yields a real aiohttp ClientSession.'''
    session = _default_session_factory()
    try:
        assert isinstance(session, aiohttp.ClientSession)
    finally:
        await session.close()


# --------------------------------------------------------------------------- #
# PoolExitIpProbe — per-exit IP attribution for the socks5 pool modes
# --------------------------------------------------------------------------- #

class _FakeUrlopenResponse:
    '''yt-dlp-response-shaped sync context manager over a JSON body.'''

    def __init__(self, body):
        self._body = body

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def read(self):
        '''Return the raw response body, as yt-dlp's Response.read does.'''
        return self._body


class _FakeExitClient:
    '''yt-dlp-client stand-in whose urlopen returns a canned body per exit.'''

    def __init__(self, body, raise_exc=None):
        self._body = body
        self.raise_exc = raise_exc
        self.calls = []
        self.instrumentation_live = []

    def urlopen(self, url):
        '''Record the probed URL, then raise or return the canned body.'''
        self.calls.append(url)
        self.instrumentation_live.append(is_instrumentation_enabled())
        if self.raise_exc is not None:
            raise self.raise_exc
        return _FakeUrlopenResponse(self._body)


def _pool_probe(bodies, raise_for=(), suppress_auto_instrumentation=True):
    '''Return (probe, clients) over a {exit_name: json_body} mapping.'''
    clients = {
        name: _FakeExitClient(body,
                              raise_exc=OSError('relay down') if name in raise_for else None)
        for name, body in bodies.items()
    }
    probe = PoolExitIpProbe(tuple(bodies), clients.__getitem__,
                            suppress_auto_instrumentation=suppress_auto_instrumentation)
    return probe, clients


@pytest.mark.asyncio
async def test_pool_probe_resolves_each_exit_through_its_own_client():
    '''Each exit is probed through the client its downloads use, not a shared one.'''
    probe, clients = _pool_probe({
        'us-dal-wg-001': '{"ip": "1.2.3.4"}',
        'us-sea-wg-001': '{"ip": "5.6.7.8"}',
    })

    await probe.refresh()

    assert probe.ip_for('us-dal-wg-001') == '1.2.3.4'
    assert probe.ip_for('us-sea-wg-001') == '5.6.7.8'
    assert clients['us-dal-wg-001'].calls == [MULLVAD_JSON_URL]


def test_pool_probe_ip_is_none_before_any_refresh():
    '''Attribution falls back to the exit name until a probe has succeeded.'''
    probe, _ = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}'})
    assert probe.ip_for('us-dal-wg-001') is None
    assert probe.ip_for('never-configured') is None


@pytest.mark.asyncio
async def test_pool_probe_one_bad_exit_does_not_block_the_others():
    '''
    A dead relay must not cost the whole pool its attribution.

    The probe runs on the same relays the downloads use, so a flapping exit is
    routine — it has to degrade to 'unknown' for that exit alone.
    '''
    probe, _ = _pool_probe({
        'us-dal-wg-001': '{"ip": "1.2.3.4"}',
        'us-sea-wg-001': '{"ip": "5.6.7.8"}',
    }, raise_for={'us-dal-wg-001'})

    await probe.refresh()

    assert probe.ip_for('us-dal-wg-001') is None
    assert probe.ip_for('us-sea-wg-001') == '5.6.7.8'


@pytest.mark.asyncio
async def test_pool_probe_reports_every_exit_to_the_result_hook():
    '''Each exit's probe reports whether it passed, so a failure is told from a recovery.'''
    probe, _ = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}', 'us-sea-wg-001': '{"ip": "5.6.7.8"}'},
                           raise_for={'us-dal-wg-001'})
    seen = []

    async def hook(exit_name, ok):
        seen.append((exit_name, ok))
    probe.set_result_hook(hook)

    await probe.refresh()

    assert seen == [('us-dal-wg-001', False), ('us-sea-wg-001', True)]


@pytest.mark.asyncio
async def test_pool_probe_a_raising_hook_does_not_stop_the_walk():
    '''A hook that fails (Redis down) is logged; the other exits are still probed.'''
    probe, _ = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}', 'us-sea-wg-001': '{"ip": "5.6.7.8"}'})

    async def hook(_exit_name, _ok):
        raise RuntimeError('redis is down')
    probe.set_result_hook(hook)

    await probe.refresh()

    assert probe.ip_for('us-sea-wg-001') == '5.6.7.8'


@pytest.mark.asyncio
async def test_pool_probe_keeps_last_known_ip_when_an_exit_starts_failing():
    '''A later failure keeps the previous answer rather than blanking it.'''
    probe, clients = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}'})
    await probe.refresh()

    clients['us-dal-wg-001'].raise_exc = OSError('relay down')
    await probe.refresh()

    assert probe.ip_for('us-dal-wg-001') == '1.2.3.4'


@pytest.mark.asyncio
async def test_pool_probe_failsafe_on_junk_payloads():
    '''A non-dict body or a blank/non-string ip never caches junk.'''
    probe, _ = _pool_probe({
        'a': '["not", "a", "dict"]',
        'b': '{"ip": "   "}',
        'c': '{"ip": 12345}',
        'd': '{}',
    })

    await probe.refresh()

    assert [probe.ip_for(name) for name in ('a', 'b', 'c', 'd')] == [None, None, None, None]


@pytest.mark.asyncio
async def test_pool_probe_run_refreshes_until_stopped(mocker):
    '''run() polls refresh on a tick and exits promptly on the stop event.'''
    probe, _ = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}'})
    stop = asyncio.Event()
    calls = {'n': 0}

    async def _refresh():
        calls['n'] += 1
        if calls['n'] == 2:
            stop.set()

    mocker.patch.object(probe, 'refresh', side_effect=_refresh)
    await probe.run(stop, interval=0.001)

    assert calls['n'] == 2


@pytest.mark.asyncio
async def test_pool_probe_run_swallows_a_refresh_error(mocker):
    '''A refresh blowing up never takes the pod's task down.'''
    probe, _ = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}'})
    stop = asyncio.Event()
    calls = {'n': 0}

    async def _boom():
        calls['n'] += 1
        stop.set()
        raise RuntimeError('probe exploded')

    mocker.patch.object(probe, 'refresh', side_effect=_boom)
    await probe.run(stop, interval=0.001)   # must not raise

    assert calls['n'] == 1


@pytest.mark.asyncio
async def test_pool_probe_request_runs_with_instrumentation_suppressed():
    '''The probe request emits no auto-instrumented client span.

    yt-dlp's client is requests-backed, so without suppression every probe
    produces a client span -- one per exit per tick -- and a relay that fails to
    connect stamps it ERROR, reporting a fault for a failure refresh() is built
    to tolerate.  Asserted at the urlopen boundary rather than by counting spans
    so it holds regardless of which instrumentations happen to be installed.'''
    probe, clients = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}'})
    await probe.refresh()
    assert clients['us-dal-wg-001'].instrumentation_live == [False]
    assert probe.ip_for('us-dal-wg-001') == '1.2.3.4'


@pytest.mark.asyncio
async def test_pool_probe_suppression_does_not_leak_past_the_request():
    '''Suppression is scoped to the probe request, so the download spans this
    attribution gets stamped onto are still instrumented afterwards.'''
    probe, _ = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}'})
    await probe.refresh()
    assert is_instrumentation_enabled() is True


@pytest.mark.asyncio
async def test_pool_probe_failing_exit_is_still_suppressed():
    '''The failing path is the one that was emitting ERROR spans, so it must be
    inside the suppression too -- not just the happy path.'''
    probe, clients = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}'},
                                 raise_for=('us-dal-wg-001',))
    await probe.refresh()
    assert clients['us-dal-wg-001'].instrumentation_live == [False]
    assert probe.ip_for('us-dal-wg-001') is None


@pytest.mark.asyncio
async def test_pool_probe_emits_when_suppression_is_turned_off():
    '''
    suppress_auto_instrumentation=False re-enables the per-probe requests span.

    The counterpart to the two assertions above, which pin the suppressed
    default. Without this one, the toggle could be accepted by the config model,
    forwarded through DownloadWorkerBase, stored on the probe and never consulted
    -- and every other test here would still pass.

    Worth having live while diagnosing a relay that cannot connect: those spans
    are stamped ERROR, which is why they were suppressed, but during an actual
    egress outage they are the per-exit record of which relay is failing.
    '''
    probe, clients = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}'},
                                 suppress_auto_instrumentation=False)

    await probe.refresh()

    assert probe.ip_for('us-dal-wg-001') == '1.2.3.4'
    assert clients['us-dal-wg-001'].instrumentation_live == [True]


@pytest.mark.asyncio
async def test_pool_probe_suppression_defaults_to_on():
    '''Omitting the argument keeps the behaviour that shipped.'''
    probe, clients = _pool_probe({'us-dal-wg-001': '{"ip": "1.2.3.4"}'})

    await probe.refresh()

    assert clients['us-dal-wg-001'].instrumentation_live == [False]
