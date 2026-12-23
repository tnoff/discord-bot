'''
Shared pytest fixtures.

The database tests run on SQLite: `fake_db_dsn` hands each test a fresh file, and
`fake_engine` (testing/helpers.py) builds the engine over it through the same
`setup_db` the db pod uses. Nothing here starts or needs a database server.
'''

import re
import signal

import fakeredis.aioredis
import pytest
from opentelemetry.trace import SpanKind
from otel_contract.capture import Recorder

from discord_core.clients.http_client_base import SEAM_CLIENTS, HttpClientMixin
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE

from testing.helpers import fake_context #pylint:disable=unused-import,wrong-import-position
# The hooks live there so that a unit test can reach them: they run after coverage has stopped, in a pod's own run.
from testing.telemetry_strict import pytest_sessionfinish, pytest_terminal_summary  # pylint: disable=unused-import


@pytest.fixture(scope="function")
def fake_db_dsn(tmp_path) -> str:
    '''The configured-form DSN of a fresh SQLite test database.'''
    return f'sqlite:///{tmp_path / "test.db"}'


# protocol=2 forces RESP2 on every FakeRedis in the test suite (here and in test
# files that construct one directly). fakeredis 2.36.0 + redis-py 8.0.0 returns
# RESP3 wire shape from stream commands but never decodes the bytes — the new
# parse_xread_resp3_to_resp2_legacy -> pairs_to_dict path runs with
# decode_keys=False and ignores decode_responses=True, so XREADGROUP/XINFO GROUPS
# leak b'...' through. Drop protocol=2 (and grep the suite) once fakeredis ships
# a fix; upstream tracking issue is cunla/fakeredis-py#488, and the
# XREADGROUP-specific symptom isn't filed yet — open a focused repro when
# removing this workaround.
@pytest.fixture
def redis_client():
    '''Return a FakeRedis instance with decode_responses=True.'''
    return fakeredis.aioredis.FakeRedis(decode_responses=True, protocol=2)


@pytest.fixture(autouse=True)
def reset_loop_health():
    '''Clear the process-global loop-health registry between tests.

    LOOP_HEALTH is per-process state, which is exactly right in production (one
    registry per pod) but leaks across tests in a single pytest process: a loop
    registered by one test would otherwise still be there for the next one,
    adding a `loops` key to health payloads and failing probes for loops that
    test never started.
    '''
    LOOP_HEALTH.reset()
    yield
    LOOP_HEALTH.reset()


@pytest.fixture(autouse=True)
def reset_pod_lifecycle():
    '''Put the process-global pod lifecycle back to STARTING and unnamed between tests.

    Same reason as LOOP_HEALTH above: a pod's main loop run by one test ends at STOPPED, which would leave
    every later health probe in the process reporting not-ready. The gauges it registers when a pod names
    itself are real, so the telemetry plugin sees them; they are bound to this one process-wide object, so
    registering them again after a reset changes nothing. (Core's own tests have their own copy, since
    they run against this checkout rather than the pinned release.)
    '''
    POD_LIFECYCLE.reset()
    yield
    POD_LIFECYCLE.reset()


@pytest.fixture(autouse=True)
def reset_seam_clients():
    '''Clear the process-global seam-client registry between tests.

    Same shape as LOOP_HEALTH above, and newly load-bearing: clients now enrol
    themselves the moment they are given a seam contract config, so without this
    a client built by one test is still enrolled for the next, and a later
    start_seam_checks() walks every client the suite has ever constructed.
    '''
    SEAM_CLIENTS.reset()
    yield
    SEAM_CLIENTS.reset()


@pytest.fixture(autouse=True)
def request_spans(request, monkeypatch):
    '''Run every pod's (and the integration suites') tests with route-named client spans on.

    Each pod's `main` calls enable_request_spans() before it builds a client, so a client in a running pod
    always has them; testing it with them off would test a shape no pod emits, and its manifest would
    document it. Core's own tests exercise both settings and choose per test.
    '''
    if 'discord_core' not in request.path.parts:
        monkeypatch.setattr(HttpClientMixin, 'TRACE_REQUESTS', True)


SERVING_ONLY_PODS = ('discord_broker', 'discord_dispatcher')
ROUTE_SPAN = re.compile(r'^(GET|POST|PUT|PATCH|DELETE) /')


@pytest.fixture(autouse=True)
def peer_client_spans_belong_to_the_peer(request, monkeypatch):
    '''Keep the calls a serving-only pod's tests make to its own routes out of its telemetry manifest.

    These pods' tests drive their routes through the real client, which opens a route-named CLIENT span
    beside the pod's SERVER span. In production the caller is another pod and the span is in that pod's
    manifest, so recording it here would document a kind the pod never emits.
    '''
    if not any(pod in request.path.parts for pod in SERVING_ONLY_PODS):
        return
    record_span = Recorder.record_span

    def skip_peer_client_spans(self, span):
        if span.kind == SpanKind.CLIENT and ROUTE_SPAN.match(span.name):
            return
        record_span(self, span)

    monkeypatch.setattr(Recorder, 'record_span', skip_peer_client_spans)


@pytest.fixture(name='quiet_pod_lifecycle')
def quiet_pod_lifecycle_fixture(mocker):
    '''For a test that runs a pod through `run_pod`: the pod names itself on the lifecycle, which registers a gauge,
    so keep the real meter, the worker-health gauge and the seam probes out of it, and start from STARTING.'''
    mocker.patch('discord_core.utils.pod_lifecycle.create_observable_gauge')
    mocker.patch('discord_core.cli._lib.pod_runner.publish_worker_health')
    mocker.patch('discord_core.cli._lib.pod_runner.start_seam_checks')
    POD_LIFECYCLE.reset()


@pytest.fixture(name='sigterm')
def sigterm_fixture(mocker):
    '''Capture the shutdown signal handlers instead of installing them; returns a function that delivers SIGTERM.'''
    handlers = {}
    mocker.patch('discord_core.cli._lib.common.signal.signal', side_effect=handlers.__setitem__)
    return lambda: handlers[signal.SIGTERM](signal.SIGTERM, None)
