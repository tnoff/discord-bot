import time as real_time
from types import SimpleNamespace

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from discord_core.utils.dispatch_queue import RedisDispatchQueue


@pytest.fixture
def dispatch_queue(request):
    '''RedisDispatchQueue wired to the shared fakeredis client.'''
    redis = request.getfixturevalue('redis_client')
    return RedisDispatchQueue(redis, shard_id=0, pod_id='test-pod')


@pytest.fixture
def recording_tracer():
    '''
    A (tracer, exporter) pair backed by a real SDK provider.

    The suite runs with no global tracer provider, so spans are non-recording
    and drop their status entirely.  Span *status* assertions need a real
    provider, and this builds a throwaway one rather than touching global
    state (set_tracer_provider is one-shot per process).
    '''
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider.get_tracer('test'), exporter


#: The three profiler threads sleep `interval_seconds` between samples and `stop()` joins them, so a test that
#: leaves the interval at its default (15 to 60s) waits out the join's 5s timeout every time it stops one.
_PROFILER_MODULES = ('discord_core.utils.memory_profiler', 'discord_core.utils.gc_census',
                     'discord_core.utils.process_metrics')
_PROFILER_TICK_SECONDS = 0.02


@pytest.fixture(autouse=True)
def prompt_profiler_threads(mocker):
    '''
    Cap the profiler loops' sleep, so `stop()` returns at the next tick instead of after a full interval.

    Only the profiler modules see the shim: it replaces the `time` name inside each of them, leaving the real `time`
    module (and the tests' own `time.sleep`) alone. A test that patches `time.sleep` itself still wins.
    '''
    def _tick(seconds):
        real_time.sleep(min(seconds, _PROFILER_TICK_SECONDS))

    shim = SimpleNamespace(**{name: getattr(real_time, name) for name in dir(real_time) if not name.startswith('_')})
    shim.sleep = _tick
    for module in _PROFILER_MODULES:
        mocker.patch(f'{module}.time', shim)
