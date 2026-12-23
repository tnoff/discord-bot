'''No span leaves a pod with its status UNSET (utils/span_status.py).'''
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from discord_core.utils.span_status import FillSpanStatus


def _tracer():
    '''A real provider with the processor registered the way the pod registers it, ahead of the exporter.'''
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(FillSpanStatus())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider.get_tracer('test'), exporter


def test_a_span_nobody_gave_a_status_ends_ok():
    '''What an instrumentation library does for a success: the SQL and Redis spans are like this.'''
    tracer, exporter = _tracer()
    with tracer.start_as_current_span('SELECT /data/discord.db', kind=SpanKind.CLIENT):
        pass
    (span,) = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.OK


def test_a_span_that_set_error_stays_error_with_its_description():
    tracer, exporter = _tracer()
    with tracer.start_as_current_span('work') as span:
        span.set_status(StatusCode.ERROR, 'store down')
    (finished,) = exporter.get_finished_spans()
    assert (finished.status.status_code, finished.status.description) == (StatusCode.ERROR, 'store down')


def test_a_span_that_set_ok_stays_ok():
    tracer, exporter = _tracer()
    with tracer.start_as_current_span('work') as span:
        span.set_status(StatusCode.OK)
    (finished,) = exporter.get_finished_spans()
    assert finished.status.status_code is StatusCode.OK


def test_an_exception_through_the_span_is_the_sdks_error_and_is_not_overwritten():
    tracer, exporter = _tracer()
    try:
        with tracer.start_as_current_span('work'):
            raise ValueError('boom')
    except ValueError:
        pass
    (finished,) = exporter.get_finished_spans()
    assert finished.status.status_code is StatusCode.ERROR


def test_a_span_ended_by_hand_is_filled_too():
    '''start_span + end, the way a library that does not use the context manager ends one.'''
    tracer, exporter = _tracer()
    tracer.start_span('connect', kind=SpanKind.CLIENT).end()
    (span,) = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.OK
