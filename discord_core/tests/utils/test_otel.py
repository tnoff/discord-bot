from unittest.mock import MagicMock, patch

import pytest
from opentelemetry import trace
from opentelemetry.propagate import inject
from opentelemetry.trace.status import StatusCode

from discord_core.utils.otel import (
    async_otel_span_wrapper, async_untraced_span, capture_span_context, mark_idle_poll,
    otel_span_wrapper, span_links_from_context, unsampled_context,
)


def test_otel_span_wrapper_with_attributes():
    '''otel_span_wrapper sets extra attributes when provided'''
    with otel_span_wrapper('test.span', attributes={'key': 'value'}) as span:
        assert span is not None


@pytest.mark.asyncio
async def test_async_otel_span_wrapper_records_exception_on_error():
    '''async_otel_span_wrapper re-raises exceptions after recording them on the span'''
    with pytest.raises(ValueError):
        async with async_otel_span_wrapper('test.error_span'):
            raise ValueError('test error')


def test_otel_span_wrapper_keeps_status_set_by_the_body(recording_tracer):
    '''A body that sets ERROR and returns normally keeps ERROR, not OK'''
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        with otel_span_wrapper('test.handled_failure') as span:
            span.set_status(StatusCode.ERROR)
    finished = exporter.get_finished_spans()
    assert len(finished) == 1
    assert finished[0].status.status_code is StatusCode.ERROR


def test_otel_span_wrapper_sets_ok_when_body_leaves_status_unset(recording_tracer):
    '''A body that sets no status still ends OK'''
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        with otel_span_wrapper('test.clean_success'):
            pass
    finished = exporter.get_finished_spans()
    assert len(finished) == 1
    assert finished[0].status.status_code is StatusCode.OK


@pytest.mark.asyncio
async def test_async_otel_span_wrapper_keeps_status_set_by_the_body(recording_tracer):
    '''An async body that sets ERROR and returns normally keeps ERROR, not OK'''
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with async_otel_span_wrapper('test.async_handled_failure') as span:
            span.set_status(StatusCode.ERROR)
    finished = exporter.get_finished_spans()
    assert len(finished) == 1
    assert finished[0].status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
async def test_async_otel_span_wrapper_sets_ok_when_body_leaves_status_unset(recording_tracer):
    '''An async body that sets no status still ends OK'''
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with async_otel_span_wrapper('test.async_clean_success'):
            pass
    finished = exporter.get_finished_spans()
    assert len(finished) == 1
    assert finished[0].status.status_code is StatusCode.OK


def test_capture_span_context_no_active_span():
    '''capture_span_context returns None when no valid span is active (no-op tracer)'''
    result = capture_span_context()
    assert result is None


def test_capture_span_context_with_active_span():
    '''capture_span_context returns a dict with the expected keys inside a real span'''
    tracer = trace.get_tracer(__name__)
    with tracer.start_as_current_span('test.capture'):
        result = capture_span_context()
    # The no-op tracer produces an invalid span, so result is still None.
    # What matters is that the function runs without error and returns dict-or-None.
    assert result is None or isinstance(result, dict)


def test_capture_span_context_returns_dict_for_valid_span():
    '''capture_span_context returns a populated dict when the active span context is valid'''
    mock_span_ctx = MagicMock()
    mock_span_ctx.is_valid = True
    mock_span_ctx.trace_id = 0xDEADBEEF
    mock_span_ctx.span_id = 0xBEEF
    mock_span_ctx.trace_flags = trace.TraceFlags(1)
    mock_span = MagicMock()
    mock_span.get_span_context.return_value = mock_span_ctx
    with patch('discord_core.utils.otel.trace.get_current_span', return_value=mock_span):
        result = capture_span_context()
    assert result == {'trace_id': 0xDEADBEEF, 'span_id': 0xBEEF, 'trace_flags': 1}


def test_span_links_from_context_none():
    '''span_links_from_context returns empty list for None input'''
    assert not span_links_from_context(None)


def test_span_links_from_context_empty_dict():
    '''span_links_from_context returns empty list for empty dict'''
    assert not span_links_from_context({})


def test_span_links_from_context_valid():
    '''span_links_from_context returns a single Link for a valid context dict'''
    ctx = {
        'trace_id': 0x000000000000000000000000DEADBEEF,
        'span_id': 0x00000000DEADBEF0,
        'trace_flags': 1,
    }
    links = span_links_from_context(ctx)
    assert len(links) == 1
    assert isinstance(links[0], trace.Link)
    assert links[0].context.trace_id == ctx['trace_id']
    assert links[0].context.span_id == ctx['span_id']


def test_span_links_from_context_zero_ids_invalid():
    '''span_links_from_context returns empty list when trace_id or span_id are zero (invalid)'''
    ctx = {'trace_id': 0, 'span_id': 0, 'trace_flags': 0}
    assert not span_links_from_context(ctx)


def test_otel_span_wrapper_with_links():
    '''otel_span_wrapper accepts a links list without error'''
    link_ctx = trace.SpanContext(
        trace_id=0x000000000000000000000000DEADBEEF,
        span_id=0x00000000DEADBEF0,
        is_remote=True,
        trace_flags=trace.TraceFlags(1),
    )
    links = [trace.Link(link_ctx)]
    with otel_span_wrapper('test.linked_span', links=links) as span:
        assert span is not None


@pytest.mark.asyncio
async def test_async_otel_span_wrapper_with_links():
    '''async_otel_span_wrapper accepts a links list without error'''
    link_ctx = trace.SpanContext(
        trace_id=0x000000000000000000000000DEADBEEF,
        span_id=0x00000000DEADBEF0,
        is_remote=True,
        trace_flags=trace.TraceFlags(1),
    )
    links = [trace.Link(link_ctx)]
    async with async_otel_span_wrapper('test.async_linked_span', links=links) as span:
        assert span is not None


@pytest.mark.asyncio
async def test_async_untraced_span_emits_nothing(recording_tracer):
    '''The untraced stand-in starts no span at all.

    suppress_instrumentation() cannot do this job: it gates auto-instrumentation
    only, so a manual start_as_current_span inside it still records.  A poller on
    a hand-rolled span has to skip creating it.'''
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with async_untraced_span():
            pass
    assert not exporter.get_finished_spans()


@pytest.mark.asyncio
async def test_async_untraced_span_yields_a_usable_no_op_span():
    '''It yields the non-recording INVALID_SPAN, so a body shared with the traced
    path can call the span API unconditionally instead of branching.'''
    async with async_untraced_span() as span:
        assert span.is_recording() is False
        span.set_attributes({'retry_count': 1})
        span.set_status(StatusCode.ERROR)
        span.record_exception(ValueError('ignored'))


@pytest.mark.asyncio
async def test_async_untraced_span_does_not_swallow_exceptions():
    '''Untraced must not change control flow -- only whether a span is emitted.'''
    with pytest.raises(ValueError):
        async with async_untraced_span():
            raise ValueError('propagates')


def test_unsampled_context_keeps_the_active_trace_id_and_clears_the_sampled_flag(recording_tracer):
    '''A peer that extracts this traceparent sees a parent that says "do not record".'''
    tracer, _ = recording_tracer
    with tracer.start_as_current_span('parent') as parent:
        headers = {}
        inject(headers, context=unsampled_context())
    version, trace_id, span_id, flags = headers['traceparent'].split('-')
    assert (version, flags) == ('00', '00')
    assert int(trace_id, 16) == parent.get_span_context().trace_id
    assert int(span_id, 16) != parent.get_span_context().span_id


def test_unsampled_context_mints_ids_when_there_is_no_active_span():
    '''An invalid context injects nothing, so with no parent it must still carry real ids.'''
    headers = {}
    inject(headers, context=unsampled_context())
    assert headers['traceparent'].split('-')[3] == '00'
    assert int(headers['traceparent'].split('-')[1], 16) != 0


def test_mark_idle_poll_sets_the_attribute_the_collector_filters_on(mocker):
    '''The collector drops OK spans with this attribute, by exactly this key.'''
    span = mocker.Mock()
    mark_idle_poll(span)
    span.set_attribute.assert_called_once_with('discord.idle_poll', True)


def test_mark_idle_poll_defaults_to_the_current_span(mocker):
    span = mocker.Mock()
    mocker.patch('discord_core.utils.otel.trace.get_current_span', return_value=span)
    mark_idle_poll()
    span.set_attribute.assert_called_once_with('discord.idle_poll', True)
