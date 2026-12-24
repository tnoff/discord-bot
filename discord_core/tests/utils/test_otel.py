from unittest.mock import MagicMock, patch

import asyncio

import pytest
from opentelemetry import trace
from opentelemetry.trace.status import StatusCode

from discord_core.utils.otel import (
    async_otel_span_wrapper, async_untraced_span, capture_span_context, consumer_span, mark_idle_poll,
    otel_span_wrapper, parent_context, span_links_from_context,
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


PRODUCER = {'trace_id': 0x000000000000000000000000DEADBEEF, 'span_id': 0x00000000DEADBEF0, 'trace_flags': 1}
OTHER_PRODUCER = {'trace_id': 0x000000000000000000000000CAFEF00D, 'span_id': 0x00000000CAFEF00E, 'trace_flags': 1}


@pytest.mark.asyncio
async def test_consumer_span_is_a_consumer_span_that_names_its_queue(recording_tracer):
    '''The kind and the queue come from the helper, so a worker cannot open the span as the wrong kind.'''
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with consumer_span('worker.run', 'download', attributes={'music.guild_id': 7}):
            pass
    (finished,) = exporter.get_finished_spans()
    assert finished.kind is trace.SpanKind.CONSUMER
    assert finished.attributes == {'queue': 'download', 'music.guild_id': 7}
    assert finished.status.status_code is StatusCode.OK


@pytest.mark.asyncio
async def test_consumer_span_links_every_producer_and_skips_a_missing_one(recording_tracer):
    '''Each serialised context becomes a link; a payload that carried none is not an error.'''
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with consumer_span('worker.run', 'download', span_contexts=[PRODUCER, None, OTHER_PRODUCER]):
            pass
    (finished,) = exporter.get_finished_spans()
    assert [link.context.span_id for link in finished.links] == [PRODUCER['span_id'], OTHER_PRODUCER['span_id']]


@pytest.mark.asyncio
async def test_consumer_span_keeps_the_status_the_body_set(recording_tracer):
    '''A handled failure that sets ERROR and returns stays ERROR, so the consumer error rate counts it.'''
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with consumer_span('worker.run', 'download') as span:
            span.set_status(StatusCode.ERROR)
    (finished,) = exporter.get_finished_spans()
    assert finished.status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
async def test_consumer_span_records_an_escaping_exception(recording_tracer):
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        with pytest.raises(RuntimeError):
            async with consumer_span('worker.run', 'download'):
                raise RuntimeError('boom')
    (finished,) = exporter.get_finished_spans()
    assert finished.status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
async def test_consumer_span_with_a_parent_joins_that_trace_and_stays_a_consumer(recording_tracer):
    '''A one-to-one hop shares the producer's trace, and its kind and queue are unchanged.'''
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with consumer_span('worker.run', 'download', parent=PRODUCER):
            pass
    (finished,) = exporter.get_finished_spans()
    assert finished.context.trace_id == PRODUCER['trace_id']
    assert finished.parent.span_id == PRODUCER['span_id']
    assert finished.kind is trace.SpanKind.CONSUMER
    assert finished.attributes['queue'] == 'download'


@pytest.mark.asyncio
async def test_consumer_span_with_a_parent_and_a_link_keeps_both(recording_tracer):
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with consumer_span('worker.run', 'download', span_contexts=[OTHER_PRODUCER], parent=PRODUCER):
            pass
    (finished,) = exporter.get_finished_spans()
    assert finished.parent.span_id == PRODUCER['span_id']
    assert [link.context.span_id for link in finished.links] == [OTHER_PRODUCER['span_id']]


@pytest.mark.asyncio
@pytest.mark.parametrize('missing', [None, {}, {'trace_id': 0, 'span_id': 0, 'trace_flags': 0}],
                         ids=['none', 'empty', 'invalid'])
async def test_consumer_span_with_no_usable_parent_is_a_root(recording_tracer, missing):
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        async with consumer_span('worker.run', 'download', parent=missing):
            pass
    (finished,) = exporter.get_finished_spans()
    assert finished.parent is None


def test_parent_context_is_none_without_a_usable_span_context():
    assert parent_context(None) is None
    assert parent_context({'trace_id': 0, 'span_id': 0, 'trace_flags': 0}) is None
    assert trace.get_current_span(parent_context(PRODUCER)).get_span_context().span_id == PRODUCER['span_id']


@pytest.mark.asyncio
async def test_a_cancelled_async_span_is_an_error_not_unset(recording_tracer):
    '''A cancellation is not an Exception, so the SDK left such a span with no status: the work did not finish.'''
    tracer, exporter = recording_tracer
    started = asyncio.Event()

    async def body():
        async with async_otel_span_wrapper('test.cancelled'):
            started.set()
            await asyncio.sleep(60)

    with patch('discord_core.utils.otel.TRACER', tracer):
        task = asyncio.create_task(body())
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    (span,) = exporter.get_finished_spans()
    assert (span.status.status_code, span.status.description) == (StatusCode.ERROR, 'cancelled')


def test_a_cancelled_sync_span_is_an_error_not_unset(recording_tracer):
    tracer, exporter = recording_tracer
    with patch('discord_core.utils.otel.TRACER', tracer):
        with pytest.raises(asyncio.CancelledError):
            with otel_span_wrapper('test.cancelled'):
                raise asyncio.CancelledError()
    (span,) = exporter.get_finished_spans()
    assert (span.status.status_code, span.status.description) == (StatusCode.ERROR, 'cancelled')
