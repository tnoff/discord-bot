'''Tests for exceptions, shared constants, seam-contract settings and otel branches.'''
import functools

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.trace.status import StatusCode

from discord_core import common
from discord_core.exceptions import (
    DatabaseUnavailable,
    InvalidSearchURL,
    MediaSearchError,
    SearchException,
    ThirdPartyException,
)
from discord_core.utils import otel
from discord_core.utils.common import SeamContractConfig, seam_contract_from_settings
from discord_core.utils.loop_health import LOOP_HEALTH


def test_search_exception_keeps_message_and_user_message():
    '''The subclasses inherit a message, a str form, and an optional user message'''
    error = ThirdPartyException('spotify down', user_message='Try later')
    assert isinstance(error, SearchException)
    assert (error.message, error.user_message, str(error)) == ('spotify down', 'Try later', 'spotify down')
    assert InvalidSearchURL('bad').user_message is None


def test_media_search_error_exposes_its_fields_and_constants():
    '''provider, reason and http_status are attributes; the message is the str form'''
    error = MediaSearchError(MediaSearchError.YOUTUBE, MediaSearchError.API_ERROR, 'boom', http_status=503)
    assert (error.provider, error.reason, error.http_status) == ('youtube', 'api_error', 503)
    assert str(error) == 'boom'
    assert MediaSearchError('spotify', MediaSearchError.MISSING_CREDENTIALS, 'x').http_status is None
    assert MediaSearchError.AUTH_ERROR == 'auth_error'


def test_database_unavailable_formats_the_detail():
    '''The detail is kept raw and prefixed in the message'''
    error = DatabaseUnavailable('pool exhausted')
    assert error.detail == 'pool exhausted'
    assert str(error) == 'database tier unavailable: pool exhausted'


def test_shared_constants_describe_the_discord_limit():
    '''The constant modules hold the documented values'''
    assert common.DISCORD_MAX_MESSAGE_LENGTH == 2000


def test_seam_contract_settings_default_when_the_block_is_absent():
    '''No settings, no general block and a null block all give the defaults'''
    for settings in (None, {}, {'general': {}}, {'general': {'seam_contract': None}}):
        config = seam_contract_from_settings(settings)
        assert (config.grace_seconds, config.interval_seconds) == (300.0, 60.0)


def test_seam_contract_settings_read_the_block_and_reject_bad_values():
    '''A present block overrides fields; a wrongly typed field fails validation'''
    config = seam_contract_from_settings({'general': {'seam_contract': {'grace_seconds': 12}}})
    assert config == SeamContractConfig(grace_seconds=12.0, interval_seconds=60.0)
    with pytest.raises(ValueError):
        seam_contract_from_settings({'general': {'seam_contract': {'grace_seconds': 'soon'}}})


def test_sync_span_wrapper_records_and_reraises_the_exception(recording_tracer, monkeypatch):
    '''A body error marks the span ERROR, records it, and propagates unchanged'''
    tracer, exporter = recording_tracer
    monkeypatch.setattr(otel, 'TRACER', tracer)
    with pytest.raises(RuntimeError, match='kaput'):
        with otel.otel_span_wrapper('sync.failure', attributes={'k': 'v'}):
            raise RuntimeError('kaput')
    span = exporter.get_finished_spans()[0]
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes['k'] == 'v'
    assert 'exception' in [event.name for event in span.events]


def test_worker_healthy_reports_every_registered_worker_under_the_worker_label():
    '''
    Absent until registered; then 1 or 0 as each loop's health says, labelled ``worker``. One callback reports
    them all: per-worker gauges with one description would publish only the first worker (the SDK drops the
    callback of an instrument it already has).
    '''
    first, second = 'small-core-modules-worker-a', 'small-core-modules-worker-b'
    assert not [o for o in otel.worker_healthy_observations() if o.attributes['worker'] in (first, second)]
    try:
        LOOP_HEALTH.register(first).record_success()
        LOOP_HEALTH.register(second, stale_after_seconds=0.0)
        seen = {o.attributes['worker']: o.value for o in otel.worker_healthy_observations()}
        assert (seen[first], seen[second]) == (1, 0)
        assert all(o.attributes.keys() == {otel.AttributeNaming.WORKER.value}
                   for o in otel.worker_healthy_observations())
    finally:
        LOOP_HEALTH.unregister(first)
        LOOP_HEALTH.unregister(second)


def test_two_workers_published_through_a_real_meter_are_both_observed(monkeypatch):
    '''The regression: with a real SDK meter, the second worker's worker_healthy must not vanish.'''
    reader = InMemoryMetricReader()
    monkeypatch.setattr(otel, 'METER_PROVIDER', MeterProvider(metric_readers=[reader]).get_meter('test'))
    names = ('real-meter-worker-a', 'real-meter-worker-b')
    try:
        for name in names:
            LOOP_HEALTH.register(name).record_success()
            otel.publish_worker_health(name, f'{name} heartbeat')
        data = reader.get_metrics_data()
        points = {}
        for resource in data.resource_metrics:
            for scope in resource.scope_metrics:
                for metric in scope.metrics:
                    # heartbeat is one metric per description, so the same name can appear more than once
                    points.setdefault(metric.name, set()).update(
                        point.attributes.get('worker') or point.attributes.get('background_job')
                        for point in metric.data.data_points)
        assert set(names) <= points['worker_healthy']
        assert set(names) <= points['heartbeat']
    finally:
        for name in names:
            LOOP_HEALTH.unregister(name)


def test_server_up_observations_label_the_server():
    assert [(o.value, o.attributes) for o in otel.server_up_observations('s', True)] == [(1, {'server': 's'})]
    assert otel.server_up_observations('s', False)[0].value == 0


def test_publish_worker_health_creates_the_legacy_and_the_new_gauge(monkeypatch):
    '''One call per worker, so no call site can publish one name and forget the other.'''
    created = []
    monkeypatch.setattr(otel, 'create_observable_gauge', lambda _meter, name, callback, description:
                        created.append((name, getattr(callback, 'args', None), description)))
    otel.publish_worker_health('w', 'W heartbeat')
    # heartbeat is one gauge per worker, bound to it; worker_healthy is the one shared callback
    assert [(name, args) for name, args, _ in created] == [('heartbeat', ('w',)), ('worker_healthy', None)]
    assert created[1][1] is None
    assert created[0][2] == 'W heartbeat'
    created.clear()
    otel.publish_worker_health('w')
    assert created[0][2] == 'w worker heartbeat'


def test_loop_heartbeat_observations_report_registered_loops_only():
    '''An unregistered loop emits nothing; a registered one emits 1 with its job name'''
    name = 'small-core-modules-heartbeat'
    assert not otel.loop_heartbeat_observations(name)
    try:
        LOOP_HEALTH.register(name).record_success()
        observations = otel.loop_heartbeat_observations(name)
        assert len(observations) == 1
        assert observations[0].value == 1
        assert observations[0].attributes == {otel.AttributeNaming.BACKGROUND_JOB.value: name}
        bound = functools.partial(otel.loop_heartbeat_observations, name)
        assert bound()[0].value == 1
    finally:
        LOOP_HEALTH.unregister(name)
