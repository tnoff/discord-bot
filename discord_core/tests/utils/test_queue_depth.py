'''Tests for the shared queue_depth / queue_oldest_wait_seconds gauges.'''
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from discord_core.utils import otel, queue_depth


@pytest.fixture(autouse=True)
def _clean_registry():
    '''The registry is process-wide: start and leave it empty.'''
    queue_depth.reset_queue_depth()
    yield
    queue_depth.reset_queue_depth()


def _points(reader, metric_name):
    '''{attributes tuple: value} for one metric read through the SDK.'''
    data = reader.get_metrics_data()
    return {tuple(sorted(point.attributes.items())): point.value
            for resource in data.resource_metrics for scope in resource.scope_metrics
            for metric in scope.metrics if metric.name == metric_name
            for point in metric.data.data_points}


def test_every_state_of_every_registered_queue_is_observed():
    '''One callback walks all queues, each state a series of its own.'''
    queue_depth.publish_queue_depth('queue-a', lambda: {'waiting': 3, 'held': 1})
    queue_depth.publish_queue_depth('queue-b', lambda: {'waiting': 0})
    observed = {(o.attributes['queue'], o.attributes['state']): o.value
                for o in queue_depth.queue_depth_observations()}
    assert observed == {('queue-a', 'waiting'): 3, ('queue-a', 'held'): 1, ('queue-b', 'waiting'): 0}


def test_the_oldest_wait_is_reported_only_for_queues_that_give_one():
    '''A queue with no age leaves no queue_oldest_wait_seconds series.'''
    queue_depth.publish_queue_depth('queue-a', lambda: {'waiting': 1}, lambda: 12.5)
    queue_depth.publish_queue_depth('queue-b', lambda: {'waiting': 1})
    assert [(o.attributes, o.value) for o in queue_depth.queue_oldest_wait_observations()] == [
        ({'queue': 'queue-a'}, 12.5)]


def test_registering_a_queue_again_replaces_its_readers():
    '''A restarted metrics object takes over its queue rather than doubling it.'''
    queue_depth.publish_queue_depth('queue-a', lambda: {'waiting': 1})
    queue_depth.publish_queue_depth('queue-a', lambda: {'waiting': 9})
    assert [o.value for o in queue_depth.queue_depth_observations()] == [9]


def test_two_queues_are_both_published_through_a_real_meter(monkeypatch):
    '''The regression worker_healthy had: the second queue must not vanish into the first one's instrument.'''
    reader = InMemoryMetricReader()
    monkeypatch.setattr(otel, 'METER_PROVIDER', MeterProvider(metric_readers=[reader]).get_meter('test'))
    monkeypatch.setattr(queue_depth, 'METER_PROVIDER', otel.METER_PROVIDER)
    queue_depth.publish_queue_depth('queue-a', lambda: {'waiting': 2}, lambda: 4.0)
    queue_depth.publish_queue_depth('queue-b', lambda: {'waiting': 5, 'held': 1})
    depth = _points(reader, 'queue_depth')
    assert depth == {(('queue', 'queue-a'), ('state', 'waiting')): 2,
                     (('queue', 'queue-b'), ('state', 'held')): 1,
                     (('queue', 'queue-b'), ('state', 'waiting')): 5}
    assert _points(reader, 'queue_oldest_wait_seconds') == {(('queue', 'queue-a'),): 4.0}
