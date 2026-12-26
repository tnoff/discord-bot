'''
The standardised metric names, pinned where renaming them would go unnoticed.

These are not tests of the emitting code -- the health server and broker tests
next door cover that. They are tests of the SCHEME: that dimensions stay labels
rather than drifting back into metric names, and that the collapsed pairs really
do share one name. A rename that undoes this would otherwise fail nothing, since
every consumer of these strings lives in another repository.
'''
import pytest

from discord_core.utils.otel import AttributeNaming, MetricNaming

from discord_gateway.utils.bot_metrics import BotMetricNaming
from discord_broker.workers.broker_metrics import BrokerMetricNaming

# The scheme applies to every metric this project emits, and they no longer live
# in one enum: names only one image emits moved to that image's module, so a
# check that read MetricNaming alone would stop seeing most of them. Gathering
# all three is what keeps these assertions about the SCHEME rather than about
# one file.
ALL_NAMING = (MetricNaming, BotMetricNaming, BrokerMetricNaming)
ALL_NAMES = {m.value for enum in ALL_NAMING for m in enum}


def test_no_metric_name_uses_dots():
    '''
    Dots are a second spelling of the same series.

    OTLP normalises `broker.entries` to `broker_entries` on the way into Mimir,
    so a dotted source name only ever existed in the emitting code -- and made
    `broker.entries` and `download_queue_depth` look like different conventions
    when they were the same one written two ways.
    '''
    dotted = sorted(n for n in ALL_NAMES if '.' in n)
    assert not dotted, f'metric names containing dots: {dotted}'


def test_no_gauge_is_named_count():
    '''
    `_count` is reserved by Prometheus for the count half of a histogram.

    `download_failure_count` was a GAUGE of the current failure queue, so the
    suffix promised a monotonic counter and delivered a level.
    '''
    counted = sorted(n for n in ALL_NAMES if n.endswith('_count'))
    assert not counted, f'gauges named like counters: {counted}'


@pytest.mark.parametrize('name', ['cache_filesystem_max_bytes',
                                  'cache_filesystem_used_bytes'])
def test_units_are_in_the_name_where_they_are_not_obvious(name):
    '''A bare `cache_filesystem_max` does not say what it counts.'''
    assert name in ALL_NAMES


def test_the_queue_worker_gauges_are_gone():
    '''
    The downloader and the search pod report their queues on `queue_depth` and `queue_oldest_wait_seconds`; the
    per-pod `queue_worker_*` gauges duplicated them (and the backoff window is logged, not exported). Asserting
    the absence is what stops them growing back.
    '''
    for gone in ('queue_worker_depth', 'queue_worker_backoff_seconds', 'queue_worker_failures',
                 'download_queue_depth', 'search_queue_depth',
                 'download_youtube_backoff_seconds', 'search_youtube_backoff_seconds',
                 'download_failure_count', 'search_failure_count'):
        assert gone not in ALL_NAMES, f'{gone} came back'
