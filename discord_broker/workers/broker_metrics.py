'''
Background metrics collector for the standalone broker process.

OTEL observable-gauge callbacks are synchronous, but the broker's state lives in
Redis behind async calls (result-queue length, registry entry/bundle counts).
This poller periodically reads that state into cached values that the sync gauge
callbacks return, so a slow or unavailable Redis never blocks the metric export
path — a failed refresh just keeps the last-known values until the next tick.

Gauges (job="discord-broker"):
    (the download-result backlog is queue_depth{queue="download_result"})
    broker.entries {zone="available"|"checked_out"}            — registry entries
    broker.bundles                                             — active multi-request bundles
'''
from enum import Enum
import asyncio
import logging
from collections import Counter

from opentelemetry.metrics import Observation

from discord_core.utils.loop_health import LoopHealth
from discord_core.utils.otel import create_observable_gauge, METER_PROVIDER, AttributeNaming
from discord_core.utils.queue_depth import WAITING, HeadAges, publish_queue_depth
from discord_core.workers.poller import poll_until_stopped

from discord_core.interfaces.result_queue import DownloadResultQueue

from discord_broker.workers.broker_registry import RedisBrokerRegistry

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECONDS = 15.0

# LoopHealth registry key, which is the ``worker`` label on worker_healthy.
LOOP_BROKER_METRICS = 'broker_metrics'
# Zones always reported so a drop to zero is visible as 0, not an absent series.


class BrokerMetricNaming(Enum):
    '''
    Metric names the broker emits, and nothing else.

    Split out of utils/otel.py (2026-09-18). servers/broker_server.py imports
    from here rather than owning a slice of its own: all three broker modules
    are reached by the broker alone, so the names have one home inside the image
    that emits them.

    The queue-depth gauge carries a `result_type` label (only `download` since the search-result queue
    went with API v2, #1396), so a second queue would be a new value rather than a new name.
    '''
    # No `broker_` prefix: `job="discord-broker"` already says which pod, and a
    # pod name in a metric name is a dimension in the wrong place. broker_entries
    # and broker_bundles keep theirs because there the prefix is the CONCEPT --
    # bare `entries` and `bundles` mean nothing on their own.
    BROKER_ENTRIES = 'broker_entries'
    BROKER_BUNDLES = 'broker_bundles'
    DOWNLOAD_RESULTS_PROCESSED = 'download_results_processed'
    DOWNLOAD_RESULTS_PROCESSING = 'download_results_processing'


_KNOWN_ZONES = ('in_flight', 'available', 'checked_out')


class BrokerMetrics:
    '''Polls Redis-backed broker state into gauge-friendly cached values.'''

    def __init__(self, result_queue: DownloadResultQueue, registry: RedisBrokerRegistry):
        self._result_queue = result_queue
        self._registry = registry
        self._queue_depth = 0
        # A list of JSON results stores no queue time, so its oldest wait is how long its head has been watched.
        self._head_ages = HeadAges()
        self._oldest_wait = 0.0
        self._entries_by_zone: dict[str, int] = {}
        self._bundle_count = 0
        # One gauge with a result_type dimension, so a second queue would not need a second name.
        publish_queue_depth('download_result', lambda: {WAITING: self._queue_depth}, lambda: self._oldest_wait)
        create_observable_gauge(METER_PROVIDER, BrokerMetricNaming.BROKER_ENTRIES.value,
                                self.entry_observations,
                                'Broker registry entries by zone')
        create_observable_gauge(METER_PROVIDER, BrokerMetricNaming.BROKER_BUNDLES.value,
                                self.bundle_observations,
                                'Active multi-request bundles tracked by the broker')

    # OTEL observable-gauge callbacks — public so they can be exercised directly.
    def entry_observations(self, _options=None):
        '''Registry entry counts per zone; known zones always reported (even at 0).'''
        counts = {zone: 0 for zone in _KNOWN_ZONES}
        counts.update(self._entries_by_zone)
        return [
            Observation(count, attributes={AttributeNaming.ZONE.value: zone})
            for zone, count in counts.items()
        ]

    def bundle_observations(self, _options=None):
        '''Active multi-request bundle count.'''
        return [Observation(self._bundle_count)]

    async def refresh(self) -> None:
        '''Read current state from Redis into the cached gauge values.

        Raises on Redis errors — run() is responsible for catching and keeping
        the previous values.
        '''
        self._queue_depth = await self._result_queue.depth()
        self._oldest_wait = self._head_ages.observe_one(await self._result_queue.head())
        entries = await self._registry.all_entries()
        self._entries_by_zone = dict(Counter(e.get('zone', 'unknown') for e in entries))
        self._bundle_count = len(await self._registry.all_bundles())

    async def run(self, stop_event: asyncio.Event, interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
                  health: LoopHealth | None = None) -> None:
        '''Refresh on each tick until stop_event is set, reporting into ``health`` when the pod watches it.'''
        await poll_until_stopped(self.refresh, stop_event, interval, 'BrokerMetrics', health)
