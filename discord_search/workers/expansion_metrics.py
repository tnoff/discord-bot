'''
Background metrics collector for the `!play` input and track queues of the search pod (#1356).

Both queues are Redis-backed behind async calls and gauge callbacks are synchronous, so, as in
SearchMetrics, a poller reads them into cached values and a failed refresh keeps the last ones.

Gauges (background_job="search_expansion", queue="input"|"track"):
    search_expansion_queue_depth {state="waiting"|"leased"}  — items stored, and items a worker holds
    search_expansion_oldest_waiting_seconds                  — age of the longest-waiting item

Waiting depth and the oldest age are what show a pod that is not consuming: inputs the commands
pod posted pile up while nothing claims them. They are polled whether or not the workers run, for
that reason.
'''
import asyncio
import logging
from enum import Enum

from opentelemetry.metrics import Observation

from discord_core.utils.otel import AttributeNaming, METER_PROVIDER, create_observable_gauge
from discord_core.utils.queue_depth import HELD, WAITING, publish_queue_depth

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECONDS = 15.0
JOB_LABEL = 'search_expansion'


class ExpansionMetricNaming(Enum):
    '''Metric names the `!play` queues emit; reached by the search pod alone, so they live here.'''
    QUEUE_DEPTH = 'search_expansion_queue_depth'
    OLDEST_WAITING = 'search_expansion_oldest_waiting_seconds'


class ExpansionMetrics:
    '''Polls the input and track queues into gauge-friendly cached values.'''

    def __init__(self, input_queue, track_queue):
        '''input_queue, track_queue : SearchInputQueue / SearchTrackQueue, anything with depth() and oldest_waiting_age()'''
        self._queues = {'input': input_queue, 'track': track_queue}
        self._depths = {name: (0, 0) for name in self._queues}
        self._ages = {name: 0.0 for name in self._queues}
        create_observable_gauge(METER_PROVIDER, ExpansionMetricNaming.QUEUE_DEPTH.value,
                                self.depth_observations, '!play inputs and tracks waiting or held by a worker')
        create_observable_gauge(METER_PROVIDER, ExpansionMetricNaming.OLDEST_WAITING.value,
                                self.oldest_waiting_observations,
                                'Seconds the longest-waiting !play input or track has waited', unit='s')
        # Under the shared family too, as `search_input` and `search_track`; `leased` is `held` there.
        for name in self._queues:
            publish_queue_depth(f'search_{name}', self._states_reader(name), self._age_reader(name))

    def _states_reader(self, name: str):
        '''A reader of one queue's cached ``waiting`` and ``held`` counts.'''
        return lambda: {WAITING: self._depths[name][0], HELD: self._depths[name][1]}

    def _age_reader(self, name: str):
        '''A reader of one queue's cached oldest wait.'''
        return lambda: self._ages[name]

    @staticmethod
    def _attributes(queue: str, **extra) -> dict:
        return {AttributeNaming.BACKGROUND_JOB.value: JOB_LABEL, 'queue': queue, **extra}

    # OTEL observable-gauge callbacks — public so they can be exercised directly.
    def depth_observations(self, _options=None):
        '''Waiting and leased counts, per queue (cached).'''
        return [Observation(count, attributes=self._attributes(queue, state=state))
                for queue, (waiting, leased) in self._depths.items()
                for state, count in (('waiting', waiting), ('leased', leased))]

    def oldest_waiting_observations(self, _options=None):
        '''Age of the oldest waiting item, per queue (cached).'''
        return [Observation(age, attributes=self._attributes(queue)) for queue, age in self._ages.items()]

    async def refresh(self) -> None:
        '''Read both queues into the cached values. Raises on Redis errors; run() keeps the old values.'''
        depths = {name: await queue.depth() for name, queue in self._queues.items()}
        ages = {name: await queue.oldest_waiting_age() for name, queue in self._queues.items()}
        self._depths, self._ages = depths, ages

    async def run(self, stop_event: asyncio.Event, interval: float = DEFAULT_POLL_INTERVAL_SECONDS) -> None:
        '''Refresh on each tick until stop_event is set; the wait is bounded on it so shutdown is prompt.'''
        while not stop_event.is_set():
            try:
                await self.refresh()
            except Exception:
                logger.exception('ExpansionMetrics :: refresh failed; keeping last values')
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass
