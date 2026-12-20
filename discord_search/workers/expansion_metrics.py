'''
Background metrics collector for the `!play` input and track queues of the search pod (#1356).

Both queues are Redis-backed behind async calls and gauge callbacks are synchronous, so, as in
SearchMetrics, a poller reads them into cached values and a failed refresh keeps the last ones.

Reported on the shared family (queue="search_input"|"search_track"):
    queue_depth {state="waiting"|"held"}  — items stored, and items a worker holds
    queue_oldest_wait_seconds             — age of the longest-waiting item

Waiting depth and the oldest age are what show a pod that is not consuming: inputs the commands
pod posted pile up while nothing claims them. They are polled whether or not the workers run, for
that reason.
'''
import asyncio
import logging

from discord_core.utils.queue_depth import HELD, WAITING, publish_queue_depth

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECONDS = 15.0


class ExpansionMetrics:
    '''Polls the input and track queues into cached values the shared gauges read.'''

    def __init__(self, input_queue, track_queue):
        '''input_queue, track_queue : SearchInputQueue / SearchTrackQueue, anything with depth() and oldest_waiting_age()'''
        self._queues = {'input': input_queue, 'track': track_queue}
        self._depths = {name: (0, 0) for name in self._queues}
        self._ages = {name: 0.0 for name in self._queues}
        for name in self._queues:
            publish_queue_depth(f'search_{name}', self._states_reader(name), self._age_reader(name))

    def _states_reader(self, name: str):
        '''A reader of one queue's cached ``waiting`` and ``held`` counts.'''
        return lambda: {WAITING: self._depths[name][0], HELD: self._depths[name][1]}

    def _age_reader(self, name: str):
        '''A reader of one queue's cached oldest wait.'''
        return lambda: self._ages[name]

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
