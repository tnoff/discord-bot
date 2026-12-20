'''
The one family of queue-depth gauges: ``queue_depth{queue, state}`` and ``queue_oldest_wait_seconds{queue}``.

Every queue a pod holds work in reports through here, so a backlog is the same query whichever queue it is
in and whichever pod holds it. ``state`` is ``waiting`` (stored, nothing has taken it) or ``held`` (taken, not
finished); a queue reports the states it has. ``queue_oldest_wait_seconds`` is the age of the longest-waiting
item, for the queues that can say.

Two instruments for the whole process, whose callbacks walk the registered queues, and not one gauge per queue.
The SDK treats an instrument with the same name, unit and description as the one that exists and drops the
new callback, so per-queue gauges would publish only the first queue to register (the same trap
``worker_healthy`` avoids). A queue that is not registered in a process leaves no series, so absence means
"not held here".
'''
from collections.abc import Callable, Mapping
from enum import Enum

from opentelemetry.metrics import Observation

from discord_core.utils.otel import AttributeNaming, METER_PROVIDER, MetricNaming, create_observable_gauge

# Not in the shared MetricNaming enum: one image reports an age today, and a name there that fewer than two
# images emit rebuilds every image to ship a string one of them uses (tests/checks/test_metric_ownership.py).


class QueueDepthMetricNaming(Enum):
    '''The one name of this family that is not in the shared enum.'''
    OLDEST_WAIT_SECONDS = 'queue_oldest_wait_seconds'


WAITING = 'waiting'
HELD = 'held'

_DEPTHS: dict[str, Callable[[], Mapping[str, int]]] = {}
_OLDEST: dict[str, Callable[[], float]] = {}


def publish_queue_depth(queue: str, states: Callable[[], Mapping[str, int]],
                        oldest_wait_seconds: Callable[[], float] | None = None) -> None:
    '''
    Report ``queue`` through the shared gauges.

    ``states`` returns the count in each state, ``{'waiting': 3, 'held': 1}``; it is read at every export, so it
    must be a cached read and never wait on Redis. ``oldest_wait_seconds`` is given by a queue that knows its
    longest wait. Registering a queue again replaces its readers.
    '''
    _DEPTHS[queue] = states
    if oldest_wait_seconds is not None:
        _OLDEST[queue] = oldest_wait_seconds
    create_observable_gauge(METER_PROVIDER, MetricNaming.QUEUE_DEPTH.value, queue_depth_observations,
                            'Items in a queue, by queue and state: waiting (untaken) or held (taken, not finished)')
    create_observable_gauge(METER_PROVIDER, QueueDepthMetricNaming.OLDEST_WAIT_SECONDS.value,
                            queue_oldest_wait_observations,
                            'Seconds the longest-waiting item in a queue has waited', unit='s')


def queue_depth_observations(_options=None):
    '''``queue_depth`` callback: every state of every registered queue.'''
    return [Observation(count, attributes={AttributeNaming.QUEUE.value: queue, AttributeNaming.STATE.value: state})
            for queue, states in _DEPTHS.items() for state, count in states().items()]


def queue_oldest_wait_observations(_options=None):
    '''``queue_oldest_wait_seconds`` callback: every registered queue that reports a wait.'''
    return [Observation(seconds(), attributes={AttributeNaming.QUEUE.value: queue})
            for queue, seconds in _OLDEST.items()]


def reset_queue_depth() -> None:
    '''Forget every registered queue. For tests, which build queue metrics objects the process outlives.'''
    _DEPTHS.clear()
    _OLDEST.clear()
