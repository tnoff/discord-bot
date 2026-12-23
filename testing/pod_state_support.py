'''Pod-level state that ``run_pod`` and the metrics objects write and that outlives a test: the pod lifecycle, the
loop-health registry and the queue-depth registry.'''
import pytest

from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import worker_healthy_observations
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE
from discord_core.utils.queue_depth import (queue_depth_observations, queue_oldest_wait_observations,
                                            reset_queue_depth)


@pytest.fixture(autouse=True)
def clean_pod_state():
    '''All are process-wide: start each test with none, and leave none behind.'''
    POD_LIFECYCLE.reset()
    LOOP_HEALTH.reset()
    reset_queue_depth()
    yield
    POD_LIFECYCLE.reset()
    LOOP_HEALTH.reset()
    reset_queue_depth()


def queue_depth_of(queue: str, state: str = 'waiting') -> int | None:
    '''What ``queue_depth`` reports for one queue and state right now, or None when that queue is not registered.'''
    for observation in queue_depth_observations():
        if observation.attributes == {'queue': queue, 'state': state}:
            return observation.value
    return None


def oldest_wait_of(queue: str) -> float | None:
    '''What ``queue_oldest_wait_seconds`` reports for one queue right now, or None when that queue gives none.'''
    for observation in queue_oldest_wait_observations():
        if observation.attributes == {'queue': queue}:
            return observation.value
    return None


def worker_healthy_of(worker: str) -> int | None:
    '''What ``worker_healthy`` reports for one worker right now, or None when it is not registered here.'''
    for observation in worker_healthy_observations():
        if observation.attributes == {'worker': worker}:
            return observation.value
    return None
