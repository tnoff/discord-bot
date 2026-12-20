'''Pod-level state that ``run_pod`` and the metrics objects write and that outlives a test: the pod lifecycle, the
loop-health registry and the queue-depth registry.'''
import pytest

from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE
from discord_core.utils.queue_depth import reset_queue_depth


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
