'''Pod-level state that ``run_pod`` writes and that outlives a test: the pod lifecycle and the loop-health registry.'''
import pytest

from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE


@pytest.fixture(autouse=True)
def clean_pod_state():
    '''Both are process-wide: start each test with neither, and leave neither behind.'''
    POD_LIFECYCLE.reset()
    LOOP_HEALTH.reset()
    yield
    POD_LIFECYCLE.reset()
    LOOP_HEALTH.reset()
