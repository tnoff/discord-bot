import pytest

from discord_core.utils.pod_lifecycle import POD_LIFECYCLE


@pytest.fixture(autouse=True)
def reset_pod_lifecycle():
    '''Put the process-global pod lifecycle back to STARTING and unnamed between tests.

    Same reason as the root conftest's LOOP_HEALTH reset: a test that drove the pod to DRAINING would
    otherwise leave every later health probe in the process reporting not-ready. It lives in core's own
    tests, not the root conftest, because the root conftest is loaded by every pod's tests, which run
    against the pinned core release and so cannot import this module until their pins are bumped.
    '''
    POD_LIFECYCLE.reset()
    yield
    POD_LIFECYCLE.reset()
