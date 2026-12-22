'''
Shared health endpoint for the Redis-backed subprocesses (dispatcher, broker,
downloader, search, commands).

Both probes ask Redis, and housing them in one class means the pods cannot drift apart, and
neither DispatchHealthServer nor BrokerHealthServer carries a duplicate copy
(pylint's duplicate-code check compares those modules pairwise).  Kept apart from
health_server.py so it stays free of the sqlalchemy import the slim dispatcher
and broker images don't want on the health path.
'''
import asyncio

from discord_core.clients.redis_client import RedisManager
from discord_core.servers.health_server_base import HealthServerBase

# Shorter than the kubelet's one-second probe timeout, so a check against a Redis that is not answering
# returns 503 on its own instead of holding the connection until the probe gives up.
READINESS_PING_TIMEOUT_SECONDS = 0.8


class RedisPingHealthServer(HealthServerBase):
    '''
    Lightweight HTTP health endpoint for the pods that keep their work in Redis.

    Both probes ask Redis, the same way the db pod's both ask its database: a pod that cannot reach the
    store it works from is not healthy, and "alive" should not say otherwise. The PING is bounded to
    READINESS_PING_TIMEOUT_SECONDS (under the kubelet's one-second probe timeout), so a Redis that is not
    answering returns 503 on its own rather than holding the connection until the probe gives up; a ping
    against a Service with no ready endpoints hangs rather than refuses, so the bound is what keeps a down
    Redis from looking like a slow one.

    ``/health`` (liveness) fails while Redis does not answer, and ``/ready``, ``/readyz`` and ``/readiness``
    (readiness) fail the same way and also while the pod is not RUNNING or a server it fronts is not bound.
    Readiness takes the pod out of its Service at once; liveness restarts it only after the probe's own
    failure threshold, so the kubelet settings on liveness are what decide how long a Redis outage is
    ridden out (on 2026-10-28 a six-minute outage restarted the dispatcher, broker, downloader and search
    pods under a 90 second threshold, which is the reason to keep it slower than a reschedule).
    Every probe is counted on pod_ready_check, by outcome and by probe.
    '''

    # bandit B104: '0.0.0.0' default is intentional — health endpoint must be reachable from outside the container; override via MonitoringHealthServerConfig.bind_address
    def __init__(self, redis_manager: RedisManager, port: int = 8080,
                 bind_address: str = '0.0.0.0', pod: str | None = None):  # nosec B104
        super().__init__(port=port, bind_address=bind_address, pod=pod)
        self.redis_manager = redis_manager

    async def _check(self):
        try:
            await asyncio.wait_for(self.redis_manager.client.ping(), timeout=READINESS_PING_TIMEOUT_SECONDS)
            return True, {}
        except Exception:
            return False, {'redis': 'unavailable'}
