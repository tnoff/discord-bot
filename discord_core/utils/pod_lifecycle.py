'''
One lifecycle state per pod: STARTING -> RUNNING -> DRAINING -> CLOSING -> STOPPED.

Every pod used to track its own way of being "on the way out": a ``stop_event`` in the worker pods,
broker, commands and db, ``ShutdownState.triggered`` in the gateway, ``MessageDispatcher._shutdown``,
per-job flags. What each pod does at each step stays its own business (the downloader finishes its
current item, a producer is cancelled at once, gateway intents are re-delivered by lease). What this
holds is the one thing they share, the order, so it can be read, exported and enforced in one place:

- ``STARTING``: bringing up what the pod needs (Redis, the startup sweeps, the seam checks) before it
  serves. A pod stuck here shows in the gauge instead of reading the same as a healthy one.
- ``RUNNING``: serving, taking work. This is the only phase a pod is ready in.
- ``DRAINING``: told to stop. No new work is accepted: every HTTP server refuses requests and every worker stops
  taking items from its queue, in one step. The pod then waits for every worker to finish the run it was on, within
  its budget (``discord_core.workers.drain.drain_tasks``). Clients and Redis are still open, because a finishing item
  reports through them and a cancelled one puts itself back through them. ``cli/_lib/pod_runner.py`` does all of this.
- ``CLOSING``: every job has stopped. Outbound clients close, then Redis.
- ``STOPPED``: nothing is left to close.

``advance`` only moves forward, so work cannot be restarted once draining has begun, and a pod that
closed Redis cannot be sent back to a phase that expects it.

What reads the phase, so the pod does not have to say it in several places:

- Loop health (``utils/loop_health.py``): from DRAINING on every loop reads as stopped, not stalled, so a long
  drain fails neither the pod's own liveness probe nor the ``heartbeat`` gauge, which read the same status.
  That replaces the per-pod ``LOOP_HEALTH.mark_stopped`` calls as pods move onto this.
- The health server (``servers/health_server_base.py``): readiness is true only in RUNNING.
- The ``pod_lifecycle_phase`` gauge (0-4), so a pod killed mid-drain is visible in metrics, not only in a
  WARNING log: its last exported value is below 4.
- The ``pod_lifecycle_drain_seconds`` gauge: time spent from DRAINING until STOPPED (so far, while it is
  still draining). A drain that reaches ``terminationGracePeriodSeconds`` is SIGKILLed, so this is what to
  compare against the grace period, before it is exceeded rather than after.

A pod opts in by calling ``begin``. Until it does, the pod is treated as ready (it has said nothing about
starting) so a pod that has not adopted this never fails a readiness probe for lack of an ``advance``.

One process is one pod, so this is process-wide state like ``LOOP_HEALTH``.
'''
import logging
import time
from enum import Enum, IntEnum

from opentelemetry.metrics import Observation

from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import (METER_PROVIDER, AttributeNaming, MetricNaming,
                                    create_observable_gauge)

logger = logging.getLogger(__name__)


class PodName(Enum):
    '''
    The name each pod goes by on ``pod_lifecycle_phase`` and ``pod_ready_check``.

    It is the pod's OTLP service name without the ``discord-`` prefix, so the ``pod`` label and the ``job`` label
    (``discord-<pod>``) spell the pod the same way and a dashboard never has to translate between them. Two pods
    used to differ (the gateway was ``bot``, the db pod ``database``).
    '''
    GATEWAY = 'gateway'
    COMMANDS = 'commands'
    BROKER = 'broker'
    DISPATCHER = 'dispatcher'
    DOWNLOADER = 'downloader'
    SEARCH = 'search'
    DB = 'db'

    @property
    def service_name(self) -> str:
        '''The OTLP ``service.name`` (the ``job`` label) this pod runs under.'''
        return f'discord-{self.value}'


class Phase(IntEnum):
    '''The phases of a pod's life, in the order it passes through them. The value is the gauge's.'''
    STARTING = 0
    RUNNING = 1
    DRAINING = 2
    CLOSING = 3
    STOPPED = 4


class PodLifecycle:
    '''The phase this process is in, moving forward only. See the module docstring.'''

    def __init__(self):
        self._phase = Phase.STARTING
        self._pod: str | None = None
        self._gauge_registered = False
        # time.monotonic() at the first moment the pod was draining, and at STOPPED. Wall-clock jumps
        # (NTP) must not turn a drain negative.
        self._drain_started: float | None = None
        self._drain_ended: float | None = None

    @property
    def phase(self) -> Phase:
        '''The phase the pod is in now.'''
        return self._phase

    @property
    def begun(self) -> bool:
        '''True once the pod has opted in with ``begin``. A pod that has not is left alone by shared shutdown code.'''
        return self._pod is not None

    @property
    def draining(self) -> bool:
        '''True from DRAINING on: the pod has been told to stop and is no longer taking work.'''
        return self._phase >= Phase.DRAINING

    @property
    def ready(self) -> bool:
        '''
        True when the pod should be taking traffic: RUNNING, or STARTING for a pod that never ``begin``-ed.

        The second case is what keeps a pod that has not adopted the lifecycle ready: it never advances to
        RUNNING, and must not read as starting forever. Once it is draining it is not ready either way.
        '''
        if self._pod is None:
            return not self.draining
        return self._phase == Phase.RUNNING

    def begin(self, pod: str) -> None:
        '''
        Name this pod and start exporting its phase, which is STARTING until the pod advances.

        ``pod`` is the same value the pod's health server files ``pod_ready_check`` under, so the two
        series join. Safe to call more than once: OTel keeps the first instrument registered under a
        name and drops later ones silently, so the gauge is created once per process.
        '''
        self._pod = pod
        if not self._gauge_registered:
            create_observable_gauge(METER_PROVIDER, MetricNaming.POD_LIFECYCLE_PHASE.value,
                                    self.observations, 'Lifecycle phase: 0 starting, 1 running, 2 draining, 3 closing, 4 stopped')
            create_observable_gauge(METER_PROVIDER, MetricNaming.POD_LIFECYCLE_DRAIN_SECONDS.value,
                                    self.drain_observations, 'Seconds spent draining, until stopped', unit='s')
            self._gauge_registered = True

    def advance(self, to: Phase) -> Phase:
        '''
        Move to ``to``, which may not be earlier than the current phase, and return the phase.

        Asking for the phase the pod is already in does nothing (a signal can land twice). Asking for an
        earlier one raises: it would mean something tried to restart work after draining began.
        '''
        if to < self._phase:
            raise ValueError(f'a pod cannot go back from {self._phase.name} to {to.name}')
        if to > self._phase:
            logger.info('Lifecycle :: %s -> %s', self._phase.name, to.name)
            self._phase = to
            if self.draining:
                if self._drain_started is None:
                    self._drain_started = time.monotonic()
                if to == Phase.STOPPED:
                    self._drain_ended = time.monotonic()
                # Every loop reads as stopped from here: the probe and the heartbeat gauge share one answer.
                LOOP_HEALTH.set_draining(True)
        return self._phase

    def observations(self, _options=None) -> list[Observation]:
        '''Gauge callback. Emits nothing until ``begin`` has named the pod.'''
        if self._pod is None:
            return []
        return [Observation(int(self._phase), attributes={AttributeNaming.POD.value: self._pod})]

    def drain_observations(self, _options=None) -> list[Observation]:
        '''Gauge callback: seconds draining so far, or in all once STOPPED. Nothing before DRAINING.'''
        if self._pod is None or self._drain_started is None:
            return []
        ended = self._drain_ended if self._drain_ended is not None else time.monotonic()
        return [Observation(ended - self._drain_started, attributes={AttributeNaming.POD.value: self._pod})]

    def reset(self) -> None:
        '''Back to STARTING, unnamed and with no gauge registered. For tests: one process is one pod everywhere else.'''
        self._phase = Phase.STARTING
        self._pod = None
        self._gauge_registered = False
        self._drain_started = None
        self._drain_ended = None
        LOOP_HEALTH.set_draining(False)


# Process-wide, like LOOP_HEALTH. Entrypoints call begin(); shutdown paths call advance().
POD_LIFECYCLE = PodLifecycle()
