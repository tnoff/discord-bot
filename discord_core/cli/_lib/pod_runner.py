'''
The one way a pod starts, runs and shuts down.

Every pod did the same thing in its own ``main_loop``: name itself on the pod lifecycle, start Redis, start the
health and HTTP servers, start its workers, move to RUNNING, wait for SIGTERM, then drain, close its clients in
reverse order of startup and move to STOPPED. The copies drifted on the parts worth getting right (which pods
registered their workers with LoopHealth, which pods had a server-up gauge, in what order the HTTP server and the
workers drain), so the shape lives here and a pod only says what it has: ``PodSpec``.

What DRAINING means, for every pod
----------------------------------
In one step, with nothing awaited between the parts, so there is no moment when one is true and not the other:

1. Every HTTP server refuses new requests (``start_draining``), and its server-up gauge reads 0.
2. The workers' stop event is set. A worker reads it to stop taking work from its queue, so from this moment no worker
   claims a new item. It is the pod's own event, not the signal handler's, and ``run_pod`` sets it on every exit
   path (a startup error included), so it is only ever set after the servers are refusing requests.

Then the pod waits, for the HTTP requests in flight and for every worker to finish the run it was on, side by side.
A worker gets its own ``drain_seconds``; only what is still running after it is cancelled (and logged), because the
pod's termination grace period ends in a SIGKILL regardless. A cancelled worker puts its item back itself.

Redis and every outbound client stay open through DRAINING: a finishing item reports through them. They close in
CLOSING, after the drain.

What RUNNING means, for every pod
---------------------------------
Everything the pod fronts is up: every HTTP server (and the health server) is accepting requests. The runner
schedules the servers and workers, then waits for the servers to be bound before it advances, so the lifecycle
gauge, the log and ``/ready`` all say the same thing at the same moment.

What a failed task means, for every pod
---------------------------------------
Every task the runner starts is watched. One that dies with an exception while the pod is still serving (a server
that cannot bind its port, a worker that raises out of its loop) ends the pod the way a SIGTERM does, drained and
closed in order, and ``run_pod`` then raises it so the process exits non-zero. A pod that stayed up with a dead
server or a dead worker would read as RUNNING and be left alone by the kubelet: ``/health`` is a Redis ping, so
nothing else would ever restart it. A worker that is not worth the pod (a one-shot startup job) says so with
``essential=False``, and its failure is logged instead.

There is no per-pod drain order. The orders the pods used to choose between (server first, workers first) were
each protecting "nothing is accepted after a worker has stopped taking work", and refusing requests in the same
step that stops the workers does that for all of them.
'''
import asyncio
import logging
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Iterable

from discord_core.cli._lib.common import shutdown_event_signals
from discord_core.clients.http_client_base import start_seam_checks
from discord_core.clients.redis_client import RedisManager
from discord_core.utils.loop_health import LOOP_HEALTH, LoopHealth
from discord_core.utils.otel import publish_worker_health
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase
from discord_core.workers.drain import drain_tasks

logger = logging.getLogger(__name__)

# How long a worker gets, once DRAINING begins, to finish the run it is on before it is cancelled.
DEFAULT_WORKER_DRAIN_SECONDS = 30.0

# How often the runner looks, at startup, for the servers to have bound their ports.
SERVING_POLL_SECONDS = 0.02


@dataclass(frozen=True)
class Worker:
    '''
    One background job of a pod: what it runs, and how it is watched.

    ``start`` is called once with the pod's stop event and the LoopHealth entry registered for ``name``, and
    returns the coroutines to schedule (``health`` is None for an unwatched worker, and a worker that owns its own
    tasks returns nothing). Several may share one entry (a pool of interchangeable drivers: the pod is
    healthy while any one of them is making progress). Each must stop taking work once the stop event is set and
    return only when the run it is on has finished.

    ``interval_seconds`` is for a job that wakes on a slow cadence: it gets three missed runs, not the default
    staleness window.

    Two more shapes exist because not every job is a loop the runner can watch:

    - ``watched=False`` for a job that registers its own loop health, or has none worth gating a probe
      on: a gauge poller, or a loop whose pod must stay up when its dependency is down. The runner still starts
      it, hands it the stop event and drains it; it just registers nothing.
    - ``stop`` for a job that owns its own tasks (``start`` returns nothing and the object runs them): awaited at
      the drain, beside the HTTP servers and the other workers, with the same ``drain_seconds`` as the budget (past it the pod moves on, logged). It
      must stop taking work and return when the run it was on has finished.

    ``gating=False`` for a job whose stalling must not fail the pod's probes (a backup whose bucket is down must not
    take the database out of its Service). It is still watched: the ``worker_healthy`` gauge and the probe payload
    report it truthfully, so it is its own alert. The default is a loop the pod is not healthy without.

    ``essential=False`` for a job the pod can live without (a one-shot startup job): if it raises, that is logged
    and the pod carries on. Every other worker that raises out of its coroutine ends the pod, because a pod
    whose worker is gone is no longer doing what it is for (see the module docstring).
    '''
    name: str
    start: Callable[[asyncio.Event, LoopHealth | None], Iterable[Awaitable] | None]
    interval_seconds: float | None = None
    drain_seconds: float = DEFAULT_WORKER_DRAIN_SECONDS
    watched: bool = True
    stop: Callable[[], Awaitable] | None = None
    essential: bool = True
    gating: bool = True


@dataclass
class PodSpec:
    '''
    Everything a pod has, for ``run_pod``.

    name : the pod's name on the lifecycle, and the label its health server files readiness under.
    redis_manager : started first, closed last, if the pod has one.
    health_server : the /health and /ready server, if enabled.
    servers : the pod's HTTP servers (``AiohttpServerBase``), served in order.
    workers : the pod's background jobs.
    contexts : async context managers entered in order after Redis is up and exited, last first, after the
        ``closers`` (a discord.py ``Bot`` is one: entering it sets up its loop, leaving it closes its connection).
    on_start : awaited in order after the contexts are entered and before anything is served: startup sweeps, a
        worker's own ``start()``, a cog added to a bot.
    after_drain : awaited in order once the servers and workers have drained, before CLOSING. For clean-up that
        needs the clients still open but must not start new work.
    closers : awaited in order in CLOSING, before Redis closes: outbound clients, last-in first.
    advance_running : move to RUNNING as soon as everything is started (the default). A pod that is not ready
        until something else says so (the gateway, once its bot is connected) sets this False and advances
        to RUNNING itself; the runner still moves it on to DRAINING, CLOSING and STOPPED.
    '''
    name: str
    redis_manager: RedisManager | None = None
    health_server: object | None = None
    servers: list = field(default_factory=list)
    workers: list[Worker] = field(default_factory=list)
    contexts: list = field(default_factory=list)
    on_start: list[Callable[[], Awaitable]] = field(default_factory=list)
    after_drain: list[Callable[[], Awaitable]] = field(default_factory=list)
    closers: list[Callable[[], Awaitable]] = field(default_factory=list)
    advance_running: bool = True


class _Supervisor:
    '''
    Watches every task the runner starts, so one that dies is never silent.

    The first fatal failure is kept and ``failed`` is set, which ends the pod's wait for a signal. Once ``stop`` is
    set the pod is already stopping, and what a task raises while it winds down is logged and nothing more.
    '''

    def __init__(self, stop: asyncio.Event):
        self.stop = stop
        self.failed = asyncio.Event()
        self.failure: list[BaseException] = []

    def watch(self, task: asyncio.Task, what: str, essential: bool = True) -> asyncio.Task:
        '''Report ``task``'s exception when it ends, and end the pod on it if ``essential``.'''
        def _ended(done: asyncio.Task) -> None:
            if done.cancelled():
                return
            error = done.exception()
            if error is None:
                return
            logger.error('Main :: %s failed: %s', what, error, exc_info=error)
            if essential and not self.stop.is_set():
                self.failure.append(error)
                self.failed.set()
        task.add_done_callback(_ended)
        return task


def _start_worker(worker: Worker, stop_event: asyncio.Event, supervisor: _Supervisor) -> list[asyncio.Task]:
    '''Register the worker's health and gauge, then schedule what it runs.'''
    health = None
    if worker.watched:
        if worker.interval_seconds is not None:
            health = LOOP_HEALTH.register_for_interval(worker.name, worker.interval_seconds, gating=worker.gating)
        else:
            health = LOOP_HEALTH.register(worker.name, gating=worker.gating)
        publish_worker_health()
    return [supervisor.watch(asyncio.create_task(coro), f'{worker.name} worker', worker.essential)
            for coro in worker.start(stop_event, health) or []]


async def _wait_until_serving(servers: list, until: list[asyncio.Event]) -> bool:
    '''
    Wait for every server to accept requests; False if the pod is told to stop (or a task fails) first.

    Polled rather than awaited: a server says it is serving by flipping a flag, which is all the base class has
    always offered, and it takes a few milliseconds on a pod that is going to start.
    '''
    while not all(server.is_serving for server in servers):
        if any(event.is_set() for event in until):
            return False
        await asyncio.sleep(SERVING_POLL_SECONDS)
    return True


async def _wait_for_end(signalled: asyncio.Event, failed: asyncio.Event) -> None:
    '''Return when the pod is told to stop or one of its tasks has failed, whichever comes first.'''
    waiting = [asyncio.create_task(event.wait()) for event in (signalled, failed)]
    try:
        await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in waiting:
            task.cancel()


async def _drain_servers(spec: PodSpec) -> None:
    '''Refuse new requests on every server and wait for the ones in flight.'''
    if spec.servers:
        logger.info('Main :: Draining %s server(s)...', spec.name)
        await asyncio.gather(*(server.drain_and_stop() for server in spec.servers))


async def _drain_workers(spec: PodSpec, tasks: dict[str, list[asyncio.Task]]) -> None:
    '''Wait for every worker to finish its run, each within its own budget.'''
    await asyncio.gather(*(_drain_worker(spec, worker, tasks[worker.name]) for worker in spec.workers))


async def _drain_worker(spec: PodSpec, worker: Worker, worker_tasks: list[asyncio.Task]) -> None:
    '''One worker: its tasks within its budget, and its own ``stop`` if it has one.'''
    label = f'Main :: {spec.name} {worker.name}'
    steps = [drain_tasks(worker_tasks, worker.drain_seconds, logger, label)]
    if worker.stop is not None:
        steps.append(_stop_within(worker, label))
    await asyncio.gather(*steps)


async def _stop_within(worker: Worker, label: str) -> None:
    '''Await the worker's own ``stop``, and give up on it, logged, once its drain budget is spent.'''
    try:
        await asyncio.wait_for(worker.stop(), worker.drain_seconds)
    except asyncio.TimeoutError:
        logger.warning('%s :: stop did not finish within %.0fs, moving on', label, worker.drain_seconds)


async def run_pod(spec: PodSpec) -> None:
    '''
    Run the pod until SIGTERM/SIGINT, then drain it and close it. See the module docstring for what draining is.

    Returns once the pod is STOPPED.
    '''
    tasks: dict[str, list[asyncio.Task]] = {}
    # ``begin`` is idempotent: a pod that named itself at the top of its entrypoint (``setup_observability``) so
    # its start-up shows as STARTING is only named again here.
    POD_LIFECYCLE.begin(spec.name)
    # The workers' event is the pod's own, not the signal's: the signal handler sets its event the instant SIGTERM
    # lands, before this coroutine has run, which would stop the workers while the servers were still accepting.
    stop_event = asyncio.Event()
    supervisor = _Supervisor(stop_event)
    contexts = AsyncExitStack()
    with shutdown_event_signals() as signalled:
        try:
            if spec.redis_manager is not None:
                await spec.redis_manager.start()
            for context in spec.contexts:
                await contexts.enter_async_context(context)
            for step in spec.on_start:
                await step()
            # Clients enrolled themselves when built, in the synchronous run(); the probes start here, in the
            # first async context.
            start_seam_checks()
            fronted = list(spec.servers)
            if spec.health_server:
                spec.health_server.track_servers(spec.servers)
                fronted.append(spec.health_server)
                supervisor.watch(asyncio.create_task(spec.health_server.serve()), 'health server')
            for server in spec.servers:
                supervisor.watch(asyncio.create_task(server.serve()), f'{type(server).__name__} server')
            for worker in spec.workers:
                tasks[worker.name] = _start_worker(worker, stop_event, supervisor)
            # RUNNING is when everything the pod fronts is accepting requests, not when it was scheduled to.
            if spec.advance_running and await _wait_until_serving(fronted, [signalled, supervisor.failed]):
                POD_LIFECYCLE.advance(Phase.RUNNING)
                logger.info('Main :: %s running', spec.name)
            await _wait_for_end(signalled, supervisor.failed)
        finally:
            # On every path out, and all of it before the first await: no request is accepted and no worker
            # claims another item from here.
            for server in spec.servers:
                server.start_draining()
            stop_event.set()
            POD_LIFECYCLE.advance(Phase.DRAINING)
            for worker in spec.workers:
                tasks.setdefault(worker.name, [])
            await asyncio.gather(_drain_servers(spec), _drain_workers(spec, tasks))
            for step in spec.after_drain:
                await step()
            POD_LIFECYCLE.advance(Phase.CLOSING)
            for close in spec.closers:
                await close()
            await contexts.aclose()
            if spec.redis_manager is not None:
                await spec.redis_manager.close()
            POD_LIFECYCLE.advance(Phase.STOPPED)
            logger.info('Main :: Shutdown complete')
    if supervisor.failure:
        raise supervisor.failure[0]
