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
    '''
    name: str
    start: Callable[[asyncio.Event, LoopHealth | None], Iterable[Awaitable] | None]
    interval_seconds: float | None = None
    drain_seconds: float = DEFAULT_WORKER_DRAIN_SECONDS
    watched: bool = True
    stop: Callable[[], Awaitable] | None = None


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


def _start_worker(worker: Worker, stop_event: asyncio.Event) -> list[asyncio.Task]:
    '''Register the worker's health and gauge, then schedule what it runs.'''
    health = None
    if worker.watched:
        if worker.interval_seconds is not None:
            health = LOOP_HEALTH.register_for_interval(worker.name, worker.interval_seconds)
        else:
            health = LOOP_HEALTH.register(worker.name)
        publish_worker_health()
    return [asyncio.create_task(coro) for coro in worker.start(stop_event, health) or []]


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
    POD_LIFECYCLE.begin(spec.name)
    # The workers' event is the pod's own, not the signal's: the signal handler sets its event the instant SIGTERM
    # lands, before this coroutine has run, which would stop the workers while the servers were still accepting.
    stop_event = asyncio.Event()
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
            if spec.health_server:
                spec.health_server.track_servers(spec.servers)
                asyncio.create_task(spec.health_server.serve())
            for server in spec.servers:
                asyncio.create_task(server.serve())
            for worker in spec.workers:
                tasks[worker.name] = _start_worker(worker, stop_event)
            if spec.advance_running:
                POD_LIFECYCLE.advance(Phase.RUNNING)
            logger.info('Main :: %s running', spec.name)
            await signalled.wait()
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
