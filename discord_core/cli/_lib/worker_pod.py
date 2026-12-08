'''
Shared scaffolding for the queue-consumer worker pods (downloader, search).

Both pods have the same skeleton — validate redis + a broker URL, build an
optional redis-ping health server, start the HTTP server and one or more guarded
consumer loops under a LoopHealth entry, then drain on SIGTERM — and differ only
in which worker they drive and what extra background tasks they run.  With the
skeleton copied per pod, pylint's R0801 rejected the second copy (and a disable
is not the fix); more to the point, the parts most worth getting right are the
ones a copy silently drifts on: the broad-except loop guard, and marking the loop
stopped on a deliberate drain so a draining pod doesn't fail its own probe.

Same call, and the same reason, as MR 4's QueueWorkerHttpServer /
HttpQueueWorkerClient bases: the two tiers are the same shape, so the shape
belongs in one place.
'''
import asyncio
import logging
from functools import partial
from typing import Awaitable, Callable, Iterable

from discord_core.cli._lib.common import shutdown_event_signals
from discord_core.clients.http_client_base import start_seam_checks
from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import DiscordBotException, ExitEarlyException
from discord_core.servers.redis_health_server import RedisPingHealthServer
from discord_core.utils.common import GeneralConfig
from discord_core.utils.loop_health import LOOP_HEALTH, LoopHealth
from discord_core.utils.otel import (METER_PROVIDER, MetricNaming, create_observable_gauge,
                                    loop_heartbeat_observations)

logger = logging.getLogger(__name__)

# How long a pod gives its consumer tasks to finish what they hold once SIGTERM lands.
# Pods whose items are quick can live with this; the downloader passes a longer one.
DEFAULT_TASK_DRAIN_SECONDS = 30.0


def require_redis_manager(general_config: GeneralConfig, mode_label: str) -> RedisManager:
    '''Build the pod's RedisManager, or fail loudly when redis is unconfigured.

    Both pods are Redis-queue consumers, so there is no in-process fallback worth
    starting: without redis they would idle forever looking healthy.
    '''
    if not (general_config.redis_url or general_config.redis_sentinel):
        raise DiscordBotException(f'Redis required for {mode_label} HA mode')
    return RedisManager.from_general_config(general_config)


def require_broker_url(settings: dict, mode_label: str) -> str:
    '''Read music.broker_client.url, or fail loudly when it is missing.

    A worker pod with no broker cannot report anything back to the bot, so an
    early exception beats a pod that consumes the queue into the void.
    '''
    broker_client_cfg = settings.get('music', {}).get('broker_client') or {}
    broker_url = broker_client_cfg.get('url')
    if not broker_url:
        raise DiscordBotException(f'music.broker_client.url required for {mode_label} HA mode')
    return broker_url


def build_redis_health_server(general_config: GeneralConfig,
                              redis_manager: RedisManager,
                              pod: str) -> RedisPingHealthServer | None:
    '''Build the /health + /ready server when monitoring.health_server is enabled.

    HealthServerBase folds the LoopHealth registry into the probe for free, so a
    registered-but-stalled consumer loop 503s the pod through this server.

    `pod` is required rather than defaulted because this one class fronts two
    different pods -- the downloader and the search pod -- and a default would
    quietly file both under one name on pod_ready_check, which is the series
    collision the whole naming scheme exists to avoid.
    '''
    if not (general_config.monitoring and general_config.monitoring.health_server
            and general_config.monitoring.health_server.enabled):
        return None
    return RedisPingHealthServer(
        redis_manager,
        port=general_config.monitoring.health_server.port,
        bind_address=general_config.monitoring.health_server.bind_address,
        pod=pod,
    )


async def drive_loop(run_iteration: Callable[[asyncio.Event], Awaitable],
                     stop_event: asyncio.Event, driver_logger: logging.Logger,
                     health: LoopHealth, error_message: str) -> None:
    '''
    Drive one consumer iteration at a time until shutdown, reporting into health.

    ``run_iteration`` consumes at most one queued item per call and returns; this
    loop re-drives it.  ``health`` is passed in rather than registered here so a
    pool of drivers can share one entry — registering per driver would re-arm the
    same entry N times, and letting each driver mark it stopped would have the
    first one out report the whole pool stopped while its siblings still work.

    The broad ``except Exception`` is load-bearing.  An unguarded loop that dies
    on an unexpected error (a redis or broker blip) wedges the pod forever —
    while the health server keeps reporting green, which is exactly the failure
    LoopHealth exists to make visible: retrying forever is right, but a loop that
    stops making progress must fail its pod's own health check.
    ``broad-except`` is disabled globally in .pylintrc, so no inline disable is
    needed.
    '''
    while not stop_event.is_set():
        try:
            await run_iteration(stop_event)
            health.record_success()
        except ExitEarlyException:
            break
        except Exception:
            health.record_error()
            driver_logger.exception(error_message)
            await asyncio.sleep(1)


def _publish_loop_heartbeat(loop_name: str, pod_label: str) -> None:
    '''
    Publish the ``heartbeat`` observable gauge for this pod's consumer loop.

    The cogs and the dispatcher have always done this for their loops; the worker
    pods never did, and the gap was invisible because each pod DOES publish a
    same-named gauge from its HTTP server (``QueueWorkerHttpServer``) — which
    reports ``is_serving``, i.e. the TCP site is up, not that the loop is turning.
    So a wedged consumer loop read green in Mimir until the liveness probe
    restarted the pod, and a loop moved off the bot at a cutover lost its series
    entirely instead of reappearing under the pod's job label.

    Registered here rather than in each entrypoint so both pods get it from the
    one place that already owns the LoopHealth entry, and the next pod gets it for
    free.  ``loop_heartbeat_observations`` emits nothing when the loop is not
    registered in this process, so this can never produce a permanent 0.
    '''
    create_observable_gauge(METER_PROVIDER, MetricNaming.HEARTBEAT.value,
                            partial(loop_heartbeat_observations, loop_name),
                            f'{pod_label} consumer loop heartbeat')


async def _drain_tasks(tasks: list[asyncio.Task], timeout: float, pod_label: str) -> None:
    '''
    Wait up to ``timeout`` seconds for ``tasks`` to wind down, then cancel the rest.

    Every task the pod schedules watches the shutdown event, and a consumer driver
    only checks it between items, so waiting here lets an item that is already
    popped be finished and reported instead of dying with the process.  A popped
    item lives in no Redis key, so a driver cancelled here has to put it back
    itself (the downloader and the search driver resubmit what they hold on
    CancelledError), and it can only do that while Redis is open: hence the
    cancel and its await happen here, before the caller closes anything.
    Cancelling after the budget is still right (Kubernetes SIGKILLs at the grace
    period regardless), but it is logged at WARNING because that is the case
    where work is interrupted.
    '''
    pending = [task for task in tasks if not task.done()]
    if not pending:
        return
    logger.info('Main :: %s waiting up to %.0fs for %d task(s) to finish',
                pod_label, timeout, len(pending))
    _, unfinished = await asyncio.wait(pending, timeout=timeout)
    if not unfinished:
        return
    logger.warning('Main :: %s drain budget of %.0fs spent, cancelling %d task(s) mid-work',
                   pod_label, timeout, len(unfinished))
    for task in unfinished:
        task.cancel()
    await asyncio.gather(*unfinished, return_exceptions=True)


async def worker_pod_main_loop(http_server, health_server, redis_manager: RedisManager,
                               loop_name: str, pod_label: str,
                               task_factory: Callable[[asyncio.Event, LoopHealth],
                                                      Iterable[Awaitable]],
                               broker_client=None, worker=None,
                               task_drain_seconds: float = DEFAULT_TASK_DRAIN_SECONDS):
    '''
    Run a worker pod until SIGTERM/SIGINT, then drain the HTTP server and Redis.

    ``task_factory`` is called once with the pod's shutdown event and the
    LoopHealth entry registered for ``loop_name``, and returns the coroutines to
    schedule: the consumer driver(s) plus whatever else that pod runs (a metrics
    poller, an egress probe).  Registering the health entry here — before any
    driver starts — is what lets a pool share one entry.

    Registering the entry also publishes its ``heartbeat`` gauge (see below), so
    every worker pod's consumer loop is observable the same way a cog loop is.

    ``broker_client`` is the pod's outbound HttpBrokerClient. Its peer-route
    seam check is started here and it is closed on the way out, which stops the
    check with it.  Both pods hold one for the whole process lifetime and neither used to
    close it, so aiohttp logged ``Unclosed client session`` at ERROR on every
    single pod roll.  Harmless in itself — the process is exiting — but it is
    recurring ERROR-level noise in the exact window an operator reads logs during
    a rollout, which is how a real shutdown error gets missed.

    ``worker`` is the pod's queue worker.  It is taken here only to sweep the
    legacy no-expiry guild blocks out of Redis before the HTTP server starts
    accepting submits -- do it after, and the pod spends the gap rejecting work
    for guilds it is about to unblock.  Passed explicitly rather than reached for
    through ``http_server``: the server owns the worker as private state, and the
    sweep is a pod-startup concern, not an HTTP one.

    ``task_drain_seconds`` is how long the scheduled tasks get, after the shutdown
    event, to finish the item each is working on before they are cancelled.  The
    tasks used to be fire-and-forget, so the drain below only waited on HTTP
    requests and the process exited under any download still running.  The
    outbound broker client and Redis stay open until the tasks are done, since a
    finishing item reports its result through them.
    '''
    await redis_manager.start()
    if worker is not None:
        # Startup-only, and self-limiting: every block this build writes carries a
        # TTL, so once the leftovers are gone the sweep finds nothing on later
        # starts.  Cheap enough to leave in permanently, which is the point -- a
        # restored snapshot brings the leftovers back.
        removed = await worker.clear_stale_guild_blocks()
        if removed:
            logger.warning('Main :: %s cleared %s stale guild block(s) with no expiry',
                           pod_label, removed)
    # Started here rather than at construction: run() is synchronous, so there
    # is no loop yet when the clients are built. Takes no argument -- the broker
    # client, and anything else this pod builds with a seam contract config,
    # enrolled itself. A no-op for a pod given no config, and it cannot fail the
    # startup path.
    start_seam_checks()
    tasks: list[asyncio.Task] = []
    with shutdown_event_signals() as stop_event:
        try:
            if health_server:
                asyncio.create_task(health_server.serve())
            asyncio.create_task(http_server.serve())
            loop_health = LOOP_HEALTH.register(loop_name)
            _publish_loop_heartbeat(loop_name, pod_label)
            for coro in task_factory(stop_event, loop_health):
                tasks.append(asyncio.create_task(coro))
            logger.info('Main :: %s running', pod_label)
            await stop_event.wait()
        finally:
            # A deliberate drain is not a wedge: mark the loop stopped once, here,
            # so a draining pod doesn't fail its own liveness probe while the
            # drivers wind down (the drivers never mark it themselves).
            LOOP_HEALTH.mark_stopped(loop_name)
            logger.info('Main :: Draining %s server...', pod_label)
            # Together: the HTTP drain refuses new submits while in-flight tasks
            # finish, and neither waits on the other.
            await asyncio.gather(http_server.drain_and_stop(),
                                 _drain_tasks(tasks, task_drain_seconds, pod_label))
            # Outbound first, then redis: the drivers have stopped, so the broker
            # session has no in-flight work, and closing it before redis keeps the
            # teardown order the mirror of startup.
            if broker_client is not None:
                await broker_client.close()
            await redis_manager.close()
            logger.info('Main :: Shutdown complete')
