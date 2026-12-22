'''
Shared scaffolding for the queue-consumer worker pods (downloader, search).

Both pods validate redis + a broker URL, build an optional redis-ping health
server, and drive guarded consumer loops under a LoopHealth entry. The skeleton
they run under is the shared pod runner (``pod_runner.run_pod``) like every other
pod; what lives here is the part the two would otherwise copy, and the parts most
worth getting right are the ones a copy silently drifts on: the broad-except loop
guard, and the start-up sweep of the no-expiry guild blocks.

Same call, and the same reason, as MR 4's QueueWorkerHttpServer /
HttpQueueWorkerClient bases: the two tiers are the same shape, so the shape
belongs in one place.
'''
import asyncio
import logging
from typing import Awaitable, Callable

from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import DiscordBotException, ExitEarlyException
from discord_core.servers.redis_health_server import RedisPingHealthServer
from discord_core.utils.common import GeneralConfig
from discord_core.utils.loop_health import LoopHealth

logger = logging.getLogger(__name__)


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


def stale_block_sweep(worker, pod_label: str) -> Callable[[], Awaitable]:
    '''
    The start step that clears the no-expiry guild blocks a previous build left in Redis, for ``PodSpec.on_start``.

    Startup-only, and self-limiting: every block this build writes carries a TTL, so once the leftovers are gone
    the sweep finds nothing on later starts. Cheap enough to leave in permanently, which is the point -- a restored
    snapshot brings the leftovers back. It runs before the HTTP server accepts submits: after, and the pod would
    spend the gap rejecting work for guilds it is about to unblock.
    '''
    async def sweep_stale_blocks():
        removed = await worker.clear_stale_guild_blocks()
        if removed:
            logger.warning('Main :: %s cleared %s stale guild block(s) with no expiry', pod_label, removed)
    return sweep_stale_blocks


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
