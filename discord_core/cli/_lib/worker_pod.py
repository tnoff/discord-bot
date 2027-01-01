'''
Shared scaffolding for the queue-consumer worker pods (downloader, search).

Both pods validate a broker URL and drive guarded consumer loops under a LoopHealth entry
(the Redis check and the health server are shared with every pod, see ``pod_setup``). The skeleton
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

from discord_core.cli._lib.pod_setup import build_redis_health_server, require_redis_manager
from discord_core.exceptions import DiscordBotException, ExitEarlyException
from discord_core.utils.loop_health import LoopHealth

logger = logging.getLogger(__name__)

# The helpers moved to ``pod_setup``. The pods still import them from here until they re-pin past this
# release, so keep the names importable.
__all__ = ['build_redis_health_server', 'drive_loop', 'require_broker_url', 'require_redis_manager',
           'stale_block_sweep']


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
