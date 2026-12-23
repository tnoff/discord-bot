'''
Depth of the dispatcher's two queues, on the shared ``queue_depth`` family (#1254).

Gauges (job="discord-dispatcher"), polled from Redis into cached values so a slow Redis never blocks the export
path:
    queue_depth {queue="dispatch", state="waiting"}        - work stored in the guild queues, not yet taken
    queue_depth {queue="dispatch", state="held"}           - guilds a worker is serving
    queue_oldest_wait_seconds {queue="dispatch"}           - how long the longest-waiting item has waited
    queue_depth {queue="delete_schedule", state="waiting"} - scheduled deletes past due and not yet claimed
    queue_oldest_wait_seconds {queue="delete_schedule"}    - how far past due the oldest of them is

There is no guild label: a guild's id is unbounded. One stuck guild shows as an oldest wait that keeps growing
while the depth stays small; a dead pool shows as both rising. A delete scheduled for later is not waiting, so
a long ``delete_after`` does not read as a backlog.
'''
import asyncio

from discord_core.interfaces.dispatch_protocols import WorkQueue
from discord_core.utils.loop_health import LoopHealth
from discord_core.utils.queue_depth import HELD, WAITING, publish_queue_depth
from discord_core.workers.poller import poll_until_stopped

from discord_dispatcher.workers.delete_schedule import DeleteSchedule
from discord_dispatcher.workers.message_dispatcher import DELETE_SCHEDULE_QUEUE, DISPATCH_QUEUE

DEFAULT_POLL_INTERVAL_SECONDS = 15.0

# LoopHealth registry key, which is the ``worker`` label on worker_healthy.
LOOP_DISPATCH_METRICS = 'dispatch_metrics'


class DispatchMetrics:
    '''Polls the dispatch queue and the delete schedule into gauge-friendly cached values.'''

    def __init__(self, work_queue: WorkQueue, delete_schedule: DeleteSchedule):
        self._work_queue = work_queue
        self._delete_schedule = delete_schedule
        self._waiting = 0
        self._held = 0
        self._oldest = 0.0
        self._deletes_due = 0
        self._deletes_oldest = 0.0
        publish_queue_depth(DISPATCH_QUEUE, lambda: {WAITING: self._waiting, HELD: self._held},
                            lambda: self._oldest)
        publish_queue_depth(DELETE_SCHEDULE_QUEUE, lambda: {WAITING: self._deletes_due},
                            lambda: self._deletes_oldest)

    async def refresh(self) -> None:
        '''Read the current counts from Redis. Raises on a Redis error; run() keeps the last values.'''
        stats = await self._work_queue.stats()
        self._deletes_due, self._deletes_oldest = await self._delete_schedule.overdue()
        self._waiting, self._held, self._oldest = stats.waiting, stats.held, stats.oldest_wait_seconds

    async def run(self, stop_event: asyncio.Event, interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
                  health: LoopHealth | None = None) -> None:
        '''Refresh on each tick until stop_event is set, reporting into ``health`` when the pod watches it.'''
        await poll_until_stopped(self.refresh, stop_event, interval, 'DispatchMetrics', health)
