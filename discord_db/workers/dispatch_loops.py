'''
The markov loop (#1030, moved into the db pod by #1358).

A producer that asks the dispatcher for Discord data on a timer (channel history, guild emojis) and
a consumer that handles what comes back. It never needed the gateway connection: the fetches go
through the dispatcher, and everything it reads and writes is this pod's own data, so the store is
the local ``MarkovClient`` with no HTTP hop. It used to run in the commands pod, which only relayed.

A fetch result arrives on a per-cog queue the dispatch client keeps (``register_cog_queue``), so the
loop logic is unchanged and only its home moved.

**It must never fail the pod's probes.** Commands and the broker depend on this pod. The loop's
health lives in ``LOOP_HEALTH`` for the heartbeat gauge and nothing in this pod's health server
reads it: a stuck or failing loop is something to alert on, not a reason to restart the database.
A dispatcher that cannot be reached is a peer outage, not an error (``is_peer_unavailable``).

On shutdown the producer is cancelled at once: it only asks for fetches, and it spends most of its
life in a sleep that does not watch the stop event. The consumer finishes the result it is handling
(a markov write) for up to ``grace`` seconds and takes no other; one idle on the queue is cancelled
at once. Results still queued are dropped: nothing here is destructive, so they are fetched again
on the next sweep.

Which loops run follows ``general.include`` (``markov``), so a pod that leaves it off runs none.
'''
from asyncio import Event, Queue, Task, create_task, gather, wait
from functools import partial
from logging import Logger
from typing import Awaitable, Callable

from opentelemetry.metrics import Observation

from discord_core.clients.dispatch_client_base import DispatchClientBase
from discord_core.types.dispatch_request import FetchChannelHistoryRequest, FetchGuildEmojisRequest
from discord_core.types.dispatch_result import ChannelHistoryResult, GuildEmojisResult
from discord_core.utils.common import is_peer_unavailable, return_loop_runner
from discord_core.utils.loop_health import LOOP_HEALTH, health_aware_queue_get
from discord_core.utils.otel import (AttributeNaming, METER_PROVIDER, MetricNaming, capture_span_context,
                                     create_observable_gauge, loop_heartbeat_observations)

from discord_db.clients.loop_lease_client import LoopLeaseClient
from discord_db.loop_logic.markov import MarkovLoop
from discord_db.types.loop_config import MarkovConfig

# The cog name the dispatch client keys the markov result queue by, as the gateway's cog had it.
COG_MARKOV = 'markov'

# The budget the consumer gets to finish the result it holds on shutdown.
DEFAULT_DRAIN_SECONDS = 10.0

# The lease the replica that runs a scan holds; one name, so one scan at a time across replicas.
LEASE_MARKOV = 'markov_scan'

# LoopHealth registry keys and heartbeat background_job values, unchanged by the move.
LOOP_MARKOV_CHECK = 'markov_check'
LOOP_MARKOV_RESULT = 'markov_result'


class DispatchLoopPair:
    '''One producer loop and the consumer of the results it asks the dispatcher for.'''

    def __init__(self, dispatcher: DispatchClientBase, logger: Logger, cog_name: str, check_job: str,
                 result_job: str, sleep_interval: float, request: Callable[[], Awaitable[None]],
                 process: Callable[[object], Awaitable[None]], description: str,
                 grace: float = DEFAULT_DRAIN_SECONDS):
        self.dispatcher = dispatcher
        self.logger = logger
        self.cog_name = cog_name
        self.check_job = check_job
        self.result_job = result_job
        self.sleep_interval = sleep_interval
        self.request = request
        self.process = process
        self.description = description
        self.grace = grace
        self.queue: Queue | None = None
        self.tasks: list[Task] = []
        # The consumer checks _stopping between results. _waiting is True while it is blocked on
        # the queue rather than handling a result: the only point at which cancelling it loses nothing.
        self._stopping = False
        self._waiting = False
        self._stop_event: Event | None = None

    # What ``return_loop_runner`` asks of a bot, for a pod that has none: ready now, closed on stop.
    async def wait_until_ready(self) -> None:
        '''There is no cache to wait for.'''

    def is_closed(self) -> bool:
        '''True once the pod has been asked to stop.'''
        return self._stop_event is not None and self._stop_event.is_set()

    def _queue_depth(self, _options):
        '''Depth of the dispatch result queue: it climbs if the consumer stalls or dies.'''
        return [Observation(self.queue.qsize() if self.queue else 0, attributes={
            AttributeNaming.BACKGROUND_JOB.value: self.result_job,
            AttributeNaming.RESULT_TYPE.value: 'dispatch',
        })]

    async def _result_loop(self, health) -> None:
        while not self._stopping:
            self._waiting = True
            try:
                result = await health_aware_queue_get(self.queue, health)
            finally:
                self._waiting = False
            try:
                await self.process(result)
                health.record_success()
            except Exception:
                health.record_error()
                # A single bad result must not kill the consumer: the producer keeps filling the
                # queue, so a dead consumer leaks memory without limit. Log and take the next.
                self.logger.exception(f'{self.description} :: error processing dispatch result')

    def start(self, stop_event: Event) -> None:
        '''Register the queue, health and heartbeats and start both loops. Needs a running event loop.'''
        self.queue = self.dispatcher.register_cog_queue(self.cog_name)
        self._stopping = False
        self._stop_event = stop_event
        # The producer sleeps ``sleep_interval`` per iteration, so its staleness window is sized
        # from that cadence rather than the process default, or it would read as stalled between runs.
        check_health = LOOP_HEALTH.register_for_interval(self.check_job, self.sleep_interval)
        result_health = LOOP_HEALTH.register(self.result_job)
        for job, description in ((self.check_job, f'{self.description} loop heartbeat'),
                                 (self.result_job, f'{self.description} result loop heartbeat')):
            create_observable_gauge(METER_PROVIDER, MetricNaming.HEARTBEAT.value,
                                    partial(loop_heartbeat_observations, job), description)
        create_observable_gauge(METER_PROVIDER, MetricNaming.RESULT_QUEUE_DEPTH.value, self._queue_depth,
                                f'{self.description} dispatch result queue depth')
        self.tasks = [
            create_task(return_loop_runner(self.request, self, self.logger,
                                           continue_exceptions=TimeoutError, health=check_health,
                                           peer_unavailable=is_peer_unavailable)()),
            create_task(self._result_loop(result_health)),
        ]

    async def stop(self) -> None:
        '''Cancel the producer, let the consumer finish the result it holds, then cancel it.'''
        if self.tasks:
            producer, consumer = self.tasks
            self._stopping = True
            producer.cancel()
            if self._waiting:
                consumer.cancel()
            _, unfinished = await wait([consumer], timeout=self.grace)
            if unfinished:
                self.logger.warning(f'{self.description} result loop :: drain budget of {self.grace:.0f}s '
                                    'spent, cancelling 1 task(s) mid-work')
                consumer.cancel()
            await gather(producer, consumer, return_exceptions=True)
        # A deliberate stop is not a wedge: do not let a draining pod fail its own liveness probe.
        LOOP_HEALTH.mark_stopped(self.check_job, self.result_job)
        self.tasks = []


def history_requester(dispatcher: DispatchClientBase, cog_name: str):
    '''The loops' ``request_history``: ask for a channel's history, the answer lands on the cog's queue.'''
    async def request(guild_id: int, channel_id: int, limit: int = 100, after=None,
                      after_message_id: int | None = None, oldest_first: bool = True) -> None:
        await dispatcher.submit_request(FetchChannelHistoryRequest(
            guild_id=guild_id, channel_id=channel_id, limit=limit, after=after,
            after_message_id=after_message_id, oldest_first=oldest_first, cog_name=cog_name,
            span_context=capture_span_context()))
    return request


def emojis_requester(dispatcher: DispatchClientBase, cog_name: str):
    '''The markov loop's ``request_emojis``.'''
    async def request(guild_id: int, max_retries: int = 3) -> None:
        await dispatcher.submit_request(FetchGuildEmojisRequest(
            guild_id=guild_id, cog_name=cog_name, max_retries=max_retries,
            span_context=capture_span_context()))
    return request


def build_dispatch_loops(settings: dict, dispatcher: DispatchClientBase, markov_store,
                         lease: LoopLeaseClient, logger: Logger) -> list[DispatchLoopPair]:
    '''The loops the shared config turns on (``general.include``), each validated against its own section.'''
    include = settings.get('general', {}).get('include', {})
    loops = []
    if include.get('markov', False):
        config = MarkovConfig.model_validate(settings.get('markov', {}))
        markov = MarkovLoop(logger, markov_store, config.loop_sleep_interval, config.message_check_limit,
                            config.history_retention_days, {}, emojis_requester(dispatcher, COG_MARKOV),
                            history_requester(dispatcher, COG_MARKOV),
                            # Held for about the sleep interval and left to expire, so one replica
                            # scans per interval.
                            lambda: lease.acquire(LEASE_MARKOV, config.loop_sleep_interval))

        async def process_markov(result) -> None:
            if isinstance(result, GuildEmojisResult):
                await markov.process_emojis_result(result)
            elif isinstance(result, ChannelHistoryResult):
                await markov.process_history_result(result)

        loops.append(DispatchLoopPair(dispatcher, logger, COG_MARKOV, LOOP_MARKOV_CHECK, LOOP_MARKOV_RESULT,
                                      config.loop_sleep_interval, markov.request, process_markov, 'Markov'))
    return loops
