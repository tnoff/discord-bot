'''
The loop that carries a finished download to "queued for the player" (#1030).

A finished download is popped from the broker and handed to the guild's player. It used to run in
the gateway. It needs no Discord connection, only the clients this pod already holds and the player
reached through ``BrokerPlayerGateway``, so it runs here and the gateway only plays what the broker
has queued. The search pod routes its own resolved searches now (#1396), so there is no search-result
loop.

The pop is destructive: a result popped and then lost is gone. So shutdown lets an iteration in
flight finish (``stop`` waits ``grace`` seconds for the loop to see the stop event) and only then
cancels what is left.
'''
from asyncio import Event, Task, create_task, sleep
from functools import partial
from logging import Logger

from discord_core.exceptions import ExitEarlyException
from discord_core.interfaces.broker_client_protocol import BrokerClient
from discord_core.utils.common import is_peer_unavailable, return_loop_runner
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import (METER_PROVIDER, MetricNaming, create_observable_gauge,
                                     loop_heartbeat_observations)

from discord_commands.loop_logic.music_results import MusicResultsLoop
from discord_commands.workers.drain import drain_tasks

LOOP_PROCESS_DOWNLOAD_RESULTS = 'process_download_results'

# Idle wait between polls when the broker has nothing, so an empty queue is not a busy spin
# against a remote GET /results/next.
BROKER_POLL_INTERVAL_SECONDS = 1.0
SHUTDOWN_GRACE_SECONDS = 5.0


class StopEventBot:
    '''What ``return_loop_runner`` asks of a bot, for a pod that has none: ready now, closed on stop.'''

    def __init__(self, stop_event: Event):
        self.stop_event = stop_event

    async def wait_until_ready(self) -> None:
        '''There is no cache to wait for.'''

    def is_closed(self) -> bool:
        '''True once the pod has been asked to stop.'''
        return self.stop_event.is_set()


class ResultLoops:
    '''Runs the download-result loop for the pod.'''

    def __init__(self, broker_client: BrokerClient, results: MusicResultsLoop, logger: Logger,
                 poll_interval: float = BROKER_POLL_INTERVAL_SECONDS,
                 grace: float = SHUTDOWN_GRACE_SECONDS):
        self.broker_client = broker_client
        self.results = results
        self.logger = logger
        self.poll_interval = poll_interval
        self.grace = grace
        self.stop_event: Event | None = None
        self.tasks: list[Task] = []

    async def process_download_results(self) -> None:
        '''One iteration: pop one finished download and hand it to the player or the playlist add.'''
        if self.stop_event.is_set():
            raise ExitEarlyException('Shutdown called, exiting early')
        result = await self.broker_client.next_result()
        if result is None:
            await sleep(self.poll_interval)
            return
        await self.results.process_download_result(result)

    def start(self, stop_event: Event) -> None:
        '''Register the loop's health and heartbeat and start it. Needs a running event loop.'''
        self.stop_event = stop_event
        bot = StopEventBot(stop_event)
        health = LOOP_HEALTH.register(LOOP_PROCESS_DOWNLOAD_RESULTS)
        create_observable_gauge(METER_PROVIDER, MetricNaming.HEARTBEAT.value,
                                partial(loop_heartbeat_observations, LOOP_PROCESS_DOWNLOAD_RESULTS),
                                'Download result processing loop heartbeat')
        self.tasks.append(create_task(return_loop_runner(
            self.process_download_results, bot, self.logger, health=health,
            peer_unavailable=is_peer_unavailable)()))

    async def stop(self) -> None:
        '''Let the loop finish the iteration it is in, then cancel it if it did not.'''
        if not self.tasks:
            return
        await drain_tasks(self.tasks, self.grace, self.logger, 'ResultLoops')
        # A deliberate stop is not a wedge: do not let a draining pod fail its own liveness probe.
        LOOP_HEALTH.mark_stopped(LOOP_PROCESS_DOWNLOAD_RESULTS)
        self.tasks = []
