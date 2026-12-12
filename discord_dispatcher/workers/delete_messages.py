'''
The delete-messages loop (docs/delete_messages.md), run by the dispatcher (#1351).

On a timer, read each configured channel's history and schedule every message past its cutoff for
immediate deletion in the ``DeleteSchedule``. The dispatcher's delete sweeper, which runs in every
replica, does the deleting. Scheduling a message twice replaces its entry, so a repeated scan or an
old and a new loop overlapping during a rollout is harmless.

Every replica runs the loop, but only one scans per interval: a ``SET NX PX`` lock in the
dispatcher's own namespace. The lock is not needed for correctness, only so replicas don't all
fetch the same history every interval.

Anything already scheduled is durable, and a half-finished scan is redone on the next interval, so
the loop task can be cancelled at once on shutdown.
'''
import asyncio
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from functools import partial
from logging import Logger
from typing import Awaitable, Callable

from pydantic import BaseModel, Field

from discord_core.clients.redis_client import RedisManager
from discord_core.types.results import ChannelHistoryResultBody
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import (METER_PROVIDER, MetricNaming, async_otel_span_wrapper,
                                     create_observable_gauge, loop_heartbeat_observations)

from discord_dispatcher.workers.delete_schedule import DeleteSchedule

# Default for deleting messages after X days
DELETE_AFTER_DEFAULT = 7
# Most deletes one channel scan may schedule. A channel with a long backlog drains over several
# scans instead of flooding Discord's per-channel delete rate limit.
MAX_DELETES_PER_CHECK_DEFAULT = 25
# Messages read per channel per scan.
HISTORY_LIMIT = 100

# LoopHealth registry key / heartbeat background_job value, unchanged by the move from the commands pod.
LOOP_DELETE_MESSAGE_CHECK = 'delete_message_check'

SCAN_LOCK_KEY = 'discord_bot:dispatch:delete_messages_scan'

# (payload) -> ChannelHistoryResultBody as a dict; the dispatcher's own history fetch.
FetchHistory = Callable[[dict], Awaitable[dict]]


class DiscordChannelConfig(BaseModel):
    '''Discord channel configuration for message deletion'''
    server_id: int
    channel_id: int
    delete_after: int = DELETE_AFTER_DEFAULT


class DeleteMessagesConfig(BaseModel):
    '''Delete messages configuration'''
    loop_sleep_interval: float = Field(default=300.0, gt=0)
    # Per channel, per check: see DeleteMessagesLoop.
    max_deletes_per_check: int = Field(default=MAX_DELETES_PER_CHECK_DEFAULT, ge=1)
    discord_channels: list[DiscordChannelConfig]


class ScanLock(ABC):
    '''Lets one replica scan per interval.'''

    @abstractmethod
    async def acquire(self, ttl_seconds: float) -> bool:
        '''Take the lock for *ttl_seconds*; False if another replica holds it.'''


class RedisScanLock(ScanLock):
    '''ScanLock backed by ``SET NX PX``.'''

    def __init__(self, manager: RedisManager, key: str = SCAN_LOCK_KEY):
        self._manager = manager
        self._key = key

    async def acquire(self, ttl_seconds: float) -> bool:
        return bool(await self._manager.client.set(self._key, '1', nx=True, px=max(1, int(ttl_seconds * 1000))))


class DeleteMessagesLoop:
    '''Sleep, scan every configured channel, schedule what is past its cutoff.'''

    def __init__(self, logger: Logger, config: DeleteMessagesConfig, fetch_history: FetchHistory,
                 delete_schedule: DeleteSchedule, scan_lock: ScanLock):
        self.logger = logger
        self.config = config
        self.fetch_history = fetch_history
        self.delete_schedule = delete_schedule
        self.scan_lock = scan_lock

    async def run(self) -> None:
        '''Loop until cancelled. An error in one iteration is logged and the next one still runs.'''
        # The loop sleeps ``loop_sleep_interval`` per iteration, so its staleness window is sized
        # from that cadence rather than the process default, or it would read as stalled between runs.
        health = LOOP_HEALTH.register_for_interval(LOOP_DELETE_MESSAGE_CHECK, self.config.loop_sleep_interval)
        create_observable_gauge(METER_PROVIDER, MetricNaming.HEARTBEAT.value,
                                partial(loop_heartbeat_observations, LOOP_DELETE_MESSAGE_CHECK),
                                'Delete message loop heartbeat')
        try:
            while True:
                await asyncio.sleep(self.config.loop_sleep_interval)
                try:
                    await self.scan()
                    health.record_success()
                except Exception:
                    health.record_error()
                    self.logger.exception('DeleteMessages :: error during scan')
        finally:
            # A deliberate stop is not a wedge: do not let a draining pod fail its own liveness probe.
            LOOP_HEALTH.mark_stopped(LOOP_DELETE_MESSAGE_CHECK)

    async def scan(self) -> None:
        '''One iteration: take the scan lock, then check each channel.'''
        if not await self.scan_lock.acquire(self.config.loop_sleep_interval):
            self.logger.debug('DeleteMessages :: another replica holds the scan lock, skipping')
            return
        async with async_otel_span_wrapper('delete_messages.check'):
            for channel in self.config.discord_channels:
                await self._check_channel(channel)

    async def _check_channel(self, channel: DiscordChannelConfig) -> None:
        '''Read one channel's messages older than its cutoff and schedule them for deletion.'''
        cutoff = datetime.now(timezone.utc) - timedelta(days=channel.delete_after)
        async with async_otel_span_wrapper('delete_messages.channel_check',
                                           attributes={'discord.channel': channel.channel_id,
                                                       'discord.guild': channel.server_id}):
            self.logger.debug(f'Checking Channel ID {channel.channel_id}')
            try:
                # Newest first from the cutoff back, so a busy channel can't fill the page with
                # messages that are too new.
                result = await self.fetch_history({
                    'guild_id': channel.server_id, 'channel_id': channel.channel_id, 'limit': HISTORY_LIMIT,
                    'before': cutoff.isoformat(), 'oldest_first': False,
                })
            except Exception as exc:
                # One bad channel (deleted, missing access) must not stop the others being checked.
                self.logger.error(f'DeleteMessages :: Failed to fetch history for channel {channel.channel_id} '
                                  f'in server {channel.server_id}: {exc}', exc_info=True)
                return
            # Oldest first, so a backlog larger than the cap is worked down from the old end.
            messages = ChannelHistoryResultBody.model_validate(result).messages
            old = sorted((m for m in messages if m.created_at < cutoff), key=lambda m: m.id)
            if len(old) > self.config.max_deletes_per_check:
                self.logger.info(
                    f'DeleteMessages :: Hit the limit of {self.config.max_deletes_per_check} deletes for channel '
                    f'{channel.channel_id} in server {channel.server_id}, the rest wait for the next check')
                old = old[:self.config.max_deletes_per_check]
            for message in old:
                self.logger.info(f'Deleting message id {message.id}, in channel {channel.channel_id}, '
                                 f'in server {channel.server_id}')
                await self.delete_schedule.schedule(channel.server_id, channel.channel_id, message.id, 0)
