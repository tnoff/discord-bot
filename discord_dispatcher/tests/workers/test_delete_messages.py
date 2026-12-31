'''Tests for the dispatcher's delete-messages loop (docs/cogs/delete_messages.md).'''
import asyncio
from datetime import datetime, timedelta, timezone
from logging import getLogger
from unittest.mock import AsyncMock

import fakeredis.aioredis
import pytest
from pydantic import ValidationError

from discord_core.clients.redis_client import RedisManager
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase

from discord_dispatcher.workers.delete_messages import (
    LOOP_DELETE_MESSAGE_CHECK, SCAN_LOCK_KEY, DeleteMessagesConfig, DeleteMessagesLoop, RedisScanLock, ScanLock,
)
from discord_dispatcher.workers.delete_schedule import delete_member

from testing.fakes.asyncio_delete_schedule import AsyncioDeleteSchedule
from testing.tracing_support import record_spans

LOGGER = getLogger('test')
NOW = datetime.now(timezone.utc)


class FakeScanLock(ScanLock):
    '''A lock this replica holds, or does not.'''

    def __init__(self, held_elsewhere=False):
        self.held_elsewhere = held_elsewhere
        self.ttls = []

    async def acquire(self, ttl_seconds: float) -> bool:
        self.ttls.append(ttl_seconds)
        return not self.held_elsewhere


def message(message_id, age_days):
    '''One entry of a history result, as the dispatcher's fetch returns it (JSON-safe).'''
    return {'id': message_id, 'content': 'x', 'author_bot': False,
            'created_at': (NOW - timedelta(days=age_days)).isoformat()}


def history(*messages, channel_id=2):
    return {'guild_id': 1, 'channel_id': channel_id, 'after_message_id': None, 'messages': list(messages)}


def make_config(**kwargs):
    kwargs.setdefault('discord_channels', [{'server_id': 1, 'channel_id': 2, 'delete_after': 7}])
    kwargs.setdefault('loop_sleep_interval', 0.01)
    return DeleteMessagesConfig.model_validate(kwargs)


def make_loop(fetch, config=None, lock=None):
    schedule = AsyncioDeleteSchedule()
    return DeleteMessagesLoop(LOGGER, config or make_config(), fetch, schedule, lock or FakeScanLock()), schedule


def test_config_defaults():
    config = make_config()
    assert (config.max_deletes_per_check, config.discord_channels[0].delete_after) == (25, 7)
    assert DeleteMessagesConfig(discord_channels=[]).loop_sleep_interval == 300.0


def test_config_needs_its_channels():
    with pytest.raises(ValidationError):
        DeleteMessagesConfig.model_validate({})


def test_config_rejects_a_zero_check_cap_and_interval():
    with pytest.raises(ValidationError):
        make_config(max_deletes_per_check=0)
    with pytest.raises(ValidationError):
        make_config(loop_sleep_interval=0)


@pytest.mark.asyncio
async def test_scan_schedules_old_messages_for_immediate_deletion():
    fetch = AsyncMock(return_value=history(message(10, 8), message(11, 30), message(12, 1)))
    loop, schedule = make_loop(fetch)
    await loop.scan()
    # The one inside the 7 day cutoff is left alone, the others are due now.
    assert schedule.pending() == {delete_member(1, 2, 10), delete_member(1, 2, 11)}
    claimed = await schedule.claim_due(10, 60)
    assert {entry.message_id for entry in claimed} == {10, 11}


@pytest.mark.asyncio
async def test_a_scan_is_a_span_marked_with_the_loop_it_belongs_to(mocker):
    '''The marker of a pass of a loop is the loop's own name, as `worker_healthy` reports it.'''
    exporter = record_spans(mocker)
    loop, _ = make_loop(AsyncMock(return_value=history()))
    await loop.scan()
    spans = {span.name: span for span in exporter.get_finished_spans()}
    assert spans['delete_messages.check'].attributes['worker'] == LOOP_DELETE_MESSAGE_CHECK
    assert 'worker' not in spans['delete_messages.channel_check'].attributes


@pytest.mark.asyncio
async def test_scan_reads_from_the_cutoff_back_newest_first():
    fetch = AsyncMock(return_value=history())
    loop, _schedule = make_loop(fetch, make_config(discord_channels=[{'server_id': 1, 'channel_id': 2, 'delete_after': 3}]))
    before = datetime.now(timezone.utc) - timedelta(days=3)
    await loop.scan()
    payload = fetch.await_args.args[0]
    assert (payload['guild_id'], payload['channel_id'], payload['limit'], payload['oldest_first']) == (1, 2, 100, False)
    assert abs(datetime.fromisoformat(payload['before']) - before) < timedelta(seconds=5)


@pytest.mark.asyncio
async def test_each_channel_has_its_own_cutoff():
    fetch = AsyncMock(side_effect=[history(message(10, 2), channel_id=2), history(message(20, 2), channel_id=4)])
    config = make_config(discord_channels=[{'server_id': 1, 'channel_id': 2, 'delete_after': 1},
                                           {'server_id': 1, 'channel_id': 4, 'delete_after': 5}])
    loop, schedule = make_loop(fetch, config)
    await loop.scan()
    assert schedule.pending() == {delete_member(1, 2, 10)}


@pytest.mark.asyncio
async def test_a_backlog_is_worked_down_oldest_first_up_to_the_cap():
    fetch = AsyncMock(return_value=history(*(message(100 + i, 20 - i) for i in range(5))))
    loop, schedule = make_loop(fetch, make_config(max_deletes_per_check=2))
    await loop.scan()
    # Snowflake ids grow with time: 100 and 101 are the two oldest.
    assert schedule.pending() == {delete_member(1, 2, 100), delete_member(1, 2, 101)}


@pytest.mark.asyncio
async def test_a_failed_fetch_does_not_stop_the_other_channels():
    fetch = AsyncMock(side_effect=[RuntimeError('missing access'), history(message(20, 9), channel_id=4)])
    config = make_config(discord_channels=[{'server_id': 1, 'channel_id': 2}, {'server_id': 1, 'channel_id': 4}])
    loop, schedule = make_loop(fetch, config)
    await loop.scan()
    assert schedule.pending() == {delete_member(1, 4, 20)}


@pytest.mark.asyncio
async def test_scan_skips_when_another_replica_holds_the_lock():
    fetch = AsyncMock(return_value=history(message(10, 8)))
    lock = FakeScanLock(held_elsewhere=True)
    loop, schedule = make_loop(fetch, make_config(loop_sleep_interval=30), lock)
    await loop.scan()
    fetch.assert_not_awaited()
    assert schedule.pending() == set()
    assert lock.ttls == [30]


@pytest.mark.asyncio
async def test_scanning_twice_schedules_each_message_once():
    fetch = AsyncMock(return_value=history(message(10, 8)))
    loop, schedule = make_loop(fetch)
    await loop.scan()
    await loop.scan()
    assert len(await schedule.claim_due(10, 60)) == 1


@pytest.mark.asyncio
async def test_run_scans_each_interval_and_survives_an_error():
    loop, _schedule = make_loop(AsyncMock())
    loop.scan = AsyncMock(side_effect=[RuntimeError('redis blip'), None, None])
    task = asyncio.create_task(loop.run())
    for _ in range(100):
        if loop.scan.await_count >= 3:
            break
        await asyncio.sleep(0.01)
    assert loop.scan.await_count >= 3
    assert not task.done()
    assert LOOP_HEALTH.get(LOOP_DELETE_MESSAGE_CHECK).status == 'ok'
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    # Cancelling it does not mark it stopped; the pod's drain does, for the probe and the gauge alike.
    assert LOOP_HEALTH.get(LOOP_DELETE_MESSAGE_CHECK).status == 'ok'
    POD_LIFECYCLE.advance(Phase.DRAINING)
    assert LOOP_HEALTH.get(LOOP_DELETE_MESSAGE_CHECK).status == 'stopped'


@pytest.mark.asyncio
async def test_redis_scan_lock_lets_one_replica_in_until_it_expires():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    first = RedisScanLock(RedisManager.from_client(client))
    second = RedisScanLock(RedisManager.from_client(client))
    assert await first.acquire(0.05) is True
    assert await second.acquire(0.05) is False
    assert await client.pttl(SCAN_LOCK_KEY) > 0
    await asyncio.sleep(0.1)
    assert await second.acquire(0.05) is True


def test_scan_lock_key_is_in_the_dispatchers_namespace():
    assert SCAN_LOCK_KEY == 'discord_bot:dispatch:delete_messages_scan'
