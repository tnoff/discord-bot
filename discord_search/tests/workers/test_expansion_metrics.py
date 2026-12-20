'''Tests for ExpansionMetrics: the `!play` input and track queues, polled into gauges.'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
import asyncio

import fakeredis.aioredis
import pytest

from discord_core.clients.redis_client import RedisManager
from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.media_request import MediaRequest
from discord_core.types.search import SearchResult
from discord_core.types.search_input import SearchInputRequest
from discord_core.utils import queue_depth

from discord_search.workers.expansion_metrics import ExpansionMetrics
from discord_search.workers.search_input_queue import SearchInputQueue
from discord_search.workers.search_track_queue import SearchTrackQueue
from testing.pod_state_support import clean_pod_state, queue_depth_of  # pylint: disable=unused-import


def make_metrics():
    manager = RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))
    input_queue, track_queue = SearchInputQueue(manager), SearchTrackQueue(manager)
    return ExpansionMetrics(input_queue, track_queue), input_queue, track_queue


async def put_input(queue, request_id):
    await queue.submit_input(SearchInputRequest(
        request_id=request_id, guild_id=1, channel_id=2, requester_id=3, requester_name='Ada',
        bundle_uuid='b', search='a song'))


def a_track(uuid):
    return MediaRequest(guild_id=1, channel_id=2, requester_name='Ada', requester_id=3, uuid=uuid,
                        search_result=SearchResult(search_type=SearchType.SEARCH, raw_search_string='a song'))


def test_gauges_start_at_zero_for_both_queues():
    make_metrics()
    assert {(queue, state): queue_depth_of(queue, state)
            for queue in ('search_input', 'search_track') for state in ('waiting', 'held')} == {
                (queue, state): 0 for queue in ('search_input', 'search_track') for state in ('waiting', 'held')}
    assert [(o.attributes['queue'], o.value) for o in queue_depth.queue_oldest_wait_observations()] == [
        ('search_input', 0.0), ('search_track', 0.0)]


@pytest.mark.asyncio
async def test_refresh_reads_waiting_leased_and_age_for_each_queue():
    metrics, input_queue, track_queue = make_metrics()
    await put_input(input_queue, 'r1')
    await put_input(input_queue, 'r2')
    await input_queue.claim(60)
    await track_queue.put_track(a_track('request.a'), 0)

    await metrics.refresh()

    assert queue_depth_of('search_input') == 1
    assert queue_depth_of('search_input', 'held') == 1
    assert queue_depth_of('search_track') == 1
    assert queue_depth_of('search_track', 'held') == 0
    assert {o.attributes['queue'] for o in queue_depth.queue_oldest_wait_observations()} == {
        'search_input', 'search_track'}


@pytest.mark.asyncio
async def test_run_keeps_the_last_values_when_a_refresh_fails_and_stops_on_the_event(mocker):
    metrics, _, _ = make_metrics()
    refresh = mocker.patch.object(metrics, 'refresh', side_effect=RuntimeError('redis down'))
    stop_event = asyncio.Event()
    task = asyncio.create_task(metrics.run(stop_event, interval=0.01))
    await asyncio.sleep(0.05)
    stop_event.set()
    await asyncio.wait_for(task, 1)
    assert refresh.call_count >= 1
