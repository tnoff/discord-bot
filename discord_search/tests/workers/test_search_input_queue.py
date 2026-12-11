'''Unit tests for SearchInputQueue: the sink the HTTP server stores inputs through, and the claim side.'''
import fakeredis.aioredis
import pytest

from discord_core.clients.redis_client import RedisManager
from discord_core.types.search_input import SearchInputRequest

from discord_search.workers.search_input_queue import SearchInputQueue


def make_input(request_id='r1', **overrides):
    fields = {'request_id': request_id, 'guild_id': 1, 'channel_id': 2, 'requester_id': 3,
              'requester_name': 'Ada', 'bundle_uuid': 'b1', 'search': 'a song'}
    fields.update(overrides)
    return SearchInputRequest(**fields)


def make_queue():
    return SearchInputQueue(RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True)))


@pytest.mark.asyncio
async def test_submit_reports_a_repeated_request_id_as_a_duplicate():
    queue = make_queue()
    assert await queue.submit_input(make_input()) is False
    assert await queue.submit_input(make_input()) is True
    assert await queue.depth() == (1, 0)


@pytest.mark.asyncio
async def test_claim_returns_the_input_as_submitted():
    queue = make_queue()
    submitted = make_input(search='https://example.com/x', add_to_playlist=None)
    await queue.submit_input(submitted)
    request, claim = await queue.claim(120)
    assert request == submitted
    assert claim.deliveries == 1
    assert await queue.claim(120) is None


@pytest.mark.asyncio
async def test_ack_and_release():
    queue = make_queue()
    await queue.submit_input(make_input('a'))
    await queue.submit_input(make_input('b'))
    _, first = await queue.claim(120)
    await queue.ack(first)
    _, second = await queue.claim(120)
    await queue.release(second)
    assert await queue.depth() == (1, 0)
    request, again = await queue.claim(120)
    assert (request.request_id, again.deliveries) == ('b', 1)
