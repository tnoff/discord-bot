'''Unit tests for SearchTrackQueue: one MediaRequest per item, ordered by index, either subclass surviving Redis.'''
import fakeredis.aioredis
import pytest

from discord_core.clients.redis_client import RedisManager
from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.types.search import SearchResult

from discord_search.workers.search_track_queue import SearchTrackQueue


def make_track(uuid, request_cls=MediaRequest, **extra):
    return request_cls(guild_id=1, channel_id=2, requester_name='Ada', requester_id=3, uuid=uuid,
                       search_result=SearchResult(search_type=SearchType.SEARCH, raw_search_string='a song'), **extra)


def make_queue():
    return SearchTrackQueue(RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True)))


@pytest.mark.asyncio
async def test_a_track_is_stored_once_per_uuid():
    queue = make_queue()
    assert await queue.put_track(make_track('request.a'), 0) is True
    assert await queue.put_track(make_track('request.a'), 0) is False
    assert await queue.depth() == (1, 0)


@pytest.mark.asyncio
async def test_tracks_of_one_input_are_claimed_in_index_order():
    queue = make_queue()
    for index in (2, 0, 1):
        await queue.put_track(make_track(f'request.{index}'), index, submitted_at=100.0)
    order = []
    while (claimed := await queue.claim(60)) is not None:
        order.append(claimed[0].uuid)
    assert order == ['request.0', 'request.1', 'request.2']


@pytest.mark.asyncio
async def test_a_playlist_add_request_comes_back_as_one():
    queue = make_queue()
    await queue.put_track(make_track('request.p', PlaylistAddRequest, playlist_id=9), 0)
    request, _ = await queue.claim(60)
    assert isinstance(request, PlaylistAddRequest) and request.playlist_id == 9


@pytest.mark.asyncio
async def test_ack_and_release():
    queue = make_queue()
    await queue.put_track(make_track('request.a'), 0)
    _, claim = await queue.claim(60)
    await queue.release(claim)
    _, again = await queue.claim(60)
    assert again.deliveries == 1
    await queue.ack(again)
    assert await queue.depth() == (0, 0)
