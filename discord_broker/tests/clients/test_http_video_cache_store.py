'''HttpVideoCacheStore, tested against the database contract and nothing else.

Served by a `ContractStub` built from `testing/contracts/database.py`: each call sends a body the contract accepts (a
violation fails the test) and every declared reply becomes what the broker expects. The db pod is not needed; the round
trip over a real catalog is tests/integration/broker_to_db/.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
from pathlib import Path

import pytest

from discord_core.cogs.music_helpers.common import SearchType
from discord_core.exceptions import DatabaseUnavailable
from discord_core.routes import database as database_routes
from discord_core.types.broker_responses import CachedDownload
from discord_core.types.media_download import MediaDownload, media_download_to_dict
from discord_core.types.media_request import MediaRequest
from discord_core.types.search import SearchResult
from discord_core.types.video_cache import VideoCacheEntry

from discord_broker.clients.http_video_cache_store import HttpVideoCacheStore

from testing.contracts.stub import serving
from testing.db_client_support import answering, failing

ROUTES = database_routes.VIDEO_CACHE.routes
URL = 'https://foo.example/one'


def _client(tc) -> HttpVideoCacheStore:
    return HttpVideoCacheStore(str(tc.make_url('')), session=tc.session)


def _request() -> MediaRequest:
    return MediaRequest(guild_id=9, channel_id=2, requester_id=3, requester_name='req',
                        search_result=SearchResult(search_type=SearchType.DIRECT, raw_search_string=URL))


def _download(request: MediaRequest) -> MediaDownload:
    download = MediaDownload(Path('/cache/one.pcm'), {'id': 'one', 'title': 'a track', 'webpage_url': URL,
                                                       'uploader': 'u', 'duration': 120, 'extractor': 'youtube'},
                             request)
    download.file_size_bytes = 5
    return download


@pytest.mark.asyncio
async def test_a_finished_download_crosses_with_its_request():
    '''The download and the request it was made from go in one body: the far side has no other copy of the request.'''
    request = _request()
    download = _download(request)
    stub = answering(ROUTES['iterate_file'], True)
    async with serving(stub) as tc:
        assert await _client(tc).iterate_file(download) is True
    assert stub.calls_to(ROUTES['iterate_file']) == [{'media_download': media_download_to_dict(download)}]


@pytest.mark.asyncio
async def test_a_hit_keeps_the_callers_request():
    '''The reply is rebuilt around the request the caller asked with, not an equal copy with a fresh uuid.'''
    request = _request()
    sent = _download(request)
    stub = answering(ROUTES['get_webpage_url_item'], CachedDownload(**media_download_to_dict(sent)))
    async with serving(stub) as tc:
        hit = await _client(tc).get_webpage_url_item(request)
    assert hit.media_request is request
    assert (hit.title, hit.webpage_url, hit.duration, hit.file_size_bytes) == ('a track', URL, 120, 5)
    assert hit.file_path == Path('/cache/one.pcm')
    assert stub.calls_to(ROUTES['get_webpage_url_item']) == [{'media_request': request.model_dump(mode='json')}]


@pytest.mark.asyncio
async def test_a_miss_is_none():
    '''A null result is the miss answer, not an error.'''
    stub = answering(ROUTES['get_webpage_url_item'], None)
    async with serving(stub) as tc:
        assert await _client(tc).get_webpage_url_item(_request()) is None


@pytest.mark.asyncio
@pytest.mark.parametrize('ids, paths, expected', [
    ([1, 2, 3], None, {'video_cache_ids': [1, 2, 3], 'base_paths': []}),
    ([1], ['a/b.pcm'], {'video_cache_ids': [1], 'base_paths': ['a/b.pcm']}),
    ([], ['a/b.pcm'], {'video_cache_ids': [], 'base_paths': ['a/b.pcm']}),
])
async def test_removal_is_one_request_with_ids_and_keys(ids, paths, expected):
    '''The whole batch crosses in one call, the object keys beside the ids.'''
    stub = answering(ROUTES['remove_video_cache'], True)
    async with serving(stub) as tc:
        assert await _client(tc).remove_video_cache(ids, paths) is True
    assert stub.calls_to(ROUTES['remove_video_cache']) == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize('evict_all', [False, True])
async def test_ready_remove_sends_whether_to_evict_everything(evict_all):
    '''`evict_all` is an action request and always crosses, never inferred from an absent key.'''
    stub = answering(ROUTES['ready_remove'], True)
    async with serving(stub) as tc:
        assert await _client(tc).ready_remove(evict_all=evict_all) is True
    assert stub.calls_to(ROUTES['ready_remove']) == [{'evict_all': evict_all}]


@pytest.mark.asyncio
async def test_deletable_entries_are_cache_entries():
    '''The flagged rows come back as VideoCacheEntry values.'''
    entry = VideoCacheEntry(id=1, video_url=URL, title='a track', count=2, ready_for_deletion=True)
    stub = answering(ROUTES['get_deletable_entries'], [entry])
    async with serving(stub) as tc:
        assert await _client(tc).get_deletable_entries() == [entry]


@pytest.mark.asyncio
async def test_the_count_is_read_from_the_reply():
    '''A route with no arguments is called with an empty body and its number is returned.'''
    stub = answering(ROUTES['get_cache_count'], 7)
    async with serving(stub) as tc:
        assert await _client(tc).get_cache_count() == 7
    assert stub.calls_to(ROUTES['get_cache_count']) == [{}]


@pytest.mark.asyncio
@pytest.mark.parametrize('size, expected', [
    (None, {'guild_id': 9, 'cache_key': 'cache/a/a.mp3', 'size_bytes': None}),
    (10, {'guild_id': 9, 'cache_key': 'cache/a/a.mp3', 'size_bytes': 10}),
])
async def test_a_link_is_a_guild_a_key_and_a_size_when_known(size, expected):
    '''The size crosses when the caller has it, and as null when it does not.'''
    stub = answering(ROUTES['touch_link'], True)
    async with serving(stub) as tc:
        assert await _client(tc).touch_link(9, 'cache/a/a.mp3', size_bytes=size) is True
    assert stub.calls_to(ROUTES['touch_link']) == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize('evict_all', [False, True])
async def test_evict_links_returns_the_keys_dropped(evict_all):
    '''`evict_all` always crosses; the answer is the keys whose links went.'''
    stub = answering(ROUTES['evict_links'], ['cache/a/a.mp3'])
    async with serving(stub) as tc:
        assert await _client(tc).evict_links(evict_all=evict_all) == ['cache/a/a.mp3']
    assert stub.calls_to(ROUTES['evict_links']) == [{'evict_all': evict_all}]


@pytest.mark.asyncio
async def test_links_exist_sends_the_whole_batch_and_returns_what_is_linked():
    '''One request for any number of keys; only the still-linked ones come back.'''
    stub = answering(ROUTES['links_exist'], ['cache/a/a.mp3'])
    async with serving(stub) as tc:
        assert await _client(tc).links_exist(['cache/a/a.mp3', 'cache/b/a.mp3']) == ['cache/a/a.mp3']
    assert stub.calls_to(ROUTES['links_exist']) == [{'cache_keys': ['cache/a/a.mp3', 'cache/b/a.mp3']}]


@pytest.mark.asyncio
async def test_remove_links_returns_how_many_were_dropped():
    '''The count of links dropped is the answer.'''
    stub = answering(ROUTES['remove_links'], 2)
    async with serving(stub) as tc:
        assert await _client(tc).remove_links(['cache/a/a.mp3']) == 2
    assert stub.calls_to(ROUTES['remove_links']) == [{'cache_keys': ['cache/a/a.mp3']}]


@pytest.mark.asyncio
async def test_a_failure_is_unavailable_and_asked_once():
    '''The pod's error body is re-raised as DatabaseUnavailable and, being a 200, is not retried.'''
    stub = failing(ROUTES['get_cache_count'])
    async with serving(stub) as tc:
        with pytest.raises(DatabaseUnavailable, match='OperationalError'):
            await _client(tc).get_cache_count()
    assert len(stub.calls_to(ROUTES['get_cache_count'])) == 1
