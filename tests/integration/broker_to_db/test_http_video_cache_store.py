'''Tests for HttpVideoCacheStore — against a real DatabaseHttpServer.

Same shape and reasoning as the three store groups before it: both halves go
through aiohttp's TestServer + TestClient, and the store behind the server is
the real VideoCacheClient on a real SQLite database, so what is asserted is that the two
implementations of one Protocol are interchangeable rather than that a fake
agrees with itself.

What is worth the round trip is the link table (#1571): a guild's link is made, found, evicted over its limit and
removed through the real server and the real SQLite-backed client.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
from functools import partial
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.media_download import MediaDownload
from discord_core.types.media_request import MediaRequest
from discord_core.types.search import SearchResult

from discord_broker.clients.http_video_cache_store import HttpVideoCacheStore
from discord_db.cogs.music_helpers.video_cache_client import VideoCacheClient
from discord_db.servers.database_server import DatabaseHttpServer

from testing.fakes.recording_store import RecordingStoreBase
from testing.db_helpers import fake_engine  #pylint:disable=unused-import
from testing.db_helpers import async_mock_session
from testing.api_paths import under

GUILD_ID = 909
MAX_CACHE_FILES = 2


def _media_request(url: str = 'https://foo.example/one') -> MediaRequest:
    '''A DIRECT request whose resolved search string is the cache key.'''
    return MediaRequest(
        guild_id=GUILD_ID, channel_id=2, requester_id=3, requester_name='req',
        search_result=SearchResult(search_type=SearchType.DIRECT, raw_search_string=url),
    )


def _media_download(tmp_path: Path, media_request: MediaRequest,
                    title: str = 'a track') -> MediaDownload:
    '''A finished download pointing at a real file on disk.'''
    file_path = tmp_path / f'{title}.pcm'
    file_path.write_text('audio', encoding='utf-8')
    media_download = MediaDownload(file_path, {
        'id': f'id-{title}',
        'title': title,
        'webpage_url': media_request.search_result.resolved_search_string,
        'uploader': 'an uploader',
        'duration': 120,
        'extractor': 'youtube',
    }, media_request)
    media_download.file_size_bytes = file_path.stat().st_size
    return media_download


def _live_store(fake_engine, max_cache_files: int = MAX_CACHE_FILES) -> VideoCacheClient:  #pylint:disable=redefined-outer-name
    '''The in-process store the server delegates to, on a real SQLite database.'''
    return VideoCacheClient(max_cache_files, partial(async_mock_session, fake_engine))


class _RecordingStore(RecordingStoreBase):
    '''VideoCacheStore stand-in that records calls and can fail on demand.'''

    async def iterate_file(self, media_download):
        self._record('iterate_file', media_download)
        return True

    async def get_webpage_url_item(self, media_request):
        self._record('get_webpage_url_item', media_request)

    async def remove_video_cache(self, video_cache_ids, base_paths=None):
        self._record('remove_video_cache', video_cache_ids, base_paths)
        return True

    async def ready_remove(self, evict_all=False):
        self._record('ready_remove', evict_all)
        return True

    async def get_deletable_entries(self):
        self._record('get_deletable_entries')
        return []

    async def get_cache_count(self):
        self._record('get_cache_count')
        return 0

    async def touch_link(self, guild_id, cache_key, size_bytes=None):
        self._record('touch_link', guild_id, cache_key, size_bytes)
        return True

    async def evict_links(self, evict_all=False):
        self._record('evict_links', evict_all)
        return []

    async def links_exist(self, cache_keys):
        self._record('links_exist', cache_keys)
        return []

    async def remove_links(self, cache_keys):
        self._record('remove_links', cache_keys)
        return 0


def test_the_http_store_has_the_link_methods_the_broker_calls():
    '''The catalog methods of the Protocol are gone from the HTTP store; the four link methods are what is left.

    Not an isinstance check against VideoCacheStore: that Protocol still names the catalog until /v2 is retired.
    '''
    store = HttpVideoCacheStore('http://localhost:9999')
    assert all(callable(getattr(store, name)) for name in ('touch_link', 'evict_links', 'links_exist', 'remove_links'))


@pytest.mark.asyncio
async def test_a_malformed_request_is_rejected():
    '''A body that is not request-shaped is 422, propagated without a ladder.'''
    store = _RecordingStore()
    async with TestClient(TestServer(DatabaseHttpServer(video_cache_store=store).build_app())) as tc:
        resp = await tc.post(under('discord_db', '/database/video_cache/touch_link'),
                             json={'guild_id': 'not-an-int', 'cache_key': 'cache/a/a.mp3'})

    assert resp.status == 422
    assert not store.calls, 'a malformed body reached the database'


@pytest.mark.asyncio
async def test_video_cache_routes_can_be_left_out():
    '''A server built without the store answers 404 for the group.'''
    async with TestClient(TestServer(DatabaseHttpServer().build_app())) as tc:
        resp = await tc.post(under('discord_db', '/database/video_cache/links_exist'), json={'cache_keys': []})

    assert resp.status == 404


@pytest.mark.asyncio
async def test_links_round_trip_over_the_wire(fake_engine):  #pylint:disable=redefined-outer-name
    '''A guild's link is made, found, evicted when over its limit and removed, through the real server and store.'''
    server = DatabaseHttpServer(video_cache_store=_live_store(fake_engine))
    keys = ['cache/1/a.mp3', 'cache/2/a.mp3', 'cache/3/a.mp3']
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpVideoCacheStore(str(tc.make_url('')), session=tc.session)
        for key in keys:
            assert await client.touch_link(GUILD_ID, key, size_bytes=5) is True
        assert sorted(await client.links_exist(keys + ['cache/other/a.mp3'])) == sorted(keys)
        assert await client.evict_links() == [keys[0]]
        assert await client.links_exist([keys[0]]) == []
        assert await client.remove_links(keys) == 2
        assert await client.evict_links(evict_all=True) == []
