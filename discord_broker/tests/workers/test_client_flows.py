'''
The broker's workers, built the way the pod builds them and run over the real HTTP clients.

The pod's tests give these a fake db store and a mock dispatcher, so the CLIENT spans the pod makes to the db
and dispatcher pods (`POST /v2/database/video_cache/iterate_file`, `POST /v1/dispatch/send`, ...) never happened
in any test and the manifest, which is collected from them, did not list them. Each flow runs one path through
the real wiring against a stub peer (testing/fakes/stub_peer.py) and asserts which routes it reached, so the
manifest records what prod emits and a route a flow stops reaching fails here.
'''
import json
from tempfile import TemporaryDirectory

import fakeredis.aioredis
import pytest

from discord_core.clients.http_dispatch_client import HttpDispatchClient
from discord_core.clients.redis_client import RedisManager
from discord_core.routes import database as database_routes
from discord_core.routes import dispatch as dispatch_routes

from discord_broker.clients.http_history_stores import HttpHistoryPlaylistStore, HttpPlayAnalyticsStore
from discord_broker.clients.http_video_cache_store import HttpVideoCacheStore
from discord_broker.workers.broker_registry import RedisBrokerRegistry
from discord_broker.workers.guild_queue_registry import GuildQueueRegistry, HISTORY_EVENTS_KEY
from discord_broker.workers.history_worker import HistoryWorker, Outcome
from discord_broker.workers.redis_broker import RedisBroker

from testing.fakes.stub_peer import StubPeer
from testing.helpers import fake_context, fake_media_download  # pylint: disable=unused-import


def _db(group, name, result):
    '''The db seam's reply to one store route.'''
    return {group.routes[name]: {'result': result, 'error': None}}


def _manager():
    return RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))


@pytest.mark.asyncio
async def test_a_bundle_the_broker_renders_and_then_fails_goes_through_the_dispatcher():
    '''Creating a bundle posts its progress row, and failing its input takes the row down and says why.'''
    async with StubPeer(dispatch_routes.ALL) as dispatch:
        dispatcher = HttpDispatchClient(dispatch.url)
        broker = RedisBroker(RedisBrokerRegistry(_manager()), dispatcher=dispatcher, message_delete_after=30)
        bundle_uuid = await broker.create_bundle(1, 2, input_string='x', has_search_banner=True)
        await broker.fail_bundle_input(bundle_uuid, 'Error searching input "x"')
        await dispatcher.close()
    assert sorted(route.template for route in dispatch.calls) == sorted([
        dispatch_routes.UPDATE_MUTABLE.template, dispatch_routes.REMOVE_MUTABLE.template,
        dispatch_routes.SEND.template])


@pytest.mark.asyncio
async def test_a_download_is_catalogued_looked_up_and_evicted_through_the_db_pod(fake_context, mocker):  # pylint: disable=redefined-outer-name
    '''Registering a download iterates its catalog row; a cache check looks the URL up; eviction flags, lists, and removes.'''
    mocker.patch('discord_broker.interfaces.broker_protocols.delete_file_async')
    entry = {'id': 5, 'video_url': 'https://example.com/old', 'base_path': 'cache/old.mp3'}
    replies = {}
    for name, result in (('iterate_file', True), ('get_webpage_url_item', None), ('ready_remove', True),
                         ('get_deletable_entries', [entry]), ('remove_video_cache', True)):
        replies.update(_db(database_routes.VIDEO_CACHE, name, result))
    async with StubPeer(database_routes.VIDEO_CACHE.all, replies) as db:
        store = HttpVideoCacheStore(db.url)
        broker = RedisBroker(RedisBrokerRegistry(_manager()), video_cache=store, bucket_name='queue')
        with TemporaryDirectory() as tmp_dir:
            with fake_media_download(tmp_dir, fake_context=fake_context) as download:
                await broker.register_request(download.media_request)
                await broker.register_download(download)
                assert await broker.check_cache(download.media_request) is None
        assert await broker.evict_cache() == 1
        await store.close()
    routes = database_routes.VIDEO_CACHE.routes
    assert db.calls == [routes['iterate_file'], routes['get_webpage_url_item'], routes['ready_remove'],
                        routes['get_deletable_entries'], routes['remove_video_cache']]


@pytest.mark.asyncio
async def test_a_finished_play_creates_the_history_playlist_adds_the_track_and_counts_the_play():
    '''The history worker takes one record off the list and writes it to the db pod.'''
    replies = {}
    replies.update(_db(database_routes.PLAYLIST, 'ensure_history_playlist', 7))
    replies.update(_db(database_routes.PLAYLIST, 'record_history_item', True))
    replies.update(_db(database_routes.GUILD_ANALYTICS, 'record_play', True))
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    async with StubPeer(database_routes.ALL, replies) as db:
        playlists, analytics = HttpHistoryPlaylistStore(db.url), HttpPlayAnalyticsStore(db.url)
        worker = HistoryWorker(GuildQueueRegistry(RedisManager.from_client(client)), playlists, analytics, 64)
        await client.lpush(HISTORY_EVENTS_KEY, json.dumps({
            'uuid': 'u1', 'guild_id': 1, 'requester_name': 'Ada', 'requester_id': 9, 'added_from_history': False,
            'webpage_url': 'https://example.com/song', 'title': 'Song', 'uploader': 'Someone', 'duration': 90,
            'cache_hit': False}))
        assert await worker.process_one() is Outcome.DONE
        await playlists.close()
        await analytics.close()
    assert db.calls == [database_routes.GUILD_ANALYTICS.routes['record_play'],
                        database_routes.PLAYLIST.routes['ensure_history_playlist'],
                        database_routes.PLAYLIST.routes['record_history_item']]
