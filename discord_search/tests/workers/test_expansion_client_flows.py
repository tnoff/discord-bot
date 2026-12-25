'''
The search pod's `!play` workers, built the way the pod builds them and run over the real HTTP clients.

The worker tests give a worker a mock client, so the CLIENT spans the pod makes to the broker and the downloader
(`POST /v2/bundles`, `POST /v2/downloads`, ...) never happened in any test, and the pod's telemetry manifest, which
is collected from its tests, did not list them. Each flow here runs one path through the real wiring against a stub
peer (testing/fakes/stub_peer.py) and asserts which routes it reached, so the manifest records what prod emits and
a route a flow stops reaching fails here.
'''
import asyncio
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, MagicMock

import fakeredis.aioredis
import pytest

from discord_core.clients import http_client_base
from discord_core.clients.http_broker_client import HttpBrokerClient
from discord_core.clients.redis_client import RedisManager
from discord_core.cogs.music_helpers.common import SearchType
from discord_core.routes import broker as broker_routes
from discord_core.routes import gateway_intents as intent_routes
from discord_core.routes import guild_queue as guild_queue_routes
from discord_core.routes import queue_worker as queue_worker_routes
from discord_core.types.broker_responses import (CachedDownload, CachedYtdlData, CheckCacheHitResponse,
                                                 CheckCacheMissResponse, CreateBundleResponse,
                                                 EnqueueTrackResponse, GuildQueueResponse, SubmitIntentResponse)
from discord_core.types.media_request import MediaRequest
from discord_core.types.search import SearchCollection, SearchResult
from discord_core.types.search_input import SearchInputRequest

from discord_search.cli import search as search_cli
from discord_search.workers.search_input_queue import SearchInputQueue
from discord_search.workers.search_track_queue import SearchTrackQueue

from testing.fakes.stub_peer import StubPeer
from testing.helpers import fake_context, fake_media_download  # pylint: disable=unused-import

GUILD = 1
BROKER_ROUTES = broker_routes.ALL
DOWNLOADER_ROUTES = queue_worker_routes.DOWNLOADS.all


@pytest.fixture(autouse=True)
def route_named_client_spans(monkeypatch):
    '''The pod turns this on at start (`enable_request_spans`); the flows run with it on, as prod does.'''
    monkeypatch.setattr(http_client_base.HttpClientMixin, 'TRACE_REQUESTS', True)


def _replies(check_cache=None):
    replies = {
        broker_routes.CREATE_BUNDLE: lambda body: CreateBundleResponse(uuid=body['uuid']).model_dump(),
        broker_routes.CHECK_CACHE: check_cache or CheckCacheMissResponse().model_dump(),
        guild_queue_routes.ENQUEUE_TRACK: EnqueueTrackResponse(result='ok').model_dump(),
        guild_queue_routes.GET_GUILD_QUEUE: GuildQueueResponse(
            version=1, items=[], closed=False, text_channel_id=7).model_dump(),
        intent_routes.SUBMIT_INTENT: SubmitIntentResponse(intent_id='i1').model_dump(),
    }
    return replies


def _expansion(broker: StubPeer, downloader: StubPeer, collection: SearchCollection | None = None):
    '''The pod's own builder, over real clients pointed at the two peers and fake Redis queues.'''
    manager = RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))
    inputs, tracks = SearchInputQueue(manager), SearchTrackQueue(manager)
    settings = {'music': {'download_client': {'url': downloader.url}, 'player': {'queue_max_size': 10}}}
    expansion = search_cli.build_expansion_driver(
        settings, HttpBrokerClient(broker.url), AsyncMock(), MagicMock(), inputs, tracks, {GUILD: 5})
    if collection is not None:
        expansion.input_worker.search_client = MagicMock(check_source=AsyncMock(return_value=collection))
    return expansion, inputs, tracks


def _input(**overrides):
    fields = {'request_id': 'r1', 'guild_id': GUILD, 'channel_id': 2, 'requester_id': 3, 'requester_name': 'Ada',
              'bundle_uuid': 'b1', 'search': 'an album'}
    fields.update(overrides)
    return SearchInputRequest(**fields)


def _direct_track(bundle='b1'):
    return MediaRequest(guild_id=GUILD, channel_id=2, requester_name='Ada', requester_id=3, bundle_uuid=bundle,
                        search_result=SearchResult(search_type=SearchType.DIRECT, raw_search_string='https://x/y'))


async def _close(expansion):
    await expansion.input_worker.broker_client.close()
    await expansion.download_client.close()


@pytest.mark.asyncio
async def test_an_album_input_makes_a_banner_bundle_queues_its_tracks_and_sets_the_total():
    '''A named collection replaces the single-search bundle with a banner one, then tells the broker the total.'''
    collection = SearchCollection(collection_name='the album', search_results=[
        SearchResult(search_type=SearchType.DIRECT, raw_search_string='https://x/1')])
    async with StubPeer(BROKER_ROUTES, _replies()) as broker, StubPeer(DOWNLOADER_ROUTES) as downloader:
        expansion, inputs, _ = _expansion(broker, downloader, collection)
        await inputs.submit_input(_input())
        await expansion.input_worker.run_once(asyncio.Event())
        await _close(expansion)
    assert broker.calls == [broker_routes.CREATE_BUNDLE, broker_routes.DELETE_BUNDLE, broker_routes.SET_BUNDLE_TOTAL]


@pytest.mark.asyncio
async def test_an_uncached_track_is_registered_checked_sent_to_the_downloader_and_marked_queued():
    '''The miss path: register with the broker, ask the cache, submit to the downloader, push the QUEUED status.'''
    async with StubPeer(BROKER_ROUTES, _replies()) as broker, StubPeer(DOWNLOADER_ROUTES) as downloader:
        expansion, _, tracks = _expansion(broker, downloader)
        await tracks.put_track(_direct_track(), 0)
        await expansion.track_worker.run_once(asyncio.Event())
        await _close(expansion)
    assert broker.calls == [broker_routes.REGISTER_REQUEST, broker_routes.CHECK_CACHE, broker_routes.UPDATE_STATUS]
    assert downloader.calls == [queue_worker_routes.DOWNLOADS.submit]


@pytest.mark.asyncio
async def test_a_cached_track_goes_straight_to_the_guilds_queue_and_wakes_the_player(fake_context):  # pylint: disable=redefined-outer-name
    '''The hit path: the broker learns of the entry, queues it for the guild, and the player is woken.'''
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(tmp_dir, fake_context=fake_context) as download:
            hit = CheckCacheHitResponse(download=CachedDownload(
                request=download.media_request.model_dump(mode='json'), file_path=str(download.file_path),
                file_size_bytes=download.file_size_bytes, cache_hit=True,
                ytdl_data=CachedYtdlData(id=download.id, title=download.title, webpage_url=download.webpage_url,
                                         uploader=download.uploader, duration=download.duration,
                                         extractor=download.extractor))).model_dump()
    async with StubPeer(BROKER_ROUTES, _replies(check_cache=hit)) as broker, StubPeer(DOWNLOADER_ROUTES) as downloader:
        expansion, _, tracks = _expansion(broker, downloader)
        await tracks.put_track(_direct_track(), 0)
        await expansion.track_worker.run_once(asyncio.Event())
        await _close(expansion)
    assert broker.calls == [broker_routes.REGISTER_REQUEST, broker_routes.CHECK_CACHE,
                          broker_routes.UPDATE_STATUS, guild_queue_routes.GET_GUILD_QUEUE,
                          broker_routes.REGISTER_DOWNLOAD_DIRECT, guild_queue_routes.ENQUEUE_TRACK,
                          intent_routes.SUBMIT_INTENT, broker_routes.UPDATE_STATUS]
