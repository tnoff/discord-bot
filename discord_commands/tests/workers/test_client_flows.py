'''
The commands pod's workers and command logic, built the way the pod builds them and run over the real HTTP clients.

The pod's tests give these a mock broker, downloader, search client and dispatcher, so the CLIENT spans the pod makes to
them (`POST /v3/bundles`, `POST /v2/downloads/clear`, `POST /v1/dispatch/send`, ...) never happened in any test and the
manifest, which is collected from them, did not list them. Each flow runs one path through the real wiring against a stub peer
(testing/fakes/stub_peer.py) and asserts which routes it reached, so the manifest records what prod emits and a
route a flow stops reaching fails here.
'''
from logging import getLogger
from unittest.mock import MagicMock

import fakeredis.aioredis
import pytest

from discord_core.clients.http_broker_client import HttpBrokerClient
from discord_core.clients.http_download_client import HttpDownloadClient
from discord_core.clients.redis_client import RedisManager
from discord_core.routes import broker as broker_routes
from discord_core.routes import dispatch as dispatch_routes
from discord_core.routes import gateway_intents as intent_routes
from discord_core.routes import guild_queue as guild_queue_routes
from discord_core.routes import media_search as media_search_routes
from discord_core.routes import queue_worker as queue_worker_routes
from discord_core.types.broker_responses import (CachedYtdlData, ClearQueueResponse, CreateBundleResponse, GuildQueueResponse,
                                                 IntentResultResponse, ListBundlesForGuildResponse, QueuedDownload,
                                                 SubmitIntentResponse)
from discord_core.types.command_envelope import CommandEnvelope
from discord_core.types.search_input import SearchInputResponse
from discord_core.utils.player_queue import PlayerQueue
from discord_core.utils.track_queuer import TrackQueuer

from discord_commands.clients.http_guild_roles_client import HttpGuildRolesClient
from discord_commands.clients.http_media_search_client import HttpMediaSearchClient
from discord_commands.clients.http_youtube_music_search_client import HttpYoutubeMusicSearchClient
from discord_commands.command_logic.broker_player_gateway import BrokerPlayerGateway
from discord_commands.command_logic.music import MusicCommands
from discord_commands.command_logic.reply import dispatcher_reply
from discord_commands.utils.media_enqueuer import MediaEnqueuer
from discord_commands.workers.command_claims import CommandClaims
from discord_commands.workers.guild_teardown import GuildTeardown

from testing.fakes.stub_peer import StubPeer
from testing.fakes.worker_requests import direct_request

GUILD = 1
LOGGER = getLogger('test')


def _broker_replies():
    return {
        broker_routes.CREATE_BUNDLE: lambda body: CreateBundleResponse(uuid=body.get('uuid') or 'b1').model_dump(),
        broker_routes.LIST_BUNDLES: ListBundlesForGuildResponse(uuids=['b1']).model_dump(),
        guild_queue_routes.GET_GUILD_QUEUE: GuildQueueResponse(
            version=1, items=[], closed=False, text_channel_id=7).model_dump(),
        intent_routes.SUBMIT_INTENT: SubmitIntentResponse(intent_id='i1').model_dump(),
        intent_routes.GET_INTENT_RESULT: IntentResultResponse(done=True, ok=True).model_dump(),
    }


def _gateway(broker_client):
    return BrokerPlayerGateway(broker_client, PlayerQueue(broker_client, TrackQueuer(broker_client, LOGGER, 10)))


@pytest.mark.asyncio
async def test_the_player_gateway_reads_the_guilds_queue_and_bundles_and_waits_for_a_join():
    '''`status` reads the queue and the guild's bundles; `ensure` submits a join and polls for how it went.'''
    async with StubPeer(broker_routes.ALL, _broker_replies()) as broker:
        client = HttpBrokerClient(broker.url)
        gateway = _gateway(client)
        assert (await gateway.status(GUILD)).exists
        assert (await gateway.ensure(GUILD, 5, 7)).ok
        await client.close()
    assert broker.calls == [guild_queue_routes.GET_GUILD_QUEUE, broker_routes.LIST_BUNDLES,
                            intent_routes.SUBMIT_INTENT, intent_routes.GET_INTENT_RESULT]


@pytest.mark.asyncio
async def test_a_search_makes_a_bundle_and_posts_the_input_to_the_search_pod():
    '''The bundle is made here so the channel has its row at once; the input goes to the search pod.'''
    async with (StubPeer(broker_routes.ALL, _broker_replies()) as broker,
                StubPeer(media_search_routes.ALL, {media_search_routes.INPUT: lambda body: SearchInputResponse(
                    request_id=body['request_id']).model_dump()}) as search):
        client = HttpBrokerClient(broker.url)
        search_client = HttpMediaSearchClient(search.url)
        enqueuer = MediaEnqueuer(client, search_client, MagicMock(), LOGGER, 10, 300)
        env = CommandEnvelope(guild_id=GUILD, channel_id=2, author_id=3, author_display_name='Ada')
        await enqueuer.generate_media_requests_from_search(env, 'a song')
        await client.close()
        await search_client.close()
    assert broker.calls == [broker_routes.CREATE_BUNDLE]
    assert len(search.calls) == 1


@pytest.mark.asyncio
async def test_a_guild_teardown_clears_and_blocks_both_queues_and_deletes_its_bundles():
    '''Each queue is cleared before it is blocked, then the guild's bundles are listed and deleted.'''
    manager = RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))
    async with (StubPeer(broker_routes.ALL, _broker_replies()) as broker,
                StubPeer(queue_worker_routes.DOWNLOADS.all) as downloader,
                StubPeer(queue_worker_routes.YTMUSIC.all) as search):
        broker_client = HttpBrokerClient(broker.url)
        enqueuer = MediaEnqueuer(broker_client, MagicMock(), MagicMock(), LOGGER, 10, 300)
        download_client, search_client = HttpDownloadClient(downloader.url), HttpYoutubeMusicSearchClient(search.url)
        teardown = GuildTeardown(download_client, search_client, broker_client, enqueuer,
                                 CommandClaims(manager, 'w1'), LOGGER)
        assert await teardown.submit(GUILD)
        await teardown.close()
        for client in (broker_client, download_client, search_client):
            await client.close()
    assert downloader.calls == [queue_worker_routes.DOWNLOADS.clear, queue_worker_routes.DOWNLOADS.block]
    assert search.calls == [queue_worker_routes.YTMUSIC.clear, queue_worker_routes.YTMUSIC.block]
    assert broker.calls == [broker_routes.LIST_BUNDLES, broker_routes.DELETE_BUNDLE]


@pytest.mark.asyncio
async def test_clearing_the_queue_clears_it_with_the_broker_and_replies_through_the_dispatcher():
    '''`clear` reads the queue, asks the broker to clear it, and tells the channel through the dispatcher pod.'''
    queued = QueuedDownload(request=direct_request(GUILD).model_dump(mode='json'), ytdl_data=CachedYtdlData(title='a song'))
    replies = _broker_replies() | {
        guild_queue_routes.GET_GUILD_QUEUE: GuildQueueResponse(
            version=1, items=[queued], closed=False, text_channel_id=7).model_dump(),
        guild_queue_routes.CLEAR_QUEUE: ClearQueueResponse(cleared=1).model_dump()}
    async with (StubPeer(broker_routes.ALL, replies) as broker, StubPeer(dispatch_routes.ALL) as dispatcher):
        client, dispatch_client = HttpBrokerClient(broker.url), HttpGuildRolesClient(dispatcher.url)
        music = MusicCommands(dispatcher_reply(dispatch_client), client, MagicMock(), _gateway(client), LOGGER, 10,
                              MagicMock(), MagicMock())
        env = CommandEnvelope(guild_id=GUILD, channel_id=2, author_id=3, author_display_name='Ada',
                              author_voice_channel_id=5, author_voice_guild_id=GUILD)
        await music.clear(env)
        await dispatch_client.close()
        await client.close()
    assert broker.calls == [guild_queue_routes.GET_GUILD_QUEUE, broker_routes.LIST_BUNDLES,
                            guild_queue_routes.GET_GUILD_QUEUE, guild_queue_routes.CLEAR_QUEUE]
    assert dispatcher.calls == [dispatch_routes.SEND]
