'''
The gateway's loops, built the way the pod builds them and run over the real broker client.

The pod's tests give these a mock broker client, so the CLIENT spans the gateway makes to the broker never
happened in any test and its manifest, which is collected from them, did not list them. Each flow runs one path
through the real client against a stub peer (testing/fakes/stub_peer.py) and asserts which routes it reached, so
the manifest records what prod emits and a route a flow stops reaching fails here.
'''
import asyncio
from logging import getLogger
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, MagicMock

import pytest

from discord_core.clients.http_broker_client import HttpBrokerClient
from discord_core.interfaces.player_gateway import EnsureResult
from discord_core.routes import broker as broker_routes
from discord_core.routes import gateway_intents as intent_routes
from discord_core.routes import guild_queue as guild_queue_routes
from discord_core.types.broker_responses import (ClaimIntentsResponse, ClaimTrackHitResponse, CompleteIntentResponse,
                                                 CloseGuildResponse, FinishTrackResponse, GuildQueueResponse, IntentBody,
                                                 ListPlayerSessionsResponse, PlayingHeartbeatResponse,
                                                 PollGuildQueueResponse, QueuedDownload)
from discord_core.types.media_download import media_download_to_dict
from discord_core.types.player_session import PlayerSession

from discord_gateway.cogs.music_helpers.music_player import MusicPlayer
from discord_gateway.cogs.music import Music
from discord_gateway.loop_logic.gateway_intents import GatewayIntentsLoop

from testing.fakes.stub_peer import StubPeer
from testing.gateway_music_config import music_config
from testing.helpers import fake_context, fake_media_download  # pylint: disable=unused-import
from testing.music_player_support import HoldingVoiceClient


@pytest.mark.asyncio
async def test_a_claimed_intent_is_run_and_reported_back_to_the_broker():
    '''One poll claims what is waiting, each intent runs against the player, and every one is completed.'''
    replies = {
        intent_routes.CLAIM_INTENTS: ClaimIntentsResponse(
            intents=[IntentBody(id='i1', guild_id=11, kind='wake')]).model_dump(),
        intent_routes.COMPLETE_INTENT: CompleteIntentResponse(recorded=True).model_dump(),
    }
    player_gateway = MagicMock(ensure=AsyncMock(return_value=EnsureResult(ok=True)), wake=AsyncMock())
    async with StubPeer(broker_routes.ALL, replies) as broker:
        client = HttpBrokerClient(broker.url)
        loop = GatewayIntentsLoop(getLogger('test'), client, player_gateway, 'gw-1')
        assert await loop.poll() == 1
        await loop.wait_idle()
        await client.close()
    player_gateway.wake.assert_awaited_once_with(11)
    assert broker.calls == [intent_routes.CLAIM_INTENTS, intent_routes.COMPLETE_INTENT]


class _EndsWhenStopped(HoldingVoiceClient):
    '''A voice client whose track plays until something stops it, as the skip does.'''

    def __init__(self):
        super().__init__()
        self._after = None

    def play(self, *_args, after=None, **_kwargs):
        self._after = after
        return True

    def stop(self):
        if self._after:
            self._after()
        return True


def _claim_reply(media_download):
    '''What the broker answers a claim with: the track as the queue stores it, and its object key.'''
    return ClaimTrackHitResponse(download=QueuedDownload(**media_download_to_dict(media_download)),
                                 s3_key='queue/track.mp3').model_dump()


@pytest.mark.asyncio
async def test_the_player_claims_a_track_beats_for_it_watches_the_queue_and_finishes_it(fake_context, mocker):  # pylint: disable=redefined-outer-name
    '''A queue change re-aims the prefetch and a skip seen on the poll ends the track: claim, beat, poll, the finish.'''
    mocker.patch('discord_gateway.cogs.music_helpers.music_player.HEARTBEAT_INTERVAL_SECONDS', 0.01)
    mocker.patch('discord_gateway.cogs.music_helpers.music_player.QUEUE_POLL_SECONDS', 0.05)
    fake_context['guild'].voice_client = _EndsWhenStopped()
    with TemporaryDirectory() as tmp_dir:
        with fake_media_download(Path(tmp_dir), fake_context=fake_context) as download:
            uuid = str(download.media_request.uuid)
            polls = iter([PollGuildQueueResponse(version=1), PollGuildQueueResponse(version=2, skip_for=uuid)])
            replies = {
                guild_queue_routes.CLAIM_TRACK: _claim_reply(download),
                guild_queue_routes.PLAYING_HEARTBEAT: PlayingHeartbeatResponse(alive=True).model_dump(),
                guild_queue_routes.POLL_GUILD_QUEUE: lambda _body: next(polls).model_dump(),
                guild_queue_routes.GET_GUILD_QUEUE: GuildQueueResponse(
                    version=2, items=[], closed=False, text_channel_id=7).model_dump(),
                guild_queue_routes.FINISH_TRACK: FinishTrackResponse().model_dump(),
            }
            async with StubPeer(broker_routes.ALL, replies) as broker:
                client = HttpBrokerClient(broker.url)
                player = MusicPlayer(fake_context['bot'], fake_context['guild'], fake_context['channel'], {}, 10,
                                     0.5, Path(tmp_dir), client, 'gw-test')
                await asyncio.wait_for(player.player_loop(), timeout=5)
                await client.close()
    assert broker.calls[0] == guild_queue_routes.CLAIM_TRACK
    assert guild_queue_routes.PLAYING_HEARTBEAT in broker.calls
    assert guild_queue_routes.POLL_GUILD_QUEUE in broker.calls
    assert broker.calls[-1] == guild_queue_routes.FINISH_TRACK


def _cog(fake_context, mocker, broker):
    '''The music cog with its broker client replaced by the real one over the stub, and no sleeping.'''
    cog = Music(fake_context['bot'], music_config(), fake_context['dispatcher'])
    cog.broker_client = HttpBrokerClient(broker.url)
    mocker.patch('discord_gateway.cogs.music.sleep', return_value=True)
    return cog


@pytest.mark.asyncio
async def test_a_stored_session_with_nothing_left_to_play_is_closed_and_dropped(fake_context, mocker):  # pylint: disable=redefined-outer-name
    '''Resume lists the sessions, takes the guild over, finds an empty queue, and closes the guild and its session.'''
    session = PlayerSession(guild_id=11, voice_channel_id=21, text_channel_id=31, was_playing=False)
    replies = {
        broker_routes.LIST_SESSIONS: ListPlayerSessionsResponse(sessions=[session]).model_dump(),
        guild_queue_routes.GET_GUILD_QUEUE: GuildQueueResponse(version=1, items=[], closed=False).model_dump(),
        guild_queue_routes.CLOSE_GUILD: CloseGuildResponse(released=0).model_dump(),
    }
    channel = MagicMock(id=31, members=[MagicMock(bot=False)])
    guild = MagicMock(get_channel=MagicMock(return_value=channel))
    fake_context['bot'].get_guild = MagicMock(return_value=guild)
    fake_context['bot'].wait_until_ready = AsyncMock()
    async with StubPeer(broker_routes.ALL, replies) as broker:
        cog = _cog(fake_context, mocker, broker)
        await cog.resume_player_sessions()
        await cog.broker_client.close()
    assert broker.calls == [broker_routes.LIST_SESSIONS, guild_queue_routes.GET_GUILD_QUEUE,
                            guild_queue_routes.OPEN_GUILD, guild_queue_routes.GET_GUILD_QUEUE,
                            guild_queue_routes.CLOSE_GUILD, broker_routes.DELETE_SESSION]


@pytest.mark.asyncio
async def test_the_cog_saves_where_a_guilds_player_is_so_a_restart_can_rejoin_it(fake_context, mocker):  # pylint: disable=redefined-outer-name
    '''A player in a voice channel writes its session to the broker.'''
    guild = MagicMock(id=11, voice_client=MagicMock(channel=MagicMock(id=21)))
    player = MagicMock(text_channel=MagicMock(id=31), current_media_download=None)
    async with StubPeer(broker_routes.ALL) as broker:
        cog = _cog(fake_context, mocker, broker)
        assert await cog._save_player_session(guild, player)  # pylint: disable=protected-access
        await cog.broker_client.close()
    assert broker.calls == [broker_routes.SAVE_SESSION]
