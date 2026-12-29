import asyncio
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch, AsyncMock

import pytest

from aiohttp import web
from aiohttp.test_utils import TestServer
from discord.errors import ClientException
from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode
from s3_client import ObjectDigestMismatch

from discord_core.exceptions import ExitEarlyException
from discord_core.types.checkout_result import CheckoutResult
from discord_core.types.guild_queue import ClaimedDownload

from discord_gateway.cogs.music_helpers import music_player as music_player_module
from discord_gateway.cogs.music_helpers.music_player import MusicPlayer, cleanup_source
from discord_gateway.types.cleanup_reason import CleanupReason

from testing.music_player_support import (  #pylint:disable=unused-import
    GATEWAY_ID, HoldingVoiceClient, fake_s3_download, fast_voice_client_wait, patched_audio_source,
    skip_the_playing_track, until,
)
from testing.helpers import FakeChannel, fake_context, fake_media_download, FakeVoiceClient #pylint:disable=unused-import
from testing.tracing_support import record_spans, recording_tracer

COMMAND_CONTEXT = {'trace_id': 0x0AF7651916CD43DD8448EB211C80319C, 'span_id': 0xB7AD6B7169203331, 'trace_flags': 1}
TRACK_ROOT_CONTEXT = {'trace_id': 0x4BF92F3577B34DA6A3CE929D0E0E4736, 'span_id': 0x00F067AA0BA902B7, 'trace_flags': 1}


@contextmanager
def with_music_player(fake_context, bucket_name=None, queue_max_size=10, disconnect_timeout=0.05, **kwargs): #pylint:disable=redefined-outer-name
    '''A player over a mock broker, for the tests that do not depend on what the real queue does.

    The ones that do (claiming, skipping, history, the prefetch) are in tests/integration/gateway_to_broker/,
    which builds its player over the real guild queue.
    '''
    with TemporaryDirectory() as tmp_dir:
        yield MusicPlayer(fake_context['bot'], fake_context['guild'], fake_context['channel'], {},
                          queue_max_size, disconnect_timeout, Path(tmp_dir), AsyncMock(), GATEWAY_ID,
                          bucket_name=bucket_name, **kwargs)


@contextmanager
def with_mock_broker_player(fake_context, queue_max_size=10): #pylint:disable=redefined-outer-name
    '''
    A player over a mock broker, for asserting exactly which calls it makes. Set
    `player.broker.claim_next_track.return_value` to hand it a track.
    '''
    with TemporaryDirectory() as tmp_dir:
        broker = Mock()
        broker.claim_next_track = AsyncMock(return_value=None)
        broker.finish_track = AsyncMock()
        broker.playing_heartbeat = AsyncMock(return_value=True)
        broker.get_guild_queue = AsyncMock(return_value=Mock(items=[]))
        yield MusicPlayer(fake_context['bot'], fake_context['guild'], fake_context['channel'], {},
                          queue_max_size, 0.01, Path(tmp_dir), broker, GATEWAY_ID)


def claimed(media_download, s3_key=None, bucket_name=None):
    '''What the broker hands the player when it claims media_download.'''
    return ClaimedDownload(download=media_download,
                           checkout=CheckoutResult(s3_key=s3_key, bucket_name=bucket_name))


def test_music_player_basic(fake_context): #pylint:disable=redefined-outer-name
    with with_music_player(fake_context) as player:
        assert player is not None


@pytest.mark.asyncio
async def test_music_player_wait_for_voice_client_returns_none_on_shutdown(fake_context): #pylint:disable=redefined-outer-name
    '''Shutting the player down while it waits ends the wait immediately'''
    fake_context['guild'].voice_client = None

    with with_music_player(fake_context) as player:
        async def _shutdown_on_poll(_seconds):
            player.shutdown_called = True

        with patch('discord_gateway.cogs.music_helpers.music_player.asyncio.sleep', side_effect=_shutdown_on_poll):
            assert await player._wait_for_voice_client() is None #pylint:disable=protected-access


@pytest.mark.asyncio
async def test_music_player_wait_for_voice_client_returns_existing(fake_context): #pylint:disable=redefined-outer-name
    '''The common case does not wait at all'''
    voice_client = FakeVoiceClient()
    fake_context['guild'].voice_client = voice_client
    with with_music_player(fake_context) as player:
        with patch('discord_gateway.cogs.music_helpers.music_player.asyncio.sleep') as mock_sleep:
            assert await player._wait_for_voice_client() is voice_client #pylint:disable=protected-access
        mock_sleep.assert_not_called()


@pytest.mark.asyncio
async def test_music_player_wait_for_voice_client_waits_out_the_handshake(fake_context): #pylint:disable=redefined-outer-name
    '''A voice client that exists but is still handshaking is not played to; the wait ends once it connects'''
    voice_client = FakeVoiceClient()
    answers = [False, False, True]
    voice_client.is_connected = lambda: answers.pop(0)
    fake_context['guild'].voice_client = voice_client

    with with_music_player(fake_context) as player:
        assert await player._wait_for_voice_client() is voice_client #pylint:disable=protected-access
    assert not answers, 'returned before the handshake finished'


@pytest.mark.asyncio
async def test_music_player_wait_for_voice_client_gives_up_on_a_handshake_that_never_finishes(fake_context): #pylint:disable=redefined-outer-name
    '''A client stuck handshaking past the wait returns None so the caller tears the player down'''
    voice_client = FakeVoiceClient()
    voice_client.is_connected = lambda: False
    fake_context['guild'].voice_client = voice_client

    with with_music_player(fake_context) as player:
        assert await player._wait_for_voice_client() is None #pylint:disable=protected-access


@pytest.mark.asyncio
async def test_music_player_join_already_there(fake_context): #pylint:disable=redefined-outer-name
    with with_music_player(fake_context) as player:
        c = FakeChannel()
        assert await player.join_voice(c) is True


@pytest.mark.asyncio
async def test_music_player_join_no_voice(fake_context): #pylint:disable=redefined-outer-name
    with with_music_player(fake_context) as player:
        c = FakeChannel()
        assert await player.join_voice(c) is True


@pytest.mark.asyncio
async def test_music_player_join_voice_timeout(fake_context): #pylint:disable=redefined-outer-name
    with with_music_player(fake_context) as player:
        c = FakeChannel()
        c.connect = AsyncMock(side_effect=asyncio.TimeoutError())
        with pytest.raises(ClientException, match='Timed out connecting to voice channel'):
            await player.join_voice(c)


@pytest.mark.asyncio
async def test_music_player_join_move_to(fake_context): #pylint:disable=redefined-outer-name
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_music_player(fake_context) as player:
        c = FakeChannel()
        assert await player.join_voice(c) is True
        assert fake_context['guild'].voice_client.channel == c


@pytest.mark.asyncio
async def test_music_player_join_voice_connect_error(fake_context): #pylint:disable=redefined-outer-name
    '''A non-timeout connect failure is logged and re-raised unchanged'''
    with with_music_player(fake_context) as player:
        c = FakeChannel()
        c.connect = AsyncMock(side_effect=RuntimeError('boom'))
        with pytest.raises(RuntimeError, match='boom'):
            await player.join_voice(c)


@pytest.mark.asyncio
async def test_music_player_join_voice_move_error(fake_context): #pylint:disable=redefined-outer-name
    '''A move_to failure is logged and re-raised'''
    voice_client = FakeVoiceClient()
    voice_client.move_to = AsyncMock(side_effect=RuntimeError('boom'))
    fake_context['guild'].voice_client = voice_client
    with with_music_player(fake_context) as player:
        c = FakeChannel()
        with pytest.raises(RuntimeError, match='boom'):
            await player.join_voice(c)


@pytest.mark.asyncio
async def test_music_player_voice_channel_inactive_no_voice(fake_context): #pylint:disable=redefined-outer-name
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_music_player(fake_context) as player:
        assert player.voice_channel_active() is True


@pytest.mark.asyncio
async def test_music_player_voice_channel_with_no_bot(fake_context): #pylint:disable=redefined-outer-name
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_music_player(fake_context) as player:
        assert player.voice_channel_active() is True


@pytest.mark.asyncio
async def test_music_player_voice_channel_with_only_bot(fake_context): #pylint:disable=redefined-outer-name
    fake_context['guild'].voice_client = FakeVoiceClient()
    fake_context['channel'].members = [fake_context['bot'].user]
    fake_context['guild'].voice_client.channel = fake_context['channel']
    with with_music_player(fake_context) as player:
        assert player.voice_channel_active() is False


def test_voice_channel_inactive_timeout_immediate_active(fake_context): #pylint:disable=redefined-outer-name
    """Test that timeout returns False immediately when channel is active"""
    with with_music_player(fake_context) as player:
        # Mock voice_channel_active to return True (channel is active)
        player.voice_channel_active = Mock(return_value=True)

        result = player.voice_channel_inactive_timeout(timeout_seconds=60)

        assert result is False
        assert player.inactive_timestamp is None


def test_voice_channel_inactive_timeout_first_check(fake_context, mocker): #pylint:disable=redefined-outer-name
    """Test that timeout sets timestamp on first inactive check"""
    with with_music_player(fake_context) as player:
        # Mock voice_channel_active to return False (channel is inactive)
        player.voice_channel_active = Mock(return_value=False)
        # Mock time to return consistent value
        mock_time = mocker.patch('discord_gateway.cogs.music_helpers.music_player.time', return_value=1000)

        result = player.voice_channel_inactive_timeout(timeout_seconds=60)

        assert result is False
        assert player.inactive_timestamp == 1000
        mock_time.assert_called()


def test_voice_channel_inactive_timeout_within_limit(fake_context, mocker): #pylint:disable=redefined-outer-name
    """Test that timeout returns False when within time limit"""
    with with_music_player(fake_context) as player:
        # Mock voice_channel_active to return False (channel is inactive)
        player.voice_channel_active = Mock(return_value=False)

        # Set initial timestamp
        player.inactive_timestamp = 1000
        # Mock time to return value within timeout
        mocker.patch('discord_gateway.cogs.music_helpers.music_player.time', return_value=1030)  # 30 seconds later

        result = player.voice_channel_inactive_timeout(timeout_seconds=60)

        assert result is False


def test_voice_channel_inactive_timeout_exceeded(fake_context, mocker): #pylint:disable=redefined-outer-name
    """Test that timeout returns True when time limit exceeded"""
    with with_music_player(fake_context) as player:
        # Mock voice_channel_active to return False (channel is inactive)
        player.voice_channel_active = Mock(return_value=False)

        # Set initial timestamp
        player.inactive_timestamp = 1000
        # Mock time to return value exceeding timeout
        mocker.patch('discord_gateway.cogs.music_helpers.music_player.time', return_value=1070)  # 70 seconds later

        result = player.voice_channel_inactive_timeout(timeout_seconds=60)

        assert result is True


def test_voice_channel_inactive_timeout_reset_on_active(fake_context): #pylint:disable=redefined-outer-name
    """Test that timestamp gets reset when channel becomes active again"""
    with with_music_player(fake_context) as player:
        # Set initial timestamp (simulating previous inactive state)
        player.inactive_timestamp = 1000

        # Mock voice_channel_active to return True (channel became active)
        player.voice_channel_active = Mock(return_value=True)

        result = player.voice_channel_inactive_timeout(timeout_seconds=60)

        assert result is False
        assert player.inactive_timestamp is None


def test_voice_channel_active_no_voice_client(fake_context): #pylint:disable=redefined-outer-name
    """Test voice_channel_active returns True when no voice client (fail-safe)"""
    with with_music_player(fake_context) as player:
        player.guild.voice_client = None

        result = player.voice_channel_active()

        assert result is True


def test_voice_channel_active_no_channel(fake_context): #pylint:disable=redefined-outer-name
    """Test voice_channel_active returns True when voice client has no channel"""
    with with_music_player(fake_context) as player:
        # Setup voice client but no channel
        mock_voice_client = Mock()
        mock_voice_client.channel = None
        player.guild.voice_client = mock_voice_client

        result = player.voice_channel_active()

        assert result is True


def test_voice_channel_active_with_real_users(fake_context): #pylint:disable=redefined-outer-name
    """Test voice_channel_active returns True when real users are present"""
    with with_music_player(fake_context) as player:
        # Setup voice client with channel
        mock_voice_client = Mock()
        mock_channel = Mock()
        mock_voice_client.channel = mock_channel
        player.guild.voice_client = mock_voice_client

        # Create mock members - bot and real user
        # The logic checks member.id != bot.user.id
        bot_user = Mock()
        bot_user.id = player.bot.user.id  # Same as bot
        real_user = Mock()
        real_user.id = 'different_id'  # Different from bot

        mock_channel.members = [bot_user, real_user]

        result = player.voice_channel_active()

        assert result is True  # Returns True when real users present


def test_voice_channel_active_only_bots(fake_context): #pylint:disable=redefined-outer-name
    """Test voice_channel_active returns False when only bots are present"""
    with with_music_player(fake_context) as player:
        # Setup voice client with channel
        mock_voice_client = Mock()
        mock_channel = Mock()
        mock_voice_client.channel = mock_channel
        player.guild.voice_client = mock_voice_client

        # Create mock members - only bots (same ID as the player's bot)
        bot_user1 = Mock()
        bot_user1.id = player.bot.user.id  # Same as the bot
        bot_user2 = Mock()
        bot_user2.id = player.bot.user.id  # Same as the bot

        mock_channel.members = [bot_user1, bot_user2]

        result = player.voice_channel_active()

        assert result is False  # Returns False when only bots present


def test_cleanup_source_success(fake_context): #pylint:disable=redefined-outer-name
    """Test cleanup_source cleans up audio source"""
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context):
            mock_audio_source = Mock()
            mock_audio_source.cleanup = Mock()

            cleanup_source(mock_audio_source)

            mock_audio_source.cleanup.assert_called_once()


def test_cleanup_source_handles_value_error(fake_context): #pylint:disable=redefined-outer-name
    """Test cleanup_source handles ValueError when audio source is already cleaned"""
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context):
            mock_audio_source = Mock()
            mock_audio_source.cleanup = Mock(side_effect=ValueError("File already closed"))

            # Should not raise exception
            cleanup_source(mock_audio_source)

            mock_audio_source.cleanup.assert_called_once()


def test_cleanup_source_with_none_values(fake_context): #pylint:disable=redefined-outer-name,unused-argument
    """Test cleanup_source handles None gracefully"""
    cleanup_source(None)


@pytest.mark.asyncio
async def test_player_cleanup_with_no_current_source(fake_context): #pylint:disable=redefined-outer-name
    """Test that player cleanup handles case when no song is playing"""
    with with_music_player(fake_context) as player:
        # Initially no current source
        assert player.current_media_download is None
        assert player.current_audio_source is None

        # Cleanup should handle None gracefully without crashing
        await player.cleanup()


@pytest.mark.asyncio
async def test_player_cleanup_with_active_source(fake_context): #pylint:disable=redefined-outer-name
    """Test that player cleanup properly cleans up active audio source"""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            with patched_audio_source(0.5) as mock_audio_source:

                # Manually set current source (simulating mid-playback)
                player.current_media_download = media_download
                player.current_audio_source = mock_audio_source

                # Call cleanup
                await player.cleanup()

                # Verify audio source was cleaned up
                mock_audio_source.cleanup.assert_called_once()


@pytest.mark.asyncio
async def test_start_tasks_creates_player_task(fake_context): #pylint:disable=redefined-outer-name
    """start_tasks creates _player_task when not already set"""
    with with_music_player(fake_context) as player:
        player.bot.loop = asyncio.get_event_loop()
        assert player._player_task is None #pylint:disable=protected-access
        await player.start_tasks()
        assert player._player_task is not None #pylint:disable=protected-access
        player._player_task.cancel() #pylint:disable=protected-access


@pytest.mark.asyncio
async def test_the_player_task_does_not_inherit_the_span_that_started_it(mocker, fake_context): #pylint:disable=redefined-outer-name
    """The loop lives as long as the player. Started inside a command's or an intent's span, it would carry that span
    as the parent of everything it opens for hours, and one trace would stretch across the player's whole life."""
    tracer, _exporter = recording_tracer()
    seen = {}

    async def player_loop():
        seen['context'] = trace.get_current_span().get_span_context()
        raise ExitEarlyException('done')

    with with_music_player(fake_context) as player:
        player.bot.loop = asyncio.get_event_loop()
        mocker.patch.object(player, 'player_loop', player_loop)
        mocker.patch.object(music_player_module, 'return_loop_runner', lambda func, *_a, **_k: func)
        with tracer.start_as_current_span('starter'):
            await player.start_tasks()
        await asyncio.gather(player._player_task, return_exceptions=True) #pylint:disable=protected-access
    assert not seen['context'].is_valid


@pytest.mark.asyncio
async def test_start_tasks_idempotent(fake_context): #pylint:disable=redefined-outer-name
    """start_tasks does not replace an existing task"""
    with with_music_player(fake_context) as player:
        player.bot.loop = asyncio.get_event_loop()
        await player.start_tasks()
        first_task = player._player_task #pylint:disable=protected-access
        await player.start_tasks()
        assert player._player_task is first_task #pylint:disable=protected-access
        first_task.cancel()


@pytest.mark.asyncio
async def test_join_voice_same_channel_returns_true(fake_context): #pylint:disable=redefined-outer-name
    """join_voice returns True immediately when already in the requested channel"""
    channel = FakeChannel()
    fake_context['guild'].voice_client = FakeVoiceClient()
    fake_context['guild'].voice_client.channel = channel
    with with_music_player(fake_context) as player:
        result = await player.join_voice(channel)
        assert result is True
        # channel should not have changed (move_to not called)
        assert fake_context['guild'].voice_client.channel is channel


def test_on_prefetch_done_logs_warning_on_exception(fake_context): #pylint:disable=redefined-outer-name
    """_on_prefetch_done logs a warning when the task raised an exception"""
    with with_music_player(fake_context) as player:
        mock_task = Mock()
        mock_task.cancelled.return_value = False
        mock_task.exception.return_value = RuntimeError('prefetch boom')
        player._on_prefetch_done(mock_task)  # should not raise #pylint:disable=protected-access


def test_on_prefetch_done_silent_when_cancelled(fake_context): #pylint:disable=redefined-outer-name
    """_on_prefetch_done does nothing when the task was cancelled"""
    with with_music_player(fake_context) as player:
        mock_task = Mock()
        mock_task.cancelled.return_value = True
        player._on_prefetch_done(mock_task)  #pylint:disable=protected-access
        mock_task.exception.assert_not_called()


@pytest.mark.asyncio
async def test_cleanup_cancels_prefetch_task(fake_context): #pylint:disable=redefined-outer-name
    """cleanup cancels an active prefetch task"""
    with with_music_player(fake_context) as player:
        mock_prefetch = Mock()
        mock_prefetch.done.return_value = False
        mock_prefetch.cancel = Mock()
        player._prefetch_task = mock_prefetch  #pylint:disable=protected-access
        await player.cleanup()
        mock_prefetch.cancel.assert_called_once()
        assert player._prefetch_task is None  #pylint:disable=protected-access


@pytest.mark.asyncio
async def test_cleanup_cancels_player_task(fake_context): #pylint:disable=redefined-outer-name
    """cleanup cancels _player_task when set"""
    with with_music_player(fake_context) as player:
        mock_task = Mock()
        mock_task.cancel = Mock()
        player._player_task = mock_task  #pylint:disable=protected-access
        await player.cleanup()
        mock_task.cancel.assert_called_once()
        assert player._player_task is None  #pylint:disable=protected-access


# ---------------------------------------------------------------------------
# The claim loop: waiting for a track
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_player_claims_for_its_guild_and_its_own_gateway(fake_context): #pylint:disable=redefined-outer-name
    '''The claim names this gateway, which is how a replacement tells its heartbeat from its own'''
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.broker.claim_next_track.return_value = claimed(media_download)
            await player.player_loop()
            player.broker.claim_next_track.assert_awaited_once_with(fake_context['guild'].id, GATEWAY_ID)


# ---------------------------------------------------------------------------
# Playing a track, and telling the broker how it ended
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stop_loop_with_no_loop_running_is_a_noop(fake_context): #pylint:disable=redefined-outer-name
    with with_music_player(fake_context) as player:
        await player.stop_loop()
        assert player._player_task is None #pylint:disable=protected-access


@pytest.mark.asyncio
async def test_a_stopped_player_claims_nothing_more(fake_context): #pylint:disable=redefined-outer-name
    '''
    The loop runner re-enters player_loop the moment it returns. A claim made after the player
    was stopped would mark a second track as playing and hide the interrupted one.
    '''
    with with_mock_broker_player(fake_context) as player:
        player.shutdown_called = True
        with pytest.raises(ExitEarlyException):
            await player.player_loop()
        player.broker.claim_next_track.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_player_stopped_while_waiting_claims_nothing_more(fake_context): #pylint:disable=redefined-outer-name
    '''Stopped between polls, the wait ends without another claim'''
    with patch.object(music_player_module, 'CLAIM_POLL_SECONDS', 0.01):
        with with_mock_broker_player(fake_context) as player:
            player.disconnect_timeout = 5
            task = asyncio.create_task(player.player_loop())
            await until(lambda: player.broker.claim_next_track.await_count >= 2)
            player.shutdown_called = True
            with pytest.raises(ExitEarlyException):
                await asyncio.wait_for(task, timeout=1)
            claims = player.broker.claim_next_track.await_count
            await asyncio.sleep(0.05)
            assert player.broker.claim_next_track.await_count == claims


@pytest.mark.asyncio
async def test_finish_tells_the_broker_how_the_track_ended(fake_context): #pylint:disable=redefined-outer-name
    '''The broker is told the track, whether it was skipped, and how much history to keep'''
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context, queue_max_size=7) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.broker.claim_next_track.return_value = claimed(media_download)
            await player.player_loop()
            player.broker.finish_track.assert_awaited_once_with(
                fake_context['guild'].id, str(media_download.media_request.uuid), False, 7)


@pytest.mark.asyncio
async def test_finish_reports_a_skip(fake_context): #pylint:disable=redefined-outer-name
    fake_context['guild'].voice_client = HoldingVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.broker.claim_next_track.return_value = claimed(media_download)
            await skip_the_playing_track(player)
            player.broker.finish_track.assert_awaited_once_with(
                fake_context['guild'].id, str(media_download.media_request.uuid), True, 10)


@pytest.mark.asyncio
async def test_a_track_the_voice_client_refuses_is_released_as_skipped(fake_context): #pylint:disable=redefined-outer-name
    fake_context['guild'].voice_client = None
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.broker.claim_next_track.return_value = claimed(media_download)
            with pytest.raises(ExitEarlyException):
                await player.player_loop()
            player.broker.finish_track.assert_awaited_once_with(
                fake_context['guild'].id, str(media_download.media_request.uuid), True, 10)
            assert player.shutdown_reason is CleanupReason.VOICE_DISCONNECT


@pytest.mark.asyncio
async def test_player_loop_skips_when_file_missing(fake_context): #pylint:disable=redefined-outer-name
    """A claim whose file cannot be found (e.g. the raw S3 cache key) skips the track and
    releases it instead of crashing the loop."""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            # The local file is gone, mirroring the cache-hit-before-registration race in prod.
            media_download.file_path.unlink()
            player.broker.claim_next_track.return_value = claimed(media_download)
            # Must not raise (previously FileNotFoundError killed the player loop).
            await player.player_loop()
            player.broker.finish_track.assert_awaited_once_with(
                fake_context['guild'].id, str(media_download.media_request.uuid), True, 10)


@pytest.mark.asyncio
async def test_starting_a_claimed_track_is_a_consumer_span_of_the_guild_queue(mocker, fake_context): #pylint:disable=redefined-outer-name
    """The player consumes the guild's queue, so a claimed track's start is a CONSUMER span, counted with
    every other queue's failures, and linked to the request that queued it."""
    exporter = record_spans(mocker)
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            media_download.file_path.unlink()
            player.broker.claim_next_track.return_value = claimed(media_download)
            await player.player_loop()
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'music.play_track']
    assert span.kind is SpanKind.CONSUMER
    assert span.attributes['queue'] == 'guild_queue'


@pytest.mark.asyncio
async def test_a_track_start_links_the_command_and_the_tracks_trace_but_is_not_in_either(mocker, fake_context): #pylint:disable=redefined-outer-name
    """A queued track can wait for hours, so its play is a link into the track's trace, not a child of it."""
    exporter = record_spans(mocker)
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            media_download.file_path.unlink()
            media_download.media_request.span_context = COMMAND_CONTEXT
            media_download.media_request.trace_parent = TRACK_ROOT_CONTEXT
            player.broker.claim_next_track.return_value = claimed(media_download)
            await player.player_loop()
    (span,) = [s for s in exporter.get_finished_spans() if s.name == 'music.play_track']
    assert span.parent is None
    assert [link.context.span_id for link in span.links] == [COMMAND_CONTEXT['span_id'], TRACK_ROOT_CONTEXT['span_id']]


# ---------------------------------------------------------------------------
# Heartbeat: the broker's proof that this gateway is still playing
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_the_broker_hears_a_heartbeat_for_as_long_as_the_track_plays(fake_context): #pylint:disable=redefined-outer-name
    fake_context['guild'].voice_client = HoldingVoiceClient()
    with patch.object(music_player_module, 'HEARTBEAT_INTERVAL_SECONDS', 0.01):
        with with_mock_broker_player(fake_context) as player:
            with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
                player.broker.claim_next_track.return_value = claimed(media_download)
                task = asyncio.create_task(player.player_loop())
                await until(lambda: player.broker.playing_heartbeat.await_count >= 3)
                player.broker.playing_heartbeat.assert_awaited_with(
                    fake_context['guild'].id, str(media_download.media_request.uuid))

                player.set_next()
                await asyncio.wait_for(task, timeout=1)
                beats = player.broker.playing_heartbeat.await_count
                await asyncio.sleep(0.05)
                # Once the track is over, nothing keeps claiming it is still playing
                assert player.broker.playing_heartbeat.await_count == beats


@pytest.mark.asyncio
async def test_the_heartbeat_does_not_wait_for_staging(fake_context): #pylint:disable=redefined-outer-name
    '''A slow S3 fetch can outlast the broker's 15s window, so the beat starts before staging'''
    fake_context['guild'].voice_client = FakeVoiceClient()
    with patch.object(music_player_module, 'HEARTBEAT_INTERVAL_SECONDS', 0.01):
        with with_mock_broker_player(fake_context) as player:
            with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
                player.broker.claim_next_track.return_value = claimed(
                    media_download, s3_key='track.mp3', bucket_name='my-bucket')

                async def _slow_get_file(_bucket, _key, dest):
                    await asyncio.sleep(0.2)
                    Path(dest).write_bytes(b'audio')

                with patch('discord_gateway.cogs.music_helpers.music_player.get_file_async', side_effect=_slow_get_file):
                    await player.player_loop()
                assert player.broker.playing_heartbeat.await_count >= 3


@pytest.mark.asyncio
async def test_the_heartbeat_ends_when_told_to_stop(fake_context): #pylint:disable=redefined-outer-name
    '''Setting the stop event ends the heartbeat on its own, without a cancel and without another beat'''
    with with_mock_broker_player(fake_context) as player:
        stop = asyncio.Event()
        stop.set()
        await asyncio.wait_for(player._heartbeat('some-uuid', stop), timeout=1) #pylint:disable=protected-access
        player.broker.playing_heartbeat.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failing_heartbeat_does_not_stop_the_music(fake_context): #pylint:disable=redefined-outer-name
    '''The broker blipping is not a reason to cut the track off'''
    fake_context['guild'].voice_client = HoldingVoiceClient()
    with patch.object(music_player_module, 'HEARTBEAT_INTERVAL_SECONDS', 0.01):
        with with_mock_broker_player(fake_context) as player:
            with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
                player.broker.claim_next_track.return_value = claimed(media_download)
                player.broker.playing_heartbeat.side_effect = ConnectionError('broker down')
                player.logger = Mock()
                task = asyncio.create_task(player.player_loop())
                await until(lambda: player.broker.playing_heartbeat.await_count >= 3)
                assert not task.done()
                assert player.logger.warning.called

                player.set_next()
                await asyncio.wait_for(task, timeout=1)
                player.broker.finish_track.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_heartbeat_the_broker_no_longer_recognises_is_logged(fake_context): #pylint:disable=redefined-outer-name
    '''False means the broker thinks this track is not playing (the guild was closed, say)'''
    fake_context['guild'].voice_client = HoldingVoiceClient()
    with patch.object(music_player_module, 'HEARTBEAT_INTERVAL_SECONDS', 0.01):
        with with_mock_broker_player(fake_context) as player:
            with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
                player.broker.claim_next_track.return_value = claimed(media_download)
                player.broker.playing_heartbeat.return_value = False
                player.logger = Mock()
                task = asyncio.create_task(player.player_loop())
                await until(lambda: player.logger.warning.called)
                assert 'no longer lists' in player.logger.warning.call_args.args[0]
                player.set_next()
                await asyncio.wait_for(task, timeout=1)


# ---------------------------------------------------------------------------
# Staging the claimed file
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_player_loop_claim_with_s3_key_downloads(fake_context): #pylint:disable=redefined-outer-name
    """A claim carrying an s3_key fetches the file from S3 before playback."""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.broker.claim_next_track.return_value = claimed(
                media_download, s3_key='track.mp3', bucket_name='my-bucket')

            with fake_s3_download() as mock_get:
                await player.player_loop()
                mock_get.assert_called_once_with('my-bucket', 'track.mp3', mock_get.call_args[0][2])


@pytest.mark.asyncio
async def test_player_loop_slow_staging_logs_warning(fake_context): #pylint:disable=redefined-outer-name
    """Staging past PLAY_STAGING_SLOW_SECONDS escalates the timing line to WARNING so a prod
    stall is visible and attributable."""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.broker.claim_next_track.return_value = claimed(
                media_download, s3_key='track.mp3', bucket_name='my-bucket')
            player.logger = Mock()

            def _fake_get_file(_bucket, _key, dest):
                Path(dest).write_bytes(b'audio')

            # monotonic: the idle deadline, the start and end of the S3 fetch, then the moment the track starts
            with patch('discord_gateway.cogs.music_helpers.music_player.get_file_async', side_effect=_fake_get_file), \
                 patch('discord_gateway.cogs.music_helpers.music_player.monotonic', side_effect=[0.0, 0.0, 7.0, 7.0]):
                await player.player_loop()
            staging = [c for c in player.logger.warning.call_args_list if 'Play staging' in c.args[0]]
            assert len(staging) == 1
            assert staging[0].args[3] == pytest.approx(7.0)


@pytest.mark.asyncio
async def test_player_loop_fast_staging_logs_debug_not_warning(fake_context): #pylint:disable=redefined-outer-name
    """Sub-threshold staging logs the timing line at DEBUG, never WARNING."""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.broker.claim_next_track.return_value = claimed(
                media_download, s3_key='track.mp3', bucket_name='my-bucket')
            player.logger = Mock()

            def _fake_get_file(_bucket, _key, dest):
                Path(dest).write_bytes(b'audio')

            with patch('discord_gateway.cogs.music_helpers.music_player.get_file_async', side_effect=_fake_get_file), \
                 patch('discord_gateway.cogs.music_helpers.music_player.monotonic', side_effect=[0.0, 0.1, 0.3, 0.3]):
                await player.player_loop()
            assert not [c for c in player.logger.warning.call_args_list if 'Play staging' in c.args[0]]
            assert [c for c in player.logger.debug.call_args_list if 'Play staging' in c.args[0]]


# ---------------------------------------------------------------------------
# Cleanup leaves the broker's state to the caller
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_cleanup_leaves_the_brokers_queue_alone(fake_context): #pylint:disable=redefined-outer-name
    '''A restart must not clear the queue, so releasing the player's own resources touches nothing in the broker'''
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.current_media_download = media_download
            await player.cleanup()
            assert player.broker.mock_calls == []


async def _play_a_corrupt_object(player, media_download, key, report=None):
    """Claim a track whose object fails its digest on fetch, and run the loop once."""
    player.cache_bucket_name = 'cache-bucket'
    player.broker.report_corrupt_cache_object = report or AsyncMock(return_value=True)
    player.broker.claim_next_track.return_value = claimed(media_download, s3_key=key, bucket_name='my-bucket')
    with patch(GET_FILE, side_effect=ObjectDigestMismatch(f'Checksum mismatch downloading {key}')):
        await player.player_loop()


GET_FILE = 'discord_gateway.cogs.music_helpers.music_player.get_file_async'
CORRUPT_KEY = 'cache/youtube.abc.sha256-0123456789abcdef0123456789abcdef.pcm'


@pytest.mark.asyncio
async def test_a_cached_object_that_fails_its_digest_is_reported_and_the_track_skipped(fake_context): #pylint:disable=redefined-outer-name
    """The broker is told which object and which request, and the track is finished as skipped."""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await _play_a_corrupt_object(player, media_download, CORRUPT_KEY)
            player.broker.report_corrupt_cache_object.assert_awaited_once_with(
                media_download.media_request, CORRUPT_KEY)
            player.broker.finish_track.assert_awaited_once()
            assert player.broker.finish_track.await_args.args[2] is True


@pytest.mark.asyncio
async def test_a_queue_object_that_fails_its_digest_is_skipped_without_a_report(fake_context): #pylint:disable=redefined-outer-name
    """A queue/ object was bad when uploaded; the queue bucket's expiry removes it, not the cache's eviction."""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await _play_a_corrupt_object(player, media_download, CORRUPT_KEY.replace('cache/', 'queue/'))
            player.broker.report_corrupt_cache_object.assert_not_awaited()
            player.broker.finish_track.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_report_the_broker_cannot_take_does_not_stop_the_skip(fake_context): #pylint:disable=redefined-outer-name
    """A broker without the route yet (mid-deploy) is logged; the track is still skipped."""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.logger = Mock()
            await _play_a_corrupt_object(player, media_download, CORRUPT_KEY,
                                         report=AsyncMock(side_effect=ConnectionError('404')))
            assert any('Could not report' in str(call) for call in player.logger.warning.call_args_list)
            player.broker.finish_track.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_report_the_broker_declines_is_logged(fake_context): #pylint:disable=redefined-outer-name
    """The broker re-read the object and it was fine: it keeps it, and the gateway says so."""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_mock_broker_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            player.logger = Mock()
            await _play_a_corrupt_object(player, media_download, CORRUPT_KEY,
                                         report=AsyncMock(return_value=False))
            assert any('kept' in str(call) for call in player.logger.info.call_args_list)


# ---------------------------------------------------------------------------
# check_playback: a track the player believes is playing while the voice client is not
# ---------------------------------------------------------------------------

def _voice(playing=False, paused=False, connected=True):
    voice = Mock()
    voice.is_playing.return_value = playing
    voice.is_paused.return_value = paused
    voice.is_connected.return_value = connected
    return voice


@pytest.fixture(name='clock')
def clock_fixture(mocker):
    '''The player's monotonic clock, advanced by hand.'''
    now = [1000.0]
    mocker.patch.object(music_player_module, 'monotonic', side_effect=lambda: now[0])
    return now


def _playing_player(player, fake_context, voice, clock):  #pylint:disable=redefined-outer-name
    '''A player whose track started at the current clock, with the given voice client.'''
    fake_context['guild'].voice_client = voice
    player._playing_since = clock[0]  #pylint:disable=protected-access
    return player


def test_a_player_that_is_not_playing_a_track_is_never_stalled(fake_context, clock):  #pylint:disable=redefined-outer-name
    with with_music_player(fake_context) as player:
        fake_context['guild'].voice_client = _voice()
        clock[0] += 100
        assert not player.check_playback(grace_seconds=1)


def test_a_voice_client_that_is_playing_or_paused_is_not_stalled(fake_context, clock):  #pylint:disable=redefined-outer-name
    with with_music_player(fake_context) as player:
        for voice in (_voice(playing=True), _voice(paused=True)):
            _playing_player(player, fake_context, voice, clock)
            clock[0] += 100
            assert not player.check_playback(grace_seconds=1)
            clock[0] += 100
            assert not player.check_playback(grace_seconds=1)


def test_a_silent_voice_client_is_reported_once_after_the_grace_period(fake_context, clock, mocker):  #pylint:disable=redefined-outer-name
    exporter = record_spans(mocker)
    with with_music_player(fake_context) as player, \
            fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
        _playing_player(player, fake_context, _voice(connected=True), clock)
        player.current_media_download = media_download
        assert not player.check_playback(grace_seconds=15)  # first sighting starts the clock
        clock[0] += 14
        assert not player.check_playback(grace_seconds=15)
        clock[0] += 2
        assert player.check_playback(grace_seconds=15)
        clock[0] += 60
        assert not player.check_playback(grace_seconds=15)  # once per track
    (span,) = [span for span in exporter.get_finished_spans() if span.name == 'music.player_stalled']
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes['music.stall.voice_connected'] is True
    assert span.attributes['music.stall.seconds'] == 16.0
    assert span.attributes['music.stall.track_seconds'] == 16.0
    assert span.attributes['discord.guild'] == fake_context['guild'].id


def test_a_missing_voice_client_counts_as_not_playing(fake_context, clock):  #pylint:disable=redefined-outer-name
    '''No voice client at all is the clearest case of a track that is not playing. Reports through the real
    tracer, so the telemetry manifest sees the span with the track's attributes and a disconnected voice client.'''
    with with_music_player(fake_context) as player, \
            fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
        _playing_player(player, fake_context, None, clock)
        player.current_media_download = media_download
        player.check_playback(grace_seconds=5)
        clock[0] += 6
        assert player.check_playback(grace_seconds=5)


def test_the_clock_restarts_when_the_voice_client_plays_again(fake_context, clock):  #pylint:disable=redefined-outer-name
    '''A gap that ends is not a stall: the time not playing is counted from the latest silence.'''
    with with_music_player(fake_context) as player:
        voice = _playing_player(player, fake_context, _voice(), clock) and fake_context['guild'].voice_client
        player.check_playback(grace_seconds=10)
        clock[0] += 8
        voice.is_playing.return_value = True
        assert not player.check_playback(grace_seconds=10)
        voice.is_playing.return_value = False
        clock[0] += 8
        assert not player.check_playback(grace_seconds=10)
        clock[0] += 11
        assert player.check_playback(grace_seconds=10)


def test_a_track_that_is_ending_or_a_player_shutting_down_is_not_stalled(fake_context, clock):  #pylint:disable=redefined-outer-name
    with with_music_player(fake_context) as player:
        _playing_player(player, fake_context, _voice(), clock)
        player.check_playback(grace_seconds=1)
        clock[0] += 10
        player.next.set()
        assert not player.check_playback(grace_seconds=1)
        player.next.clear()
        player.shutdown_called = True
        assert not player.check_playback(grace_seconds=1)


# ---------------------------------------------------------------------------
# The object store read, over the real s3_client
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_staging_a_track_reads_it_from_the_object_store(fake_context, monkeypatch): #pylint:disable=redefined-outer-name
    '''Staging goes through the real s3_client call, not a stand-in, so the span the library opens around the read
    (`s3_client.get_file_async`) is one the pod's manifest declares.'''
    async def serve(request):
        assert request.path.endswith('/track.mp3')
        return web.Response(body=b'audio')

    app = web.Application()
    app.router.add_get('/{tail:.*}', serve)
    async with TestServer(app) as store:
        monkeypatch.setenv('AWS_ENDPOINT_URL_S3', str(store.make_url('')))
        monkeypatch.setenv('AWS_ACCESS_KEY_ID', 'test-key')
        monkeypatch.setenv('AWS_SECRET_ACCESS_KEY', 'test-secret')
        monkeypatch.setenv('S3_BACKEND', 's3')
        with with_mock_broker_player(fake_context) as player:
            staged = await player._ensure_staged(  #pylint:disable=protected-access
                'media-uuid', 'discord_data_queue', 'track.mp3')
            assert staged.read_bytes() == b'audio'
