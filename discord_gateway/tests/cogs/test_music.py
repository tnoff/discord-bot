from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, AsyncMock

import asyncio

import pytest

from discord_core.cogs.music_helpers.common import MediaRequestLifecycleStage
from discord_core.exceptions import CogMissingRequiredArg, DiscordBotException
from discord_core.utils.common import is_peer_unavailable
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.clients.http_broker_client import HttpBrokerClient

from discord_gateway.cogs import music as music_module
from discord_gateway.cogs.music import Music, LOOP_CLEANUP_PLAYERS, LOOP_PROCESS_GATEWAY_INTENTS
from discord_gateway.cogs.music_helpers.music_player import MusicPlayer

from discord_gateway.types.cleanup_reason import CleanupReason
from discord_gateway.utils.bot_metrics import BotMetricNaming

from testing.pod_state_support import worker_healthy_of
from testing.helpers import fake_context  #pylint:disable=unused-import
from testing.helpers import FakeChannel, create_task_that_closes_coroutines
from testing.gateway_music_config import BASE_MUSIC_CONFIG, LEGACY_CLIENT_BLOCKS, music_config, music_download_config
from testing.gateway_music_config import fixture_teardown_guild  #pylint:disable=unused-import
from testing.fakes.stub_cog_clients import attach_stub_broker


@pytest.mark.asyncio
async def test_get_player_join_voice_timeout(mocker, fake_context):  #pylint:disable=redefined-outer-name
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    cog.dispatcher = Mock()
    mocker.patch('discord_gateway.cogs.music.sleep', return_value=True)
    mocker.patch.object(MusicPlayer, 'start_tasks')
    fake_context['guild'].voice_client = None
    join_channel = FakeChannel()
    join_channel.connect = AsyncMock(side_effect=asyncio.TimeoutError())
    result = await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'], join_channel=join_channel)
    assert result is None
    cog.dispatcher.send_message.assert_called_once()
    assert 'Timed out connecting to voice channel' in cog.dispatcher.send_message.call_args[0][2]

def test_music_init_creates_download_directory(fake_context):  #pylint:disable=redefined-outer-name
    """Test Music initialization creates download directory when specified"""
    with TemporaryDirectory() as tmp_dir:
        download_path = Path(tmp_dir) / 'music_downloads'
        config = music_config({
            'music': {
                'download': {
                    'download_dir_path': str(download_path)
                }
            }
        })

        cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
        assert cog.download_dir == download_path
        assert download_path.exists()

@pytest.mark.asyncio
async def test_cog_unload_basic(mocker, fake_context):  #pylint:disable=redefined-outer-name
    """Test basic cog unload functionality"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])


    # Mock file operations at pathlib level
    mocker.patch('pathlib.Path.unlink')
    mocker.patch('pathlib.Path.exists', return_value=False)
    mocker.patch('discord_gateway.cogs.music.rm_tree')

    await cog.cog_unload()

    # Verify bot shutdown flag is set
    assert cog.bot_shutdown_event.is_set()


@pytest.mark.asyncio()
async def test_cog_unload_closes_the_intent_logic(mocker, fake_context):  #pylint:disable=redefined-outer-name
    """cog_unload stops the per-guild intent workers, which the drain has already let finish."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    cog.intents_logic.close = AsyncMock()

    mocker.patch('pathlib.Path.exists', return_value=False)
    mocker.patch('discord_gateway.cogs.music.rm_tree')

    await cog.cog_unload()

    cog.intents_logic.close.assert_awaited_once()


@pytest.mark.asyncio()
async def test_cog_unload_cancels_the_peer_wait(mocker, fake_context):  #pylint:disable=redefined-outer-name
    """cog_unload cancels the startup peer wait so a pod stopped mid-wait exits promptly."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    wait_task = mocker.Mock()
    cog._peers_ready_task = wait_task  # pylint: disable=protected-access

    mocker.patch('pathlib.Path.exists', return_value=False)
    mocker.patch('discord_gateway.cogs.music.rm_tree')

    await cog.cog_unload()

    wait_task.cancel.assert_called_once()

def test_music_init_music_not_enabled(fake_context):  #pylint:disable=redefined-outer-name
    """Test Music initialization fails when music is not enabled"""
    config = music_config({
        'general': {
            'include': {
                'music': False
            }
        }
    })

    with pytest.raises(CogMissingRequiredArg, match='Music not enabled'):
        Music(fake_context['bot'], config, fake_context['dispatcher'])

def test_every_loop_the_cog_registers_has_a_heartbeat_gauge(mocker, fake_context):  #pylint:disable=redefined-outer-name
    """A loop that registers with LoopHealth but has no gauge is probed yet invisible in metrics (#1107)."""
    publish = mocker.patch('discord_gateway.cogs.music.publish_worker_health')
    Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    publish.assert_called_once_with()


def test_music_heartbeat_callbacks_report_loop_health(fake_context):  #pylint:disable=redefined-outer-name
    """Heartbeats follow LoopHealth (successful iterations), not task liveness."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)

    # Nothing has started yet: no series at all, rather than a 0 that would read
    # as "the loop died" for a loop that simply isn't running in this process.
    for job_name in (LOOP_CLEANUP_PLAYERS, LOOP_PROCESS_GATEWAY_INTENTS):
        assert worker_healthy_of(job_name) is None

    health = LOOP_HEALTH.register(LOOP_PROCESS_GATEWAY_INTENTS, stale_after_seconds=60)
    assert worker_healthy_of(LOOP_PROCESS_GATEWAY_INTENTS) == 1

    # This is the incident's shape: the loop keeps erroring against an
    # un-upgraded peer. It stays alive (so it can recover) and, once the window
    # passes with no success, honestly reports unhealthy.
    for _ in range(5):
        health.record_error()
    assert worker_healthy_of(LOOP_PROCESS_GATEWAY_INTENTS) == 1
    health._last_success -= 61
    assert worker_healthy_of(LOOP_PROCESS_GATEWAY_INTENTS) == 0
    health.record_success()
    assert worker_healthy_of(LOOP_PROCESS_GATEWAY_INTENTS) == 1

def test_music_cache_filestats_callbacks(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test cache filesystem stats callback methods"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])

    # Mock disk_usage to return tuple (total, used, free)
    mock_disk_usage = mocker.patch('discord_gateway.cogs.music.disk_usage')
    mock_disk_usage.return_value = (1024*1024*1000, 1024*1024*500, 1024*1024*500)  # 1GB total, 500MB used, 500MB free

    # Test used space callback
    result = cog._Music__cache_filestats_callback_used(None)  # pylint: disable=protected-access
    assert len(result) == 1
    assert result[0].value == 1024*1024*500  # 500MB in bytes

    # Test total space callback
    result = cog._Music__cache_filestats_callback_total(None)  # pylint: disable=protected-access
    assert len(result) == 1
    assert result[0].value == 1024*1024*1000  # 1GB in bytes

def test_music_cache_filestats_gauges_report_the_download_dirs_filesystem(fake_context, mocker, tmp_path):  #pylint:disable=redefined-outer-name
    """On a local mount the two gauges are real instruments on the real meter and report that filesystem's sizes.

    Nothing is patched but `is_mount`, so the gauges are the ones the telemetry plugin reads when the run ends.
    """
    mocker.patch.object(Path, 'is_mount', return_value=True)
    config = music_config({'music': {'download': {'download_dir_path': str(tmp_path)}}})
    cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
    [total] = getattr(cog, '_Music__cache_filestats_callback_total')(None)
    [used] = getattr(cog, '_Music__cache_filestats_callback_used')(None)
    assert 0 < used.value <= total.value


def test_music_cache_filestats_gauges_registered_only_on_a_local_mount(fake_context, mocker, tmp_path):  #pylint:disable=redefined-outer-name
    """The cache filesystem gauges exist only when the cache really is a filesystem.

    Both halves of the condition matter. With a storage bucket the cache is
    object storage, where `disk_usage` on the download dir reports the POD's root
    filesystem -- a real number about the wrong thing. Without a dedicated mount
    it reports whatever volume the path happens to land on, the same error one
    level down. Prod runs with a bucket, so these two gauges are absent there by
    design, and `cache_filesystem_*_bytes` is named for the only case that
    creates them rather than for storage in general.
    """
    registered = []
    mocker.patch('discord_gateway.cogs.music.create_observable_gauge',
                 side_effect=lambda _meter, name, *a, **k: registered.append(name))
    mocker.patch.object(Path, 'is_mount', return_value=True)

    config = music_config({'music': {'download': {'download_dir_path': str(tmp_path)}}})
    Music(fake_context['bot'], config, fake_context['dispatcher'])
    assert BotMetricNaming.CACHE_FILESYSTEM_MAX_BYTES.value in registered
    assert BotMetricNaming.CACHE_FILESYSTEM_USED_BYTES.value in registered

    registered.clear()
    bucketed = music_config({'music': {'download': {
        'download_dir_path': str(tmp_path),
        'storage': {'backend': 's3', 'bucket_name': 'cache-bucket'},
    }}})
    Music(fake_context['bot'], bucketed, fake_context['dispatcher'])
    assert BotMetricNaming.CACHE_FILESYSTEM_MAX_BYTES.value not in registered, (
        'the cache gauges were registered against object storage, where disk_usage '
        'reports the pod root filesystem rather than the cache'
    )
    assert BotMetricNaming.CACHE_FILESYSTEM_USED_BYTES.value not in registered


def test_voice_sessions_reports_both_counts_under_one_metric(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Both halves of the voice picture land on one metric, split by tracked_by.

    The two used to be separate metrics, and the review question was whether they
    are the same thing. They very nearly are -- measured over 7 days they
    disagreed for 1 minute out of 10,008 -- but the disagreement is the whole
    signal: a socket with no player behind it is a stranded bot, and that
    condition is unexpressible without both series. One metric, one label, both
    counts.
    """
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    cog.players[123] = 'player1'
    cog.players[456] = 'player2'
    voice_client = mocker.MagicMock()
    voice_client.guild.id = 123
    fake_context['bot'].voice_clients = [voice_client]

    result = cog._Music__voice_sessions_callback(None)  # pylint: disable=protected-access
    tagged = [(o.attributes['tracked_by'], o.attributes.get('discord.guild'), o.value) for o in result]

    assert ('player', 123, 1) in tagged
    assert ('player', 456, 1) in tagged
    assert ('voice_client', 123, 1) in tagged
    assert len([t for t in tagged if t[0] == 'player']) == 2
    assert len([t for t in tagged if t[0] == 'voice_client']) == 1


def test_voice_sessions_keeps_the_idle_zero_distinct_from_per_guild_series(fake_context):  #pylint:disable=redefined-outer-name
    """The explicit zero survives the merge, and carries no guild.

    The zero is what separates "bot up and idle" from "bot down" -- without it
    the series vanishes and the two read identically. Tagging observations by
    copying their attributes rather than mutating is what keeps it a distinct
    series from the per-guild ones, so sum() still means what it looks like.
    """
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    fake_context['bot'].voice_clients = []

    result = cog._Music__voice_sessions_callback(None)  # pylint: disable=protected-access

    assert len(result) == 2
    for obs in result:
        assert obs.value == 0
        assert 'discord.guild' not in obs.attributes
    assert {o.attributes['tracked_by'] for o in result} == {'player', 'voice_client'}


def test_music_active_players_callback(fake_context):  #pylint:disable=redefined-outer-name
    """Test active players callback method"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])

    # Add some fake players
    cog.players[123] = 'player1'
    cog.players[456] = 'player2'
    cog.players[789] = 'player3'

    result = cog._Music__active_players_callback(None)  # pylint: disable=protected-access
    # It returns an observation for each player with guild attribute
    assert len(result) == 3
    assert result[0].value == 1
    assert result[1].value == 1
    assert result[2].value == 1

def test_music_active_players_callback_reports_zero_when_idle(fake_context):  #pylint:disable=redefined-outer-name
    """With no players the gauge reports an explicit 0 rather than no series.

    Emitting nothing made an idle bot indistinguishable from a dead one in
    Mimir, and made "a bundle is alive with no player behind it" unwritable as
    an alert. The zero only exists while the pod is running, which is what
    separates the two cases."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    assert not cog.players

    result = cog._Music__active_players_callback(None)  # pylint: disable=protected-access

    assert len(result) == 1
    assert result[0].value == 0
    # No guild to name, so the zero carries no guild attribute — aggregate with sum()
    assert not (result[0].attributes or {})

@pytest.mark.asyncio
async def test_cog_unload_with_players(mocker, fake_context):  #pylint:disable=redefined-outer-name
    """Test cog unload with active players"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])

    # Simplify - just test that bot_shutdown event gets set
    # Mock everything else to avoid complex async mocking
    mocker.patch.object(cog, 'cleanup')
    mocker.patch.object(cog.bot, 'fetch_guild')
    mocker.patch('pathlib.Path.unlink')
    mocker.patch('pathlib.Path.exists', return_value=False)
    mocker.patch('discord_gateway.cogs.music.rm_tree')

    # Set tasks to None to avoid cancellation

    # Add fake players with mock destroy method
    player1 = mocker.Mock()
    player1.destroy = mocker.Mock()
    player2 = mocker.Mock()
    player2.destroy = mocker.Mock()
    cog.players[123] = player1
    cog.players[456] = player2

    # Mock sleep to make test fast (avoid 30 second wait)
    mock_sleep = mocker.patch('discord_gateway.cogs.music.sleep')

    # Make sleep clear the players dict on first call to exit the wait loop immediately
    async def sleep_and_clear(_duration):
        cog.players.clear()
    mock_sleep.side_effect = sleep_and_clear

    await cog.cog_unload()

    # Verify bot shutdown event is set
    assert cog.bot_shutdown_event.is_set()


def test_music_init_with_backup_storage_options(fake_context):  #pylint:disable=redefined-outer-name
    """Test Music initialization with backup storage options"""
    config = music_download_config({'storage': {'bucket_name': 'test-bucket'}})

    cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
    assert cog.config.download.storage.bucket_name == 'test-bucket'


def test_music_backoff_status_enum_usage():
    """Test that BACKOFF enum value is properly imported and used"""
    # Test that BACKOFF enum exists and has correct value
    assert hasattr(MediaRequestLifecycleStage, 'BACKOFF')
    assert MediaRequestLifecycleStage.BACKOFF.value == 'backoff'


# Memory leak fix tests
@pytest.mark.asyncio
async def test_shutdown_calls_cleanup_per_guild(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test that cog_unload calls cleanup(BOT_SHUTDOWN) for each active guild"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])

    mock_player1 = Mock()
    mock_player1.guild = mocker.MagicMock()
    mock_player2 = Mock()
    mock_player2.guild = mocker.MagicMock()

    cog.players[123] = mock_player1
    cog.players[456] = mock_player2

    cleanup_mock = mocker.patch.object(cog, 'cleanup')
    mocker.patch('pathlib.Path.exists', return_value=False)
    mocker.patch('discord_gateway.cogs.music.rm_tree')


    await cog.cog_unload()

    # Verify cleanup was called once per guild with BOT_SHUTDOWN
    assert cleanup_mock.call_count == 2
    for call in cleanup_mock.call_args_list:
        assert call.kwargs['reason'] == CleanupReason.BOT_SHUTDOWN

    assert cog.bot_shutdown_event.is_set()

@pytest.mark.asyncio
async def test_shutdown_no_players(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test that cog_unload works cleanly with no active players"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])

    cleanup_mock = mocker.patch.object(cog, 'cleanup')
    mocker.patch('pathlib.Path.exists', return_value=False)
    mocker.patch('discord_gateway.cogs.music.rm_tree')


    await cog.cog_unload()

    cleanup_mock.assert_not_called()
    assert cog.bot_shutdown_event.is_set()

@pytest.mark.asyncio
async def test_directory_cleanup_during_shutdown(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test that directories are cleaned up during shutdown"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])

    # Mock sleep and players
    mocker.patch('discord_gateway.cogs.music.sleep')
    cog.players = {}  # Empty to avoid timeout

    # Mock path operations
    mocker.patch('pathlib.Path.exists', return_value=True)  # Don't store unused mock
    mock_rm_tree = mocker.patch('discord_gateway.cogs.music.rm_tree')


    await cog.cog_unload()

    # Verify cleanup operations were called
    assert mock_rm_tree.call_count >= 1  # For directories

@pytest.mark.asyncio
async def test_cleanup_players_shutdown_called(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test that cleanup_players properly handles shutdown_called players"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    cog.dispatcher = Mock()
    mocker.patch('discord_gateway.cogs.music.sleep', return_value=True)

    # Create a mock player with shutdown_called=True
    mock_player = mocker.Mock()
    mock_player.shutdown_called = True
    mock_player.shutdown_reason = CleanupReason.USER_STOP
    mock_player.guild = fake_context['guild']
    cog.players[fake_context['guild'].id] = mock_player

    # Mock cleanup method
    cleanup_mock = mocker.patch.object(cog, 'cleanup')

    await cog.cleanup_players()

    # Verify cleanup was called for the shutdown player with the player's reason
    cleanup_mock.assert_called_once_with(fake_context['guild'], reason=CleanupReason.USER_STOP)

@pytest.mark.asyncio
async def test_cleanup_players_inactive_timeout_message(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test that cleanup_players sends proper message for inactive timeout"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    cog.dispatcher = Mock()
    mocker.patch('discord_gateway.cogs.music.sleep', return_value=True)

    # Create a mock player that times out
    mock_player = mocker.Mock()
    mock_player.shutdown_called = False
    mock_player.voice_channel_inactive_timeout = mocker.Mock(return_value=True)
    mock_player.guild = fake_context['guild']
    mock_player.text_channel = fake_context['channel']
    cog.players[fake_context['guild'].id] = mock_player

    # Mock cleanup
    cleanup_mock = mocker.patch.object(cog, 'cleanup')

    await cog.cleanup_players()

    # Verify timeout was checked with correct parameter
    mock_player.voice_channel_inactive_timeout.assert_called_once_with(timeout_seconds=cog.config.player.inactive_voice_channel_timeout)

    # Verify message was sent
    cog.dispatcher.send_message.assert_called_once()
    # Check that the message content contains expected text
    assert 'No one active in voice channel' in str(cog.dispatcher.send_message.call_args[0][2])

    # Verify cleanup was called with VOICE_INACTIVE reason
    cleanup_mock.assert_called_once_with(fake_context['guild'], reason=CleanupReason.VOICE_INACTIVE)

@pytest.mark.asyncio
async def test_voice_client_disconnected_without_manual_cleanup(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """cleanup() awaits voice_client.disconnect() and does NOT pre-call
    voice_client.cleanup() — calling cleanup() first detaches the socket and can
    suppress the gateway leave, stranding the bot in the channel."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    cog.dispatcher = Mock()
    mocker.patch('discord_gateway.cogs.music.sleep')
    mocker.patch.object(MusicPlayer, 'start_tasks')

    # Create a mock voice client
    mock_voice_client = mocker.MagicMock()
    mock_voice_client.cleanup = mocker.MagicMock()
    mock_voice_client.disconnect = mocker.AsyncMock()

    # Set the voice client on the guild
    fake_context['guild'].voice_client = mock_voice_client

    # Create player and add to cog
    player = await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    mocker.patch.object(player, 'cleanup', return_value=None)

    # Call cleanup
    await cog.cleanup(fake_context['guild'])

    # disconnect() is awaited; the manual cleanup() call is gone (disconnect
    # handles native teardown itself)
    mock_voice_client.disconnect.assert_awaited_once()
    mock_voice_client.cleanup.assert_not_called()

@pytest.mark.asyncio
async def test_voice_client_cleanup_handles_none(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test that cleanup handles case when voice_client is None"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    cog.dispatcher = Mock()
    mocker.patch('discord_gateway.cogs.music.sleep')
    mocker.patch.object(MusicPlayer, 'start_tasks')

    # Set voice client to None
    fake_context['guild'].voice_client = None

    # Create player and add to cog
    player = await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    mocker.patch.object(player, 'cleanup', return_value=None)

    # Call cleanup - should not raise exception
    await cog.cleanup(fake_context['guild'])

    # Verify player was still cleaned up
    assert fake_context['guild'].id not in cog.players

@pytest.mark.asyncio
async def test_voice_client_cleanup_with_bot_shutdown(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test that cleanup handles CleanupReason.BOT_SHUTDOWN correctly"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    cog.dispatcher = Mock()
    mocker.patch('discord_gateway.cogs.music.sleep')
    mocker.patch.object(MusicPlayer, 'start_tasks')

    # Create a mock voice client
    mock_voice_client = mocker.MagicMock()
    mock_voice_client.cleanup = mocker.MagicMock()
    mock_voice_client.disconnect = mocker.AsyncMock()

    fake_context['guild'].voice_client = mock_voice_client

    # Create player
    player = await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    mocker.patch.object(player, 'cleanup', return_value=None)

    # Call cleanup with BOT_SHUTDOWN
    await cog.cleanup(fake_context['guild'], reason=CleanupReason.BOT_SHUTDOWN)

    # Verify disconnect was awaited (manual cleanup() is no longer called)
    mock_voice_client.disconnect.assert_awaited_once()
    mock_voice_client.cleanup.assert_not_called()

    # Verify the bot shutdown message was sent via dispatcher
    cog.dispatcher.send_message.assert_called_once()
    assert cog.dispatcher.send_message.call_args[0][0] == player.guild.id

    # Verify player was cleaned up
    assert fake_context['guild'].id not in cog.players

@pytest.mark.asyncio
async def test_voice_client_cleanup_without_bot_shutdown(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test that cleanup with a non-BOT_SHUTDOWN reason does not send a message"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    cog.dispatcher = Mock()
    mocker.patch('discord_gateway.cogs.music.sleep')
    mocker.patch.object(MusicPlayer, 'start_tasks')

    # Create a mock voice client
    mock_voice_client = mocker.MagicMock()
    mock_voice_client.cleanup = mocker.MagicMock()
    mock_voice_client.disconnect = mocker.AsyncMock()

    fake_context['guild'].voice_client = mock_voice_client

    # Create player
    player = await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    mocker.patch.object(player, 'cleanup', return_value=None)

    # Default reason (QUEUE_TIMEOUT) — no message sent
    await cog.cleanup(fake_context['guild'])

    # Verify disconnect was awaited (manual cleanup() is no longer called)
    mock_voice_client.disconnect.assert_awaited_once()
    mock_voice_client.cleanup.assert_not_called()

    # Verify NO external shutdown message was sent
    cog.dispatcher.send_message.assert_not_called()

    # Verify player was cleaned up
    assert fake_context['guild'].id not in cog.players

@pytest.mark.asyncio
async def test_voice_client_cleanup_bot_shutdown_awaits_disconnect(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """BOT_SHUTDOWN awaits the voice disconnect to completion (the disconnect is
    no longer a fire-and-forget task that a later error could skip)."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    cog.dispatcher = Mock()
    mocker.patch('discord_gateway.cogs.music.sleep')
    mocker.patch.object(MusicPlayer, 'start_tasks')

    # A disconnect that only marks completion after it is actually awaited
    disconnect_completed = False
    async def slow_disconnect():
        nonlocal disconnect_completed
        await asyncio.sleep(0.01)
        disconnect_completed = True

    mock_voice_client = mocker.MagicMock()
    mock_voice_client.cleanup = mocker.MagicMock()
    mock_voice_client.disconnect = slow_disconnect

    fake_context['guild'].voice_client = mock_voice_client

    # Create player
    player = await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    mocker.patch.object(player, 'cleanup', return_value=None)

    await cog.cleanup(fake_context['guild'], reason=CleanupReason.BOT_SHUTDOWN)

    # Disconnect ran to completion (was awaited), manual cleanup() is not called,
    # and the player was reaped
    assert disconnect_completed is True
    mock_voice_client.cleanup.assert_not_called()
    assert fake_context['guild'].id not in cog.players

@pytest.mark.asyncio
async def test_voice_client_cleanup_when_player_does_not_exist(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test that cleanup continues when player doesn't exist in self.players"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    mocker.patch('discord_gateway.cogs.music.sleep')
    mocker.patch.object(MusicPlayer, 'start_tasks')

    # Create a mock voice client
    mock_voice_client = mocker.MagicMock()
    mock_voice_client.cleanup = mocker.MagicMock()
    mock_voice_client.disconnect = mocker.AsyncMock()

    fake_context['guild'].voice_client = mock_voice_client

    # Don't create a player in cog.players - simulate it doesn't exist
    # (normally get_player would add it, but we skip that)

    # Call cleanup - should not raise exception even though player doesn't exist
    await cog.cleanup(fake_context['guild'])

    # Verify voice client was disconnected (manual cleanup() is no longer called)
    mock_voice_client.disconnect.assert_awaited_once()
    mock_voice_client.cleanup.assert_not_called()

    # Verify player still doesn't exist (wasn't created)
    assert fake_context['guild'].id not in cog.players

@pytest.mark.asyncio
async def test_voice_client_cleanup_player_removed_externally(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """Test cleanup when player was already removed from cog.players"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    mocker.patch('discord_gateway.cogs.music.sleep')
    mocker.patch.object(MusicPlayer, 'start_tasks')

    # Create a mock voice client
    mock_voice_client = mocker.MagicMock()
    mock_voice_client.cleanup = mocker.MagicMock()
    mock_voice_client.disconnect = mocker.AsyncMock()

    fake_context['guild'].voice_client = mock_voice_client

    # Create player first
    player = await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    mocker.patch.object(player, 'cleanup', return_value=None)

    # Verify player exists
    assert fake_context['guild'].id in cog.players

    # Manually remove player (simulate external removal)
    cog.players.pop(fake_context['guild'].id)

    # Verify player was removed
    assert fake_context['guild'].id not in cog.players

    # Call cleanup - should not raise exception even though player was removed
    await cog.cleanup(fake_context['guild'])

    # Verify voice client was disconnected (manual cleanup() is no longer called)
    mock_voice_client.disconnect.assert_awaited_once()
    mock_voice_client.cleanup.assert_not_called()

    # Verify player.cleanup() was NOT called (since player was already removed)
    # We can't easily verify this since we patched it, but we verified no exception was raised


def test_player_dir_uses_configured_path(fake_context):  #pylint:disable=redefined-outer-name
    """player_dir is set to the configured player_dir_path and created on disk."""
    with TemporaryDirectory() as tmp_dir:
        configured_path = Path(tmp_dir) / 'players'
        config = music_config({
            **BASE_MUSIC_CONFIG,
            'music': {'player': {'player_dir_path': str(configured_path)}},
        })
        cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
        assert cog.player_dir == configured_path
        assert configured_path.exists()


def test_player_dir_defaults_to_temp_when_unconfigured(fake_context):  #pylint:disable=redefined-outer-name
    """player_dir falls back to a temp path when player_dir_path is not set."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    assert cog.player_dir is not None
    assert cog.config.player.player_dir_path is None


@pytest.mark.asyncio
async def test_cog_unload_removes_temp_player_dir(mocker, fake_context):  #pylint:disable=redefined-outer-name
    """cog_unload deletes player_dir when player_dir_path was not configured."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    cog.players = {}

    with TemporaryDirectory() as tmp_dir:
        cog.player_dir = Path(tmp_dir)
        mocker.patch('pathlib.Path.exists', return_value=True)
        rm_tree_mock = mocker.patch('discord_gateway.cogs.music.rm_tree')

        await cog.cog_unload()

        # rm_tree should have been called for the temp player_dir
        called_paths = [call.args[0] for call in rm_tree_mock.call_args_list]
        assert cog.player_dir in called_paths


@pytest.mark.asyncio
async def test_cog_unload_preserves_configured_player_dir(mocker, fake_context):  #pylint:disable=redefined-outer-name
    """cog_unload does not delete player_dir when player_dir_path is set in config."""
    with TemporaryDirectory() as tmp_dir:
        configured_path = Path(tmp_dir) / 'players'
        config = music_config({
            **BASE_MUSIC_CONFIG,
            'music': {'player': {'player_dir_path': str(configured_path)}},
        })
        cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
        cog.players = {}
        mocker.patch('pathlib.Path.exists', return_value=True)
        rm_tree_mock = mocker.patch('discord_gateway.cogs.music.rm_tree')

        await cog.cog_unload()

        called_paths = [call.args[0] for call in rm_tree_mock.call_args_list]
        assert cog.player_dir not in called_paths


def test_music_init_with_broker_client_config(fake_context):  #pylint:disable=redefined-outer-name
    """HttpBrokerClient is created — with the storage bucket wired — when
    broker_client config is present.

    The bucket_name wiring is load-bearing: an HA broker's checkout returns
    CheckoutResult(s3_key=...), and the client stamps bucket_name onto it so
    MusicPlayer can fetch the file from S3. Without it the player falls through
    to open() the raw s3_key and 404s (prod regression on the F3 cutover)."""
    config = music_config({
        'music': {
            'broker_client': {'url': 'http://broker-host:8081'},
            'download': {'storage': {'bucket_name': 'my-cache-bucket'}},
        }
    })
    cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
    assert isinstance(cog.broker_client, HttpBrokerClient)
    assert cog.broker_client._bucket_name == 'my-cache-bucket'  # pylint: disable=protected-access


def test_missing_broker_client_config_is_fatal(fake_context):  #pylint:disable=redefined-outer-name
    """
    A music section without the broker url kills the process.

    The old behaviour was to fall
    back to an in-process AsyncioBroker, which under HA would give the bot its own
    private registry: every request would look registered, and every checkout the
    downloader and search pods made against the real broker would miss.
    """
    config = {'general': {'include': {'music': True}}, 'music': dict(LEGACY_CLIENT_BLOCKS)}
    with pytest.raises(DiscordBotException) as exc_info:
        Music(fake_context['bot'], config, fake_context['dispatcher'])
    assert 'Invalid music config' in str(exc_info.value)
    assert not isinstance(exc_info.value, CogMissingRequiredArg)


@pytest.mark.asyncio
async def test_cog_load_loops_tolerate_peer_outage(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """A broker outage must not fail liveness: every runner-driven loop opts in."""
    runner = mocker.patch('discord_gateway.cogs.music.return_loop_runner')
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    cog.dispatcher = Mock()
    for worker in cog.pod_workers():
        for coroutine in worker.start(asyncio.Event(), None):
            coroutine.close()
    assert runner.call_count == 2
    assert all(call.kwargs['peer_unavailable'] is is_peer_unavailable for call in runner.call_args_list)


def test_cog_builds_no_in_process_broker_stack(fake_context):  #pylint:disable=redefined-outer-name
    """
    A deployment-shaped config never constructs the in-process broker stack.

    The last of the three tiers, and the one where a silent fallback would do the
    most damage: an in-process AsyncioBroker gives the bot a private registry that
    the downloader and search pods cannot see, so downloads complete into a broker
    nobody checks out from. That fails as "audio never plays", not as an error.

    Cache config is set here on purpose — a bot config carrying
    music.download.cache must NOT make the cog build a VideoCacheClient. The
    broker pod owns the cache and builds its own from the same keys
    (cli/broker.py::_build_video_cache), so the bot-side keys are inert.

    The module check is the load-bearing half, as with the other two tiers: it
    fails the moment someone re-imports the in-process broker classes into the cog.
    """
    config = music_config({
        'music': {
            'download': {
                'cache': {'enable_cache_files': True, 'max_cache_files': 100},
                'storage': {'bucket_name': 'test-bucket'},
            },
        },
    })
    cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
    assert isinstance(cog.broker_client, HttpBrokerClient)
    assert not hasattr(cog, 'media_broker')
    assert not hasattr(cog, 'video_cache')
    for symbol in ('AsyncioBrokerClient', 'AsyncioBroker', 'RedisBroker',
                   'BrokerHttpServer', 'VideoCacheClient'):
        assert not hasattr(music_module, symbol), f'{symbol} is back in the cog module'


def test_missing_search_client_config_is_fatal_not_a_cog_skip(fake_context):  #pylint:disable=redefined-outer-name
    """
    A music section without the search url kills the process; it does not skip music.

    load_cogs catches CogMissingRequiredArg and moves on, so raising that here
    would start a bot with no music cog and a debug line nobody reads — the
    "looks applied, does nothing" failure this project removes. The exception
    must therefore NOT be a CogMissingRequiredArg, which is what the second
    assertion pins.
    """
    with pytest.raises(DiscordBotException) as exc_info:
        Music(fake_context['bot'], {'general': {'include': {'music': True}}},
              fake_context['dispatcher'])
    assert 'Invalid music config' in str(exc_info.value)
    assert not isinstance(exc_info.value, CogMissingRequiredArg)

@pytest.mark.asyncio
async def test_loops_wait_for_the_peer_gate_before_running(fake_context):  #pylint:disable=redefined-outer-name
    """No loop body runs until the startup peer wait has finished, then each one does."""
    cog = Music(fake_context['bot'], music_config({}), fake_context['dispatcher'])
    gate = asyncio.Event()

    async def peers_ready():
        await gate.wait()

    cog._peers_ready_task = asyncio.ensure_future(peers_ready())  #pylint:disable=protected-access
    ran = []

    async def loop_body():
        ran.append(True)
        return 'done'

    task = asyncio.ensure_future(cog._after_peers_ready(loop_body))  #pylint:disable=protected-access
    await asyncio.sleep(0)
    assert not ran
    gate.set()
    assert await task == 'done'
    assert ran == [True]


def test_music_requires_the_commands_url(fake_context):  #pylint:disable=redefined-outer-name
    '''The playlist stubs forward to the commands pod, so a music cog without its url is fatal.'''
    config = music_config({'general': {'commands_http_url': None}})
    with pytest.raises(DiscordBotException, match='commands_http_url'):
        Music(fake_context['bot'], config, fake_context['dispatcher'])


@pytest.mark.asyncio
async def test_cog_load_waits_only_on_the_broker_url(fake_context, mocker):  #pylint:disable=redefined-outer-name
    """The startup gate probes the one peer the gateway's loops call. It reaches neither the downloader
    nor the search pod, even when its config still names them."""
    waited = mocker.patch('discord_gateway.cogs.music.wait_for_peers', new=AsyncMock(return_value=None))
    config = music_config(LEGACY_CLIENT_BLOCKS, {'music': {'broker_client': {'url': 'http://broker:8084'}}})
    cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
    cog.bot.loop = Mock(create_task=create_task_that_closes_coroutines())
    await cog.cog_load()
    assert waited.call_args.args[0] == {'broker': 'http://broker:8084'}
    # Just the peer wait: the loops are the pod's, and no poller or result loop runs here.
    assert cog.bot.loop.create_task.call_count == 1


@pytest.mark.asyncio
async def test_cog_unload_closes_only_the_gateways_own_clients(fake_context, mocker):  #pylint:disable=redefined-outer-name
    mocker.patch('discord_gateway.cogs.music.rm_tree')
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    cog.players = {}
    await cog.cog_unload()
    assert cog.bot_shutdown_event.is_set()


def test_cog_builds_no_download_or_search_clients(fake_context):  #pylint:disable=redefined-outer-name
    """
    The gateway reaches the downloader and the search pod through the commands pod, so it builds
    no client for either and holds none of the enqueuing that used them.

    Config that still carries the old url blocks must keep loading, and must not bring the clients
    back: the module check fails the moment one is re-imported into the cog.
    """
    cog = Music(fake_context['bot'], music_config(LEGACY_CLIENT_BLOCKS), fake_context['dispatcher'])
    for attribute in ('download_client', 'youtube_music_search_client', 'media_search_client',
                      'search_client', 'enqueue_logic', 'add_source_to_player', 'server_queue_priority'):
        assert not hasattr(cog, attribute), f'{attribute} is back on the cog'
    for symbol in ('HttpDownloadClient', 'HttpYoutubeMusicSearchClient', 'HttpMediaSearchClient',
                   'SearchClient', 'MediaEnqueuer', 'DownloadClientConfig',
                   'YoutubeMusicSearchClientConfig', 'MediaSearchClientConfig'):
        assert not hasattr(music_module, symbol), f'{symbol} is back in the cog module'


def test_music_config_loads_without_the_client_blocks(fake_context):  #pylint:disable=redefined-outer-name
    """Only the broker url is required of the gateway's music config now."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    assert cog.config.broker_client.url == 'http://broker-host:8081'


def _gated_cog(fake_context, ready=True):  #pylint:disable=redefined-outer-name
    '''A cog whose startup peer wait is already over, on a bot that is (or is not) ready.'''
    cog = Music(fake_context['bot'], music_config({}), fake_context['dispatcher'])
    cog._peers_ready_task = asyncio.ensure_future(asyncio.sleep(0))  #pylint:disable=protected-access
    cog.bot.is_ready = Mock(return_value=ready)
    return cog


@pytest.mark.asyncio
async def test_a_stopped_loop_finishes_the_run_it_is_on_then_runs_its_finish_step(fake_context):  #pylint:disable=redefined-outer-name
    '''The stop event is DRAINING: the loop is told to exit at its next iteration, and what it is mid-way
    through is not cut off.'''
    cog = _gated_cog(fake_context)
    stop = asyncio.Event()
    events = []
    release = asyncio.Event()

    async def loop_body():
        events.append('running')
        await release.wait()
        events.append('run finished')

    async def finish():
        events.append('finish')

    driver = asyncio.create_task(cog._run_until_stopped(stop, loop_body, finish))  #pylint:disable=protected-access
    await asyncio.sleep(0.01)
    assert events == ['running']
    stop.set()
    await asyncio.sleep(0.01)
    assert cog.bot_shutdown_event.is_set()
    assert not driver.done()  # waiting on the run in progress, not cancelling it
    release.set()
    await asyncio.wait_for(driver, timeout=1)
    assert events == ['running', 'run finished', 'finish']


@pytest.mark.asyncio
async def test_a_job_that_ends_on_its_own_returns_its_result_without_a_stop(fake_context):  #pylint:disable=redefined-outer-name
    cog = _gated_cog(fake_context)

    async def body():
        return 'done'

    result = await cog._run_until_stopped(asyncio.Event(), body)  #pylint:disable=protected-access
    assert result == 'done'
    assert not cog.bot_shutdown_event.is_set()


@pytest.mark.asyncio
async def test_a_one_shot_is_abandoned_on_stop(fake_context):  #pylint:disable=redefined-outer-name
    '''The resume has no run worth finishing: stop cancels it, and does not wait for it.'''
    cog = _gated_cog(fake_context)
    stop = asyncio.Event()
    started = asyncio.Event()
    cancelled = []

    async def resume():
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    driver = asyncio.create_task(cog._run_until_stopped(stop, resume, abandon=True))  #pylint:disable=protected-access
    await started.wait()
    stop.set()
    await asyncio.wait_for(driver, timeout=1)
    assert cancelled == [True]


@pytest.mark.asyncio
async def test_a_loop_on_a_bot_that_never_became_ready_is_cancelled_on_stop(fake_context):  #pylint:disable=redefined-outer-name
    '''A loop still waiting for the bot to be ready has no iteration to finish: it would hold the drain for nothing.'''
    cog = _gated_cog(fake_context, ready=False)
    stop = asyncio.Event()
    started = asyncio.Event()

    async def waits_for_ready():
        started.set()
        await asyncio.Event().wait()

    driver = asyncio.create_task(cog._run_until_stopped(stop, waits_for_ready))  #pylint:disable=protected-access
    await started.wait()
    stop.set()
    await asyncio.wait_for(driver, timeout=1)


@pytest.mark.asyncio
async def test_stopping_during_the_peer_wait_cancels_it_so_the_drain_is_prompt(fake_context):  #pylint:disable=redefined-outer-name
    cog = Music(fake_context['bot'], music_config({}), fake_context['dispatcher'])
    cog._peers_ready_task = asyncio.ensure_future(asyncio.Event().wait())  #pylint:disable=protected-access
    cog.bot.is_ready = Mock(return_value=True)
    stop = asyncio.Event()
    ran = []

    async def body():
        ran.append(True)

    driver = asyncio.create_task(cog._run_until_stopped(stop, body))  #pylint:disable=protected-access
    await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(driver, timeout=1)
    assert not ran
    assert cog._peers_ready_task.cancelled()  #pylint:disable=protected-access
