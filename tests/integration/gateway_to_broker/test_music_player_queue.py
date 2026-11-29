"""The music player against the real guild queue: what it claims, skips, records and prefetches.

The player's own behaviour (voice, joining, cleanup, the loop's error handling) is tested over a mock broker in
discord_gateway/tests/cogs/music_helpers/test_music_player.py. These are the cases whose answer is whatever the
broker's queue does, so they run the real queue code on fakeredis.
"""
import asyncio
from unittest.mock import Mock, patch

import pytest

from discord_core.exceptions import ExitEarlyException

from discord_gateway.cogs.music_helpers import music_player as music_player_module
from discord_gateway.types.cleanup_reason import CleanupReason

from testing.helpers import fake_context, fake_media_download, FakeVoiceClient #pylint:disable=unused-import
from testing.music_player_support import (  #pylint:disable=unused-import
    GATEWAY_ID, HoldingVoiceClient, fake_s3_download, fast_voice_client_wait, patched_audio_source,
    skip_the_playing_track, until,
)
from testing.stack_player_support import with_music_player


async def queue_track(player, media_download, max_size=10):
    '''Put a downloaded track in the guild's queue, as add_source_to_player does.'''
    await player.broker.register_download(media_download)
    result = await player.broker.enqueue_track(player.guild.id, str(media_download.media_request.uuid), max_size)
    assert result == 'ok'


async def history(player):
    return await player.broker.get_guild_history(player.guild.id)


async def queue_of(player):
    return await player.broker.get_guild_queue(player.guild.id)


@pytest.mark.asyncio
async def test_music_player_loop_exit_with_timeout(fake_context): #pylint:disable=redefined-outer-name
    '''An idle player shuts itself down after disconnect_timeout, as it did when it owned the queue'''
    with with_music_player(fake_context) as player:
        with pytest.raises(ExitEarlyException) as exc:
            await player.player_loop()
        assert 'timeout waiting for the next track' in str(exc.value)
        assert player.shutdown_called is True
        assert player.shutdown_reason is CleanupReason.QUEUE_TIMEOUT


@pytest.mark.asyncio
async def test_an_idle_player_claims_as_soon_as_the_gateway_queues_something(fake_context): #pylint:disable=redefined-outer-name
    '''notify_enqueued ends the wait at once, so a track does not sit out the poll interval'''
    fake_context['guild'].voice_client = FakeVoiceClient()
    with patch.object(music_player_module, 'CLAIM_POLL_SECONDS', 30):
        with with_music_player(fake_context, disconnect_timeout=30) as player:
            with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
                task = asyncio.create_task(player.player_loop())
                await asyncio.sleep(0.05)
                assert not task.done()

                await queue_track(player, media_download)
                player.notify_enqueued()
                await asyncio.wait_for(task, timeout=2)
                assert len(await history(player)) == 1


@pytest.mark.asyncio
async def test_an_idle_player_still_finds_a_track_queued_by_someone_else(fake_context): #pylint:disable=redefined-outer-name
    '''Without a wake-up it falls back to polling, so a track queued elsewhere still plays'''
    fake_context['guild'].voice_client = FakeVoiceClient()
    with patch.object(music_player_module, 'CLAIM_POLL_SECONDS', 0.01):
        with with_music_player(fake_context, disconnect_timeout=5) as player:
            with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
                task = asyncio.create_task(player.player_loop())
                await asyncio.sleep(0.05)
                await queue_track(player, media_download)
                await asyncio.wait_for(task, timeout=2)
                assert len(await history(player)) == 1


@pytest.mark.asyncio
async def test_music_player_loop_exiting_voice_client(fake_context): #pylint:disable=redefined-outer-name
    '''A voice client that never arrives still tears the player down, and the track is released'''
    fake_context['guild'].voice_client = None
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            with pytest.raises(ExitEarlyException) as exc:
                await player.player_loop()
            assert 'No voice client in guild, ending loop' in str(exc.value)
            # A track that never played is released, not remembered as played
            assert await history(player) == []
            assert await player.broker.local_broker.get_entry(str(media_download.media_request.uuid)) is None
            assert player.current_media_download is None


@pytest.mark.asyncio
async def test_music_player_loop_waits_for_a_late_voice_client(fake_context): #pylint:disable=redefined-outer-name
    '''
    A voice client that arrives mid-wait plays the track instead of dropping the queue.

    This is the regression: Music.get_player starts the player loop before it
    awaits join_voice, so a resumed session can fill the queue and reach play()
    while the handshake is still in flight. Prod measured ~45s between the two,
    and the player was destroyed with 15 tracks still queued.
    '''
    fake_context['guild'].voice_client = None
    voice_client = FakeVoiceClient()

    async def _connect_on_poll(_seconds):
        fake_context['guild'].voice_client = voice_client

    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            with patch('discord_gateway.cogs.music_helpers.music_player.asyncio.sleep', side_effect=_connect_on_poll):
                await player.player_loop()
            assert player.shutdown_called is False
            assert (await queue_of(player)).items == []
            assert len(await history(player)) == 1


@pytest.mark.asyncio
async def test_music_player_loop_basic(fake_context): #pylint:disable=redefined-outer-name
    '''A played track is recorded in the broker's history and leaves nothing playing'''
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            await player.player_loop()
            [record] = await history(player)
            assert record['uuid'] == str(media_download.media_request.uuid)
            assert record['title'] == media_download.title
            assert record['webpage_url'] == media_download.webpage_url
            queue = await queue_of(player)
            assert queue.items == []
            assert queue.playing is None
            assert player.current_media_download is None


@pytest.mark.asyncio
async def test_music_player_loop_records_history_in_play_order(fake_context): #pylint:disable=redefined-outer-name
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as first:
            with fake_media_download(player.file_dir, fake_context=fake_context) as second:
                await queue_track(player, first)
                await queue_track(player, second)
                await player.player_loop()
                await player.player_loop()
                assert [record['uuid'] for record in await history(player)] == [
                    str(first.media_request.uuid), str(second.media_request.uuid)]
                assert (await queue_of(player)).items == []


@pytest.mark.asyncio
async def test_current_media_download_is_set_only_while_a_track_plays(fake_context): #pylint:disable=redefined-outer-name
    '''current_media_download is what skip and the session read, so it must not outlive the track'''
    fake_context['guild'].voice_client = HoldingVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            assert player.current_media_download is None
            await queue_track(player, media_download)
            task = asyncio.create_task(player.player_loop())
            await until(lambda: player.current_media_download is not None)
            assert player.current_media_download is media_download
            queue = await queue_of(player)
            assert queue.playing.uuid == str(media_download.media_request.uuid)
            assert queue.playing.gateway_id == GATEWAY_ID

            player.set_next()
            await asyncio.wait_for(task, timeout=1)
            assert player.current_media_download is None


@pytest.mark.asyncio
async def test_a_skipped_track_is_released_but_not_recorded(fake_context): #pylint:disable=redefined-outer-name
    '''Skipping sets video_skipped; the broker is told, and keeps the track out of history'''
    fake_context['guild'].voice_client = HoldingVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            await skip_the_playing_track(player)
            assert await history(player) == []
            assert await player.broker.local_broker.get_entry(str(media_download.media_request.uuid)) is None


class _StoppableVoiceClient(HoldingVoiceClient):
    '''A holding voice client whose stop() ends the track, as discord.py's does.'''

    def __init__(self, guild=None):
        super().__init__(guild)
        self.after = None
        self.stopped = 0

    def play(self, *_args, after=None, **_kwargs):
        self.after = after
        return True

    def stop(self):
        self.stopped += 1
        if self.after:
            self.after()
        return True


@pytest.mark.asyncio
async def test_a_skip_recorded_on_the_broker_stops_the_track(mocker, fake_context): #pylint:disable=redefined-outer-name
    '''`!skip` from any pod is a marker on the broker: the player sees it on its poll, stops the audio,
    and finishes the track as skipped, so it stays out of history'''
    mocker.patch.object(music_player_module, 'QUEUE_POLL_SECONDS', 0.01)
    voice_client = _StoppableVoiceClient()
    fake_context['guild'].voice_client = voice_client
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            task = asyncio.create_task(player.player_loop())
            await until(lambda: player.current_media_download is not None)
            await until(lambda: voice_client.after is not None)
            assert await player.broker.skip_track(player.guild.id, str(media_download.media_request.uuid)) == 'ok'
            await asyncio.wait_for(task, timeout=1)
            assert voice_client.stopped == 1
            assert player.video_skipped is True
            assert await history(player) == []


@pytest.mark.asyncio
async def test_a_skip_for_another_track_is_ignored(mocker, fake_context): #pylint:disable=redefined-outer-name
    mocker.patch.object(music_player_module, 'QUEUE_POLL_SECONDS', 0.01)
    voice_client = _StoppableVoiceClient()
    fake_context['guild'].voice_client = voice_client
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            poll = mocker.patch.object(player.broker, 'poll_guild_queue',
                                       side_effect=[(1, 'some-other-uuid')] * 3 + [None] * 100)
            task = asyncio.create_task(player.player_loop())
            await until(lambda: player.current_media_download is not None)
            await until(lambda: voice_client.after is not None)
            await asyncio.sleep(0.1)
            assert poll.call_count >= 3
            assert voice_client.stopped == 0
            assert player.video_skipped is False
            player.set_next()
            await asyncio.wait_for(task, timeout=1)


@pytest.mark.asyncio
async def test_a_failed_skip_poll_does_not_stop_the_music(mocker, fake_context): #pylint:disable=redefined-outer-name
    mocker.patch.object(music_player_module, 'QUEUE_POLL_SECONDS', 0.01)
    voice_client = _StoppableVoiceClient()
    fake_context['guild'].voice_client = voice_client
    with with_music_player(fake_context) as player:
        player.logger = Mock()
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            mocker.patch.object(player.broker, 'poll_guild_queue', side_effect=RuntimeError('broker down'))
            task = asyncio.create_task(player.player_loop())
            await until(lambda: voice_client.after is not None)
            await until(lambda: player.logger.warning.called)
            assert voice_client.stopped == 0
            player.set_next()
            await asyncio.wait_for(task, timeout=1)
            assert await history(player) != []


@pytest.mark.asyncio
async def test_a_skip_without_a_voice_client_marks_the_track_skipped(mocker, fake_context): #pylint:disable=redefined-outer-name
    '''Nothing to stop, but the watcher still records the skip rather than raising'''
    mocker.patch.object(music_player_module, 'QUEUE_POLL_SECONDS', 0.01)
    fake_context['guild'].voice_client = HoldingVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            task = asyncio.create_task(player.player_loop())
            await until(lambda: player.current_media_download is not None)
            fake_context['guild'].voice_client = None
            await player.broker.skip_track(player.guild.id, str(media_download.media_request.uuid))
            await until(lambda: player.video_skipped)
            player.set_next()
            await asyncio.wait_for(task, timeout=1)


@pytest.mark.asyncio
async def test_a_queue_change_while_a_track_plays_re_aims_the_prefetch(mocker, fake_context): #pylint:disable=redefined-outer-name
    '''Any pod's queue edit moves the broker's queue version; the player notices on its poll and
    refreshes the prefetch, once per change and not for the baseline answer'''
    mocker.patch.object(music_player_module, 'QUEUE_POLL_SECONDS', 0.01)
    voice_client = _StoppableVoiceClient()
    fake_context['guild'].voice_client = voice_client
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download, \
                fake_media_download(player.file_dir, fake_context=fake_context) as other:
            await queue_track(player, media_download)
            task = asyncio.create_task(player.player_loop())
            await until(lambda: voice_client.after is not None)
            prefetch = mocker.patch.object(player, 'trigger_prefetch')
            await asyncio.sleep(0.1)
            prefetch.assert_not_called()
            await queue_track(player, other)
            await until(lambda: prefetch.call_count == 1)
            await asyncio.sleep(0.1)
            assert prefetch.call_count == 1
            player.set_next()
            await asyncio.wait_for(task, timeout=1)


@pytest.mark.asyncio
async def test_a_stopped_track_is_left_with_the_broker(fake_context): #pylint:disable=redefined-outer-name
    '''
    Stopping the player ends playback through the same callback a finished track does, but the
    track did not finish: the broker must not record a play, and must still list it as playing
    so the next gateway can take it back.
    '''
    fake_context['guild'].voice_client = HoldingVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            task = asyncio.create_task(player.player_loop())
            await until(lambda: player.current_media_download is not None)

            player.shutdown_called = True
            player.set_next()
            await asyncio.wait_for(task, timeout=1)

            assert await history(player) == []
            queue = await queue_of(player)
            assert queue.playing.uuid == str(media_download.media_request.uuid)
            assert player.current_media_download is None


@pytest.mark.asyncio
async def test_stop_loop_cancels_the_loop_and_waits_for_it(fake_context): #pylint:disable=redefined-outer-name
    '''The loop is gone when stop_loop returns, and the track it was playing is still the broker's'''
    fake_context['guild'].voice_client = HoldingVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            player._player_task = asyncio.create_task(player.player_loop()) #pylint:disable=protected-access
            await until(lambda: player.current_media_download is not None)

            await player.stop_loop()

            assert player._player_task.done() #pylint:disable=protected-access
            assert player.current_media_download is None
            assert await history(player) == []
            assert (await queue_of(player)).playing.uuid == str(media_download.media_request.uuid)


@pytest.mark.asyncio
async def test_music_player_cleans_up_on_voice_exception(fake_context): #pylint:disable=redefined-outer-name
    """Test that audio source is cleaned up when voice client raises exception"""
    fake_context['guild'].voice_client = None
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            # Patch the audio source to track cleanup calls
            with patched_audio_source() as mock_audio_source:

                await queue_track(player, media_download)

                # Should raise exception due to no voice client
                with pytest.raises(ExitEarlyException) as exc:
                    await player.player_loop()

                assert 'No voice client in guild, ending loop' in str(exc.value)

                # Verify cleanup was called
                mock_audio_source.cleanup.assert_called_once()


@pytest.mark.asyncio
async def test_music_player_cleanup_calls_audio_cleanup(fake_context): #pylint:disable=redefined-outer-name
    """Test that player cleanup properly handles audio source cleanup"""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            with patched_audio_source(0.5) as mock_audio_source:

                await queue_track(player, media_download)
                await player.player_loop()

                # Verify audio source cleanup was called after natural completion
                mock_audio_source.cleanup.assert_called_once()


@pytest.mark.asyncio
async def test_player_loop_real_broker_claim_plays(fake_context): #pylint:disable=redefined-outer-name
    """Against the real queue and the AsyncioBroker double: the claim checks the entry out, and
    with no bucket configured the player plays the download's own path.

    Regression for the prod break where a mocked broker hid a checkout that did not return what
    the player expected; drive the real engine here."""
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_music_player(fake_context) as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)
            await player.player_loop()
            assert len(await history(player)) == 1


@pytest.mark.asyncio
async def test_player_loop_real_broker_claim_with_a_bucket_stages_from_s3(fake_context): #pylint:disable=redefined-outer-name
    '''With a bucket configured the claim's checkout names the S3 key and the player stages it'''
    fake_context['guild'].voice_client = FakeVoiceClient()
    with with_music_player(fake_context, bucket_name='my-bucket') as player:
        with fake_media_download(player.file_dir, fake_context=fake_context) as media_download:
            await queue_track(player, media_download)

            with fake_s3_download() as mock_get:
                await player.player_loop()
            assert mock_get.call_args[0][0] == 'my-bucket'
            assert mock_get.call_args[0][1] == str(media_download.file_path)
            assert len(await history(player)) == 1
