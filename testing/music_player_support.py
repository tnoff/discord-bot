'''Pod-free helpers the gateway music-player tests share, whether the broker behind the player is a mock or the real queue.'''
import asyncio
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from testing.helpers import FakeVoiceClient

GATEWAY_ID = 'gw-test'


class HoldingVoiceClient(FakeVoiceClient):
    '''A voice client whose track keeps playing until the test says it is over.'''

    def play(self, *_args, after=None, **_kwargs):
        return True


async def until(condition, timeout=1.0):
    '''Wait for condition() to hold; fail the test if it does not.'''
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, 'condition never became true'
        await asyncio.sleep(0.005)


@pytest.fixture(autouse=True)
def fast_voice_client_wait():
    '''
    Shrink the voice-client wait for every test in this module.

    The production default is 60s, sized against a measured ~45s handshake. Left
    at that, any test that reaches play() without a voice client becomes a
    one-minute test -- two existing ones did exactly that the moment the wait was
    introduced, and nothing failed to say so. Scoping this to the module rather
    than patching per test means the next such test is fast by default.
    '''
    with patch('discord_gateway.cogs.music_helpers.music_player.VOICE_CLIENT_WAIT_SECONDS', 0.05), \
         patch('discord_gateway.cogs.music_helpers.music_player.VOICE_CLIENT_POLL_SECONDS', 0.01):
        yield


async def skip_the_playing_track(player) -> None:
    '''Run the player loop, wait for a track to start, then skip it and let the loop finish.'''
    task = asyncio.create_task(player.player_loop())
    await until(lambda: player.current_media_download is not None)
    player.video_skipped = True
    player.set_next()
    await asyncio.wait_for(task, timeout=1)


@contextmanager
def patched_audio_source(volume=None):
    '''Replace the player's PCMAudio with a mock source, and yield that source to assert its cleanup on.'''
    with patch('discord_gateway.cogs.music_helpers.music_player.PCMAudio') as mock_ffmpeg:
        source = Mock()
        source.cleanup = Mock()
        if volume is not None:
            source.volume = volume
        mock_ffmpeg.return_value = source
        yield source


@contextmanager
def fake_s3_download():
    '''Make the player's S3 fetch write a small file where it was asked to, and yield the mock to assert on.'''
    def _fake_get_file(_bucket, _key, dest):
        Path(dest).write_bytes(b'audio')

    with patch('discord_gateway.cogs.music_helpers.music_player.get_file_async',
               side_effect=_fake_get_file) as mock_get:
        yield mock_get
