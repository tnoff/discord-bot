"""The Music cog over the real in-process broker and downloader: the cases that need what those do.

The cog's own behaviour is tested over mock clients in discord_gateway/tests/cogs/test_music.py.
"""
from unittest.mock import Mock

import pytest

from discord_gateway.cogs.music import Music
from discord_gateway.cogs.music_helpers.music_player import MusicPlayer
from discord_gateway.types.cleanup_reason import CleanupReason

from testing.fakes.in_process_stack import attach_in_process_broker, attach_in_process_download, queue_in_broker, patch_download_ytdl
from testing.gateway_music_config import BASE_MUSIC_CONFIG, music_download_config
from testing.gateway_music_config import fixture_teardown_guild  #pylint:disable=unused-import
from testing.helpers import downloaded_from_context
from testing.helpers import fake_context  #pylint:disable=unused-import


@pytest.mark.asyncio
async def test_guild_cleanup(mocker, fake_context):  #pylint:disable=redefined-outer-name
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_in_process_broker(cog)
    cog.dispatcher = Mock()
    mocker.patch('discord_gateway.cogs.music.sleep', return_value=True)
    mocker.patch.object(MusicPlayer, 'start_tasks')
    await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    with downloaded_from_context(fake_context) as sd:
        await queue_in_broker(cog, sd)
        await cog.cleanup(fake_context['guild'], reason=CleanupReason.BOT_SHUTDOWN)
        assert fake_context['guild'].id not in cog.players
        # A restart leaves the queue for the next gateway
        assert [str(i.media_request.uuid) for i in (await cog.broker_client.get_guild_queue(fake_context['guild'].id)).items] == [
            str(sd.media_request.uuid)]


def test_music_init_with_custom_ytdl_options(fake_context):  #pylint:disable=redefined-outer-name
    """Test ytdlp options merging - covers line 378"""
    config = music_download_config({'extra_ytdlp_options': {'custom_option': 'custom_value', 'format': 'worst'}})

    with patch_download_ytdl() as mock_ytdl:
        cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
        # The cog builds no worker any more, so the merge happens where the
        # downloader pod does it. attach_in_process_download stands in for the pod
        # and feeds it the same config the cog was given.
        attach_in_process_download(cog)

        # Check that custom options were merged
        call_args = mock_ytdl.call_args[0][0]  # First positional arg (options dict)
        assert call_args['custom_option'] == 'custom_value'
        assert call_args['format'] == 'worst'  # Should override default 'bestaudio/best'
