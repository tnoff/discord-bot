"""Cleaning up on bot shutdown leaves the broker's queue alone: the cases that read the real queue afterwards.

The rest of cleanup is tested over mock clients in discord_gateway/tests/cogs/music/test_cleanup_players.py.
"""

import pytest

from discord_core.cogs.music_helpers.common import MultipleMutableType

from discord_gateway.cogs.music_helpers.music_player import MusicPlayer
from discord_gateway.types.cleanup_reason import CleanupReason

from testing.gateway_music_config import BASE_MUSIC_CONFIG
from testing.gateway_music_config import fixture_teardown_guild  #pylint:disable=unused-import
from testing.helpers import FakeGuild, FakeVoiceClient, fake_context  #pylint:disable=unused-import
from testing.db_helpers import fake_engine  #pylint:disable=unused-import
from testing.stack_cog_support import prepared_cog


@pytest.mark.asyncio
async def test_cleanup_bot_shutdown_leaves_the_queue_and_its_message(mocker, fake_context):  # pylint: disable=redefined-outer-name
    """BOT_SHUTDOWN keeps the guild's queue open and its play-order message up: the queue is what the
    next gateway picks up, and the broker (not the cog) owns that message."""
    cog = prepared_cog(mocker, fake_context, BASE_MUSIC_CONFIG)
    mocker.patch.object(MusicPlayer, 'start_tasks')
    await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])

    await cog.cleanup(fake_context['guild'], reason=CleanupReason.BOT_SHUTDOWN)

    play_order_key = f'{MultipleMutableType.PLAY_ORDER.value}-{fake_context["guild"].id}'
    assert play_order_key not in [call.args[0] for call in cog.dispatcher.update_mutable.call_args_list]
    assert (await cog.broker_client.get_guild_queue(fake_context['guild'].id)).closed is False


@pytest.mark.asyncio
async def test_cleanup_bot_shutdown_does_not_tear_the_guild_down(mocker, fake_context, teardown_guild):  # pylint: disable=redefined-outer-name
    """A restart parks the queued work and leaves the bundles standing: the downloader and search
    tiers outlive this pod and every request reaches a terminal state that reaps its own entry."""
    cog = prepared_cog(mocker, fake_context, BASE_MUSIC_CONFIG)
    mocker.patch.object(MusicPlayer, 'start_tasks')
    await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    bundle_uuid = await cog.broker_client.create_bundle(fake_context['guild'].id, fake_context['channel'].id)

    await cog.cleanup(fake_context['guild'], reason=CleanupReason.BOT_SHUTDOWN)

    teardown_guild.assert_not_awaited()
    assert bundle_uuid in await cog.broker_client.list_bundles_for_guild(fake_context['guild'].id)
