from unittest.mock import MagicMock

import pytest

from discord_gateway.cogs.music import Music
from discord_gateway.cogs.music_helpers.music_player import MusicPlayer

from testing.gateway_music_config import BASE_MUSIC_CONFIG
from testing.helpers import create_task_that_closes_coroutines, fake_context  # pylint: disable=unused-import
from testing.fakes.stub_cog_clients import attach_stub_broker


@pytest.mark.asyncio
async def test_get_player(mocker, fake_context):  # pylint: disable=redefined-outer-name
    """Test basic player creation"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    mocker.patch.object(MusicPlayer, 'start_tasks')
    await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    assert fake_context['guild'].id in cog.players


@pytest.mark.asyncio
async def test_get_player_join_channel(mocker, fake_context):  # pylint: disable=redefined-outer-name
    """Test player creation with join channel"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    attach_stub_broker(cog)
    mocker.patch.object(MusicPlayer, 'start_tasks')
    await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'], join_channel=fake_context['channel'])
    assert fake_context['guild'].id in cog.players


@pytest.mark.asyncio
async def test_get_player_no_create(mocker, fake_context):  # pylint: disable=redefined-outer-name
    """Test get_player with create_player=False returns None when player doesn't exist"""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    mocker.patch.object(MusicPlayer, 'start_tasks')
    assert await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'], create_player=False) is None


@pytest.mark.asyncio
async def test_cog_load_starts_no_tasks_of_its_own(fake_context):  # pylint: disable=redefined-outer-name
    """cog_load starts nothing: the loops are the pod's, started by the runner."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    cog.dispatcher = MagicMock()
    loop_mock = MagicMock()
    loop_mock.create_task = create_task_that_closes_coroutines()
    fake_context['bot'].loop = loop_mock
    fake_context['bot'].get_cog = MagicMock(return_value=MagicMock())

    try:
        await cog.cog_load()
        loop_mock.create_task.assert_not_called()
    finally:
        # cog_load started the seam probes, which open sessions on these clients; the pod closes them at exit.
        await cog.broker_client.close()
        await cog.commands_client.close()


def test_the_cog_hands_the_pod_its_loops(fake_context):  # pylint: disable=redefined-outer-name
    """Cleanup and intents are watched loops; the resume one-shot is not, since nothing is waiting on it."""
    cog = Music(fake_context['bot'], BASE_MUSIC_CONFIG, fake_context['dispatcher'])
    workers = {worker.name: worker for worker in cog.pod_workers()}
    assert {name: worker.watched for name, worker in workers.items()} == {
        'cleanup_players': True, 'process_gateway_intents': True, 'resume_player_sessions': False}
