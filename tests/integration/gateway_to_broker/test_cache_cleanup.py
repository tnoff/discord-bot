from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.sql.functions import count as sql_count

from discord_gateway.cogs.music import Music
from discord_gateway.cogs.music_helpers.music_player import MusicPlayer
from discord_db.database import VideoCacheLink

from testing.gateway_music_config import music_config
from testing.helpers import downloaded_from_context
from testing.db_helpers import async_mock_session
from testing.helpers import fake_context  #pylint:disable=unused-import
from testing.db_helpers import fake_engine  #pylint:disable=unused-import
from testing.fakes.in_process_stack import attach_in_process_broker, patch_in_process_upload


def _config(**cache):
    return music_config({'music': {'download': {
        'cache': {'enable_cache_files': True, **cache},
        'storage': {'bucket_name': 'queue-bucket', 'cache_bucket_name': 'cache-bucket'}}}})


@pytest.mark.asyncio
async def test_registering_a_download_links_nothing_and_cleanup_is_a_noop(fake_engine, mocker, fake_context):  #pylint:disable=redefined-outer-name
    '''A fresh download joins the cache when it has played, so registering it links nothing, and cache_cleanup
    finds nothing to evict.'''
    cog = Music(fake_context['bot'], _config(), fake_context['dispatcher'])
    broker = attach_in_process_broker(cog, db_engine=fake_engine)
    mocker.patch('discord_gateway.cogs.music.sleep', return_value=True)
    mocker.patch.object(MusicPlayer, 'start_tasks')
    await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    upload_mock = patch_in_process_upload(mocker)
    mocker.patch('discord_broker.workers.cache_eviction.list_objects_async', return_value=[])
    with downloaded_from_context(fake_context) as sd:
        # Simulate what AsyncioDownloadClient does: upload then register with the queue key
        s3_key = f'queue/{sd.media_request.uuid}.mp3'
        await upload_mock(broker.bucket_name, sd.file_path, s3_key)
        sd.file_path = Path(s3_key)
        await cog.broker_client.register_download(sd)
        upload_mock.assert_called_once()
        async with async_mock_session(fake_engine) as session:
            assert (await session.execute(select(sql_count()).select_from(VideoCacheLink))).scalar() == 0
        assert await cog.broker_client.cache_cleanup() is False


@pytest.mark.asyncio
async def test_cache_cleanup_removes(fake_engine, mocker, fake_context):  #pylint:disable=redefined-outer-name
    cog = Music(fake_context['bot'], _config(max_cache_files=1), fake_context['dispatcher'])
    broker = attach_in_process_broker(cog, db_engine=fake_engine)
    mocker.patch('discord_gateway.cogs.music.sleep', return_value=True)
    mocker.patch.object(MusicPlayer, 'start_tasks')
    await cog.get_player(fake_context['guild'].id, ctx=fake_context['context'])
    deleted = mocker.patch('discord_broker.workers.cache_eviction.delete_entry_objects')
    mocker.patch('discord_broker.workers.cache_eviction.read_manifest_at', return_value=None)
    mocker.patch('discord_broker.workers.cache_eviction.list_objects_async', return_value=[])
    guild_id = fake_context['guild'].id
    # Two links for one guild against a limit of one: the older goes, and nothing holds it
    await broker.video_cache.touch_link(guild_id, 'cache/aaaaaaaaaaaaaaaa/one.mp3', 5)
    await broker.video_cache.touch_link(guild_id, 'cache/bbbbbbbbbbbbbbbb/two.mp3', 5)
    assert await cog.broker_client.cache_cleanup() is True
    deleted.assert_awaited_once_with('cache-bucket', 'cache/aaaaaaaaaaaaaaaa/one.mp3')
