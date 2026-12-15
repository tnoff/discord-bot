'''Guild teardown against the in-process broker, downloader and search stand-ins.

The commands pod's `GuildTeardown` is unit-tested on its own (discord_commands/tests/workers/test_guild_teardown.py);
these are the cases that need the real queues behind it: what a teardown does to requests and bundles that the
broker, download and search workers actually hold.
'''
import pytest

from discord_core.cogs.music_helpers.common import MediaRequestLifecycleStage, SearchType
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.types.search import SearchResult

from discord_commands.workers.guild_teardown import GuildTeardown

from testing.command_queue import make_claims
from testing.db_helpers import fake_engine, fake_stores  #pylint:disable=unused-import
from testing.guild_teardown_support import tear_down
from testing.helpers import FakeGuild, fake_context, fake_source_dict  #pylint:disable=unused-import
from testing.results_pod import ResultsPod


def make_teardown(pod, **kwargs):
    return GuildTeardown(pod.download_client, pod.youtube_music_search_client, pod.broker_client,
                         pod.enqueuer, make_claims(), pod.logger, **kwargs)


@pytest.mark.asyncio
async def test_search_queue_items_are_discarded(fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    pod = ResultsPod(fake_context, fake_stores, with_search=True)
    request = fake_source_dict(fake_context)
    await pod.broker_client.register_request(request)
    await pod.youtube_music_search_client.submit(fake_context['guild'].id, request)

    await tear_down(make_teardown(pod), fake_context['guild'].id)

    assert request.lifecycle_stage == MediaRequestLifecycleStage.DISCARDED
    assert await pod.youtube_music_search_client.queue_size(fake_context['guild'].id) == 0


@pytest.mark.asyncio
async def test_download_queue_items_are_discarded(fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    pod = ResultsPod(fake_context, fake_stores, with_search=True)
    request = fake_source_dict(fake_context)
    await pod.broker_client.register_request(request)
    await pod.download_client.submit(fake_context['guild'].id, request)

    await tear_down(make_teardown(pod), fake_context['guild'].id)

    assert request.lifecycle_stage == MediaRequestLifecycleStage.DISCARDED
    assert await pod.download_client.queue_size(fake_context['guild'].id) == 0


@pytest.mark.asyncio
async def test_the_guilds_bundles_are_deleted_and_another_guilds_are_not(fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    pod = ResultsPod(fake_context, fake_stores, with_search=True)
    guild_id = fake_context['guild'].id
    own = await pod.broker_client.create_bundle(guild_id, fake_context['channel'].id)
    other_guild = FakeGuild()
    other = await pod.broker_client.create_bundle(other_guild.id, fake_context['channel'].id)

    await tear_down(make_teardown(pod), guild_id)

    assert own not in await pod.broker_client.list_bundles_for_guild(guild_id)
    assert other in await pod.broker_client.list_bundles_for_guild(other_guild.id)


@pytest.mark.asyncio
async def test_a_bundle_with_a_playlist_add_still_queued_is_kept(fake_context, fake_stores):  #pylint:disable=redefined-outer-name
    """A playlist add has no download, so the clear leaves it queued and its bundle is not deleted."""
    pod = ResultsPod(fake_context, fake_stores, with_search=True)
    guild_id = fake_context['guild'].id
    bundle_uuid = await pod.broker_client.create_bundle(
        guild_id, fake_context['channel'].id, input_string='https://example.com/playlist',
        has_search_banner=True)
    playlist_add = PlaylistAddRequest(
        guild_id=guild_id, channel_id=fake_context['channel'].id, requester_name='tester',
        requester_id=fake_context['author'].id, playlist_id=1,
        search_result=SearchResult(search_type=SearchType.YOUTUBE, raw_search_string='https://example.com/video'))
    playlist_add.bundle_uuid = bundle_uuid
    await pod.broker_client.register_request(playlist_add)
    await pod.youtube_music_search_client.submit(guild_id, playlist_add)

    await tear_down(make_teardown(pod), guild_id)

    assert bundle_uuid in await pod.broker_client.list_bundles_for_guild(guild_id)
    assert await pod.youtube_music_search_client.queue_size(guild_id) == 1
