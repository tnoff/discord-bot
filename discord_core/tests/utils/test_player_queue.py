# TEMPORARY (#1356): commands' tests still hold copies; the follow-up PR deletes them and this disable together.
# pylint: disable=duplicate-code
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from discord_core.types.download import LifecycleEvent
from discord_core.types.gateway_intents import IntentKind
from discord_core.utils.player_queue import PlayerQueue


def make_queue(text_channel_id=None, closed=False):
    broker = AsyncMock()
    broker.get_guild_queue.return_value = SimpleNamespace(text_channel_id=text_channel_id, closed=closed)
    queuer = MagicMock()
    queuer.enqueue_download = AsyncMock(return_value=True)
    queuer.push_state = AsyncMock()
    return PlayerQueue(broker, queuer), broker, queuer


@pytest.mark.asyncio
@pytest.mark.parametrize('channel,closed,expected', [(None, False, False), (77, True, False), (77, False, True)])
async def test_a_player_is_live_when_the_queue_is_open(channel, closed, expected):
    queue, _, _ = make_queue(channel, closed)
    assert await queue.has_live_player(11) is expected


@pytest.mark.asyncio
async def test_add_cached_queues_the_track_and_wakes_the_player():
    queue, broker, queuer = make_queue(77)
    download = MagicMock()
    assert await queue.add_cached(11, download) is True
    on_queued = queuer.enqueue_download.await_args.args[1]
    queuer.enqueue_download.assert_awaited_once_with(download, on_queued)
    broker.submit_intent.assert_not_called()
    await on_queued()
    broker.submit_intent.assert_awaited_once_with(11, IntentKind.WAKE)


@pytest.mark.asyncio
async def test_add_cached_without_a_player_does_nothing():
    queue, _, queuer = make_queue()
    assert await queue.add_cached(11, MagicMock()) is False
    queuer.enqueue_download.assert_not_called()


@pytest.mark.asyncio
async def test_a_cache_hit_completes_the_request_and_is_handed_back():
    queue, broker, queuer = make_queue()
    download = MagicMock()
    broker.check_cache.return_value = download
    assert await queue.cache_hit(MagicMock()) is download
    queuer.push_state.assert_awaited_once_with(download.media_request, LifecycleEvent.COMPLETED)


@pytest.mark.asyncio
async def test_a_cache_miss_changes_nothing():
    queue, broker, queuer = make_queue()
    broker.check_cache.return_value = None
    assert await queue.cache_hit(MagicMock()) is None
    queuer.push_state.assert_not_called()
