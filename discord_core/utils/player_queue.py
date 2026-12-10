'''
Serving a request from the cache and queueing the hit for a guild's player, from a pod with no player.

The player (voice client, playback loop) lives in the gateway. A pod that wants a cached track played
asks the broker whether the guild has an open play queue, queues the track there, and has the gateway
claim it with a wake intent. Moved out of the commands pod (#1356) so the search pod, which now queues
every track of a `!play` input itself, shares the one copy.
'''
# TEMPORARY (#1356): the commands pod still holds its own copy until it pins the release that carries this
# module. The follow-up PR deletes that copy and this disable together.
# pylint: disable=duplicate-code
from discord_core.interfaces.broker_client_protocol import BrokerClient
from discord_core.types.download import LifecycleEvent
from discord_core.types.gateway_intents import IntentKind
from discord_core.types.media_download import MediaDownload
from discord_core.types.media_request import MediaRequest
from discord_core.utils.track_queuer import TrackQueuer


class PlayerQueue:
    '''A guild's play queue as the broker sees it: whether it is open, what to put on it, and how to wake its player.'''

    def __init__(self, broker_client: BrokerClient, queuer: TrackQueuer):
        self.broker_client = broker_client
        self.queuer = queuer

    async def has_live_player(self, guild_id: int) -> bool:
        '''Whether the guild has an open play queue.'''
        queue = await self.broker_client.get_guild_queue(guild_id)
        return queue.text_channel_id is not None and not queue.closed

    async def wake(self, guild_id: int) -> None:
        '''Ask the gateway to have the guild's player claim a freshly queued track now.'''
        await self.broker_client.submit_intent(guild_id, IntentKind.WAKE)

    async def add_cached(self, guild_id: int, media_download: MediaDownload) -> bool:
        '''Queue a cache hit for the guild's player, if it has one, and wake the player.'''
        if not await self.has_live_player(guild_id):
            return False

        async def wake() -> None:
            await self.wake(guild_id)
        return await self.queuer.enqueue_download(media_download, wake)

    async def cache_hit(self, media_request: MediaRequest) -> MediaDownload | None:
        '''
        The cached download for a request, or None on a miss.

        A hit marks the request COMPLETED, which advances its own bundle row toward teardown.
        check_cache binds the cached file to THIS media_request, so the download's request is
        the same object. What happens to the hit (the player, a playlist) is the caller's call.
        '''
        media_download = await self.broker_client.check_cache(media_request)
        if not media_download:
            return None
        await self.queuer.push_state(media_download.media_request, LifecycleEvent.COMPLETED)
        return media_download
