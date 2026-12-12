from logging import Logger
from typing import Awaitable, Callable
from uuid import uuid4

from discord_core.interfaces.broker_client_protocol import BrokerClient
from discord_core.interfaces.database_protocols import PlaylistStore
from discord_core.clients.dispatch_client_base import DispatchClientBase
from discord_core.types.download import LifecycleEvent
from discord_core.types.media_download import MediaDownload
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist import PlaylistItemAddStatus, PlaylistItemWrite
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.types.search_input import SearchInputRequest
from discord_core.utils.otel import capture_span_context
from discord_core.types.command_envelope import CommandEnvelope
from discord_core.interfaces.player_gateway import PlayerGateway
from discord_core.utils.player_queue import PlayerQueue
from discord_core.utils.track_queuer import TrackQueuer

from discord_commands.clients.http_media_search_client import HttpMediaSearchClient
from discord_commands.types.playlist_add_result import PlaylistAddResult
from discord_commands.utils.playlist_view import playlist_public_view


class MediaEnqueuer:
    '''
    Hands a `!play`-style input to the search pod, which expands it and queues each track (#1356).
    Discord-free: see ``discord_core.types.command_envelope``.

    The result loops (``process_search_results``, ``process_download_results``) call
    ``enqueue_from_cache`` and ``add_playlist_item``, so there is one copy of the cache-hit and
    playlist-add paths. The player is reached only through
    ``PlayerGateway.add_cached``.
    '''

    def __init__(self, broker_client: BrokerClient, search_input_client: HttpMediaSearchClient,
                 playlist_store: PlaylistStore | None, player_gateway: PlayerGateway,
                 dispatcher: DispatchClientBase, logger: Logger, queue_max_size: int,
                 server_playlist_max_size: int, message_delete_after: int):
        self.broker_client = broker_client
        self.search_input_client = search_input_client
        self.playlist_store = playlist_store
        self.player_gateway = player_gateway
        self.dispatcher = dispatcher
        self.logger = logger
        self.queue_max_size = queue_max_size
        self.server_playlist_max_size = server_playlist_max_size
        self.message_delete_after = message_delete_after
        self.queuer = TrackQueuer(broker_client, logger, queue_max_size)
        self.player_queue = PlayerQueue(broker_client, self.queuer)

    def _send(self, env: CommandEnvelope, content: str) -> None:
        self.dispatcher.send_message(env.guild_id, env.channel_id, content,
                                     delete_after=self.message_delete_after)

    async def push_state(self, media_request: MediaRequest, event: LifecycleEvent, **details) -> None:
        '''Send a lifecycle transition to the broker, which marks it and re-renders the bundle.'''
        await self.queuer.push_state(media_request, event, **details)

    async def add_playlist_item(self, request: PlaylistAddRequest, result: PlaylistAddResult) -> None:
        '''
        Insert a playlist item using the lightweight PlaylistAddResult metadata.

        request : PlaylistAddRequest carrying playlist_id
        result : PlaylistAddResult with webpage_url, title, uploader
        '''
        self.logger.info(f'Adding video_url "{result.webpage_url}" to playlist "{request.playlist_id}"'
                         f' in guild {request.guild_id}')
        # A batch of one. The store reports why rather than raising, so the
        # full-playlist case is an outcome to branch on instead of an exception
        # whose type cannot survive a network hop.
        outcomes = await self.playlist_store.add_items(
            request.playlist_id,
            [PlaylistItemWrite(video_url=result.webpage_url, title=result.title,
                               uploader=result.uploader)],
            self.server_playlist_max_size)
        outcome = outcomes[0]
        if outcome.status == PlaylistItemAddStatus.PLAYLIST_FULL:
            await self.push_state(request, LifecycleEvent.FAILED,
                                  failure_reason='Unable to add item to playlist, playlist too long',
                                  rejected=True)
            return
        playlist_public_view_id = await playlist_public_view(self.playlist_store, request.playlist_id, request.guild_id)
        if outcome.status == PlaylistItemAddStatus.ADDED:
            await self.push_state(request, LifecycleEvent.COMPLETED)
            return
        await self.push_state(request, LifecycleEvent.FAILED,
                              failure_reason=f'Item "{result.title}" already exists in playlist {playlist_public_view_id}',
                              rejected=True)

    async def enqueue_from_cache(self, media_request: MediaRequest) -> bool:
        '''
        Serve a request from the cache if it is there, returning whether it was.

        A hit goes to the playlist for a ``PlaylistAddRequest`` and to the guild's player
        otherwise (nothing happens to it if the guild has no player).
        '''
        media_download = await self.player_queue.cache_hit(media_request)
        if not media_download:
            return False
        if isinstance(media_request, PlaylistAddRequest):
            playlist_result = PlaylistAddResult(
                webpage_url=media_download.webpage_url or '',
                title=media_download.title,
                uploader=media_download.uploader,
            )
            await self.add_playlist_item(media_request, playlist_result)
            return True
        await self.player_gateway.add_cached(media_request.guild_id, media_download)
        return True

    async def enqueue_download(self, media_download: MediaDownload, on_queued: Callable[[], Awaitable[None]]) -> bool:
        '''Queue a downloaded track in the broker for the guild's player; see ``TrackQueuer``.'''
        return await self.queuer.enqueue_download(media_download, on_queued)

    async def generate_media_requests_from_search(self, env: CommandEnvelope, search: str,
                                                  add_to_playlist: int = None) -> None:
        '''
        Hand a search input to the search pod, which expands it and queues each track.

        search: Original Search string
        add_to_playlist: If came from playlist item-add, pass the playlist id here

        The bundle is made here so the channel has its placeholder row at once. Once the pod has the
        input, nothing is lost whichever pod dies next, and an input it cannot expand tells the channel
        itself.
        '''
        bundle_uuid = await self.broker_client.create_bundle(
            env.guild_id, env.channel_id, input_string=search, has_search_banner=False)
        await self._post_input(env, bundle_uuid, search, search=search, add_to_playlist=add_to_playlist)

    async def queue_tracks(self, env: CommandEnvelope, media_requests: list[MediaRequest], name: str) -> None:
        '''
        Hand already-expanded tracks to the search pod to queue, under a bundle named ``name``.

        The pod skips the expand stage, so each track keeps the uuid and history fields it was built with.
        '''
        bundle_uuid = await self.broker_client.create_bundle(
            env.guild_id, env.channel_id, input_string=name, has_search_banner=True)
        await self._post_input(env, bundle_uuid, name, tracks=media_requests)

    async def _post_input(self, env: CommandEnvelope, bundle_uuid: str, label: str, **source) -> None:
        '''
        Post one SearchInputRequest for a bundle that already exists.

        If the pod cannot be reached the bundle is already rendered, so it is torn down rather than left as a
        row that never resolves. The error is re-raised so the command span stays ERROR.
        '''
        request = SearchInputRequest(
            request_id=str(uuid4()), guild_id=env.guild_id, channel_id=env.channel_id,
            requester_id=env.author_id, requester_name=env.author_display_name, bundle_uuid=bundle_uuid,
            span_context=capture_span_context(), **source)
        try:
            await self.search_input_client.submit_input(request)
        except Exception:
            await self.broker_client.delete_bundle(bundle_uuid)
            self._send(env, f'Error searching input "{label}", the search backend is unavailable')
            raise
