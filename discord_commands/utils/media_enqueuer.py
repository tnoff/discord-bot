from logging import Logger
from uuid import uuid4

from discord_core.interfaces.broker_client_protocol import BrokerClient
from discord_core.clients.dispatch_client_base import DispatchClientBase
from discord_core.types.download import LifecycleEvent
from discord_core.types.media_request import MediaRequest
from discord_core.types.search_input import SearchInputRequest
from discord_core.utils.otel import capture_span_context
from discord_core.types.command_envelope import CommandEnvelope
from discord_core.utils.track_queuer import TrackQueuer

from discord_commands.clients.http_media_search_client import HttpMediaSearchClient


class MediaEnqueuer:
    '''
    Hands a `!play`-style input to the search pod, which expands it and queues each track (#1356).
    Discord-free: see ``discord_core.types.command_envelope``.

    What happens to a finished download is the broker's (#1396), so this holds no result handling.
    '''

    def __init__(self, broker_client: BrokerClient, search_input_client: HttpMediaSearchClient,
                 dispatcher: DispatchClientBase, logger: Logger, queue_max_size: int,
                 message_delete_after: int):
        self.broker_client = broker_client
        self.search_input_client = search_input_client
        self.dispatcher = dispatcher
        self.logger = logger
        self.queue_max_size = queue_max_size
        self.message_delete_after = message_delete_after
        self.queuer = TrackQueuer(broker_client, logger, queue_max_size)

    def _send(self, env: CommandEnvelope, content: str) -> None:
        self.dispatcher.send_message(env.guild_id, env.channel_id, content,
                                     delete_after=self.message_delete_after)

    async def push_state(self, media_request: MediaRequest, event: LifecycleEvent, **details) -> None:
        '''Send a lifecycle transition to the broker, which marks it and re-renders the bundle.'''
        await self.queuer.push_state(media_request, event, **details)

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
