'''
The cog-facing BrokerClient Protocol, on its own.

Split out of interfaces/broker_protocols.py so that annotating a broker handle
does not import the broker ENGINE.  broker_protocols also defines
MediaBrokerBase, whose class-level annotations pull VideoCacheClient
(sqlalchemy), and the module itself pulls s3_client — so every
module that only wanted this Protocol was dragging the engine's dependencies
into its process.  interfaces/download_protocols was doing exactly that, which
is how sqlalchemy reached the downloader pod.

Same split, and the same reason, as CheckoutResult and ClearGuildResult moving to
types/.  Re-exported from broker_protocols, so existing imports keep working.
'''
from typing import Protocol

from discord_core.types.download import DownloadResult, LifecycleStatusUpdate
from discord_core.types.media_download import MediaDownload

from discord_core.interfaces.bundle_flow_client import BundleFlowClient
from discord_core.interfaces.gateway_intent_client import GatewayIntentClient
from discord_core.interfaces.guild_queue_client import GuildQueueClient
from discord_core.interfaces.player_session_store import PlayerSessionClient

__all__ = ['BrokerClient']


class BrokerClient(PlayerSessionClient, GuildQueueClient, GatewayIntentClient, BundleFlowClient, Protocol):
    '''
    Cog-facing handle for the MediaBroker.  HttpBrokerClient
    (clients/http_broker_client.py) forwards calls to the broker pod's
    BrokerHttpServer over HTTP.  testing/fakes/asyncio_broker_client.py wraps a
    local engine directly for tests.

    The cog only depends on this Protocol.
    '''
    async def register_request(self, media_request) -> None:
        '''Register a new MediaRequest entering the pipeline.'''
    async def update_request_status(self, uuid: str, update: LifecycleStatusUpdate) -> None:
        '''Apply a lifecycle status update from the download worker.'''
    async def register_download(self, media_download: MediaDownload) -> None:
        '''Persist a downloaded MediaDownload on the broker (zone=AVAILABLE).'''
    async def register_download_result(self, result: DownloadResult) -> MediaDownload | None:
        '''Register a completed DownloadResult.  For success the broker stores the
        entry as AVAILABLE; in either case the result is queued for the broker's
        own download-result worker.  Returns None.'''
    async def discard(self, uuid: str) -> None:
        '''Drop an entry that was registered but cannot be enqueued; deletes the
        underlying file unless a VideoCache is keeping it.'''
    async def check_cache(self, media_request) -> MediaDownload | None:
        '''Look up a cached MediaDownload by webpage URL; returns None on miss.'''
    async def report_corrupt_cache_object(self, media_request, key: str) -> bool:
        '''Tell the broker a cached object failed its digest; True if it evicted the object.'''
    async def create_bundle(self, guild_id: int, channel_id: int,
                            input_string: str | None = None,
                            has_search_banner: bool = False,
                            bundle_uuid: str | None = None) -> str:
        '''Create a new bundle on the broker; returns the bundle uuid.

        bundle_uuid : use this uuid instead of a generated one. A bundle that already has it is
            returned unchanged, so a retried create does not make a second one.'''
    async def finalize_bundle(self, bundle_uuid: str) -> None:
        '''Lock pagination and trigger the first full render of a bundle.'''
    async def delete_bundle(self, bundle_uuid: str) -> None:
        '''Tear down a bundle (broker also drops its Discord messages).'''
    async def list_bundles_for_guild(self, guild_id: int) -> list[str]:
        '''Return uuids of every bundle currently stored for this guild.'''
