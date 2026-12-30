'''
Asyncio YoutubeMusicSearchClient: a wrapper around a search worker.

A test double only.
The pod-facing implementation is HttpYoutubeMusicSearchClient
(clients/youtube_music_search_client.py), which forwards the submit/clear/block
half of the surface to the search pod.
'''
import asyncio

from discord_core.types.media_request import MediaRequest

from discord_core.interfaces.youtube_music_search_protocols import YoutubeMusicSearchWorkerBase

from testing.fakes.asyncio_queue_worker_client import AsyncioQueueWorkerClient


class AsyncioYoutubeMusicSearchClient(AsyncioQueueWorkerClient):
    '''
    Asyncio YoutubeMusicSearchClient: a thin wrapper around a
    YoutubeMusicSearchWorkerBase.

    The shared forwarding surface (submit / block_guild / clear_guild_queue /
    queue_size / failure_summary / backoff_seconds_remaining) comes
    from AsyncioQueueWorkerClient; the worker owns the ytmusicapi call and input
    queue.  What is specific to search is the pop/resolve half below — the loop
    that consumes it runs in the search pod in production (which is why
    HttpYoutubeMusicSearchClient has no counterpart).
    '''

    @property
    def local_worker(self) -> YoutubeMusicSearchWorkerBase:
        '''The wrapped engine; HttpYoutubeMusicSearchClient has no equivalent.'''
        return self._worker

    async def get_input_nowait(self) -> MediaRequest:
        '''Pop the next pending search request, raising asyncio.QueueEmpty if none.'''
        return await self._worker.get_input_nowait()

    def holding(self, media_request: MediaRequest):
        '''Hold the request as in progress for the length of the ``async with`` body.'''
        return self._worker.holding(media_request)

    async def reap_claims(self, on_drop=None) -> int:
        '''Queue again the requests whose pod is gone; ``on_drop`` hears of those given up on.'''
        return await self._worker.reap_claims(on_drop)

    async def resolve(self, media_request: MediaRequest) -> str | None:
        '''Resolve a request to a videoId (or None); re-raises on a 429.'''
        return await self._worker.resolve(media_request)

    async def backoff_wait(self, shutdown_event: asyncio.Event,
                           max_wait_seconds: float | None = None) -> None:
        '''Sleep out any active search backoff window, at most max_wait_seconds.'''
        await self._worker.backoff_wait(shutdown_event, max_wait_seconds=max_wait_seconds)

    def set_wait_timestamp(self, backoff_multiplier: int = 1) -> None:
        '''Arm the search backoff window.'''
        self._worker.set_wait_timestamp(backoff_multiplier=backoff_multiplier)
