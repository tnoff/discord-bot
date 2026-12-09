'''
The bundle calls the search pod makes once it expands a `!play` itself (#1356), on their own.

Split from BrokerClient the way GuildQueueClient is: a caller that only needs these (the search pod's
track worker) can annotate for just them, and BrokerClient includes them so the cog still depends on one
Protocol. Every call is safe to repeat, because the search pod's queue items are redelivered after a lease
lapses.
'''
from typing import Protocol

__all__ = ['BundleFlowClient']


class BundleFlowClient(Protocol):
    '''Cog-facing handle for a bundle's expansion bookkeeping, served by the broker pod.'''
    async def set_bundle_total(self, bundle_uuid: str, total: int) -> None:
        '''Say how many tracks the bundle will receive; it finalizes once that many have registered.'''
    async def stop_bundle(self, bundle_uuid: str) -> None:
        '''The play queue is full: tracks registered on this bundle from now on are discarded.'''
    async def fail_bundle_input(self, bundle_uuid: str, message: str) -> None:
        '''The input behind the bundle could not be expanded: delete it and tell its channel why.'''
