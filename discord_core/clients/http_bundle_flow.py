'''
HTTP half of the bundle calls the search pod makes while expanding a `!play`, split out of http_broker_client.

Same shape and reasoning as http_cache_corrupt: calls the broker pod answers, in their own mixin so
HttpBrokerClient does not grow further. Mixed into HttpBrokerClient, which supplies _call_route.

The routes are declared in routes/broker.py and are part of the broker seam, so they are in
HttpBrokerClient.ROUTES_CALLED and the peer route check covers them.
'''

from discord_core.routes import broker as broker_routes
from discord_core.types.broker_bundles import BundleInputFailureRequest, SetBundleTotalRequest


class HttpBundleFlowMixin:
    '''The expansion bookkeeping calls against a remote BrokerHttpServer.'''

    async def set_bundle_total(self, bundle_uuid: str, total: int) -> None:
        '''POST /bundles/{uuid}/total.'''
        async with self.op_span(
            'broker.set_bundle_total',
            attributes={'music.bundle.uuid': bundle_uuid},
        ):
            await self._call_route(broker_routes.SET_BUNDLE_TOTAL,
                                   SetBundleTotalRequest(total=total).model_dump(), uuid=bundle_uuid)

    async def stop_bundle(self, bundle_uuid: str) -> None:
        '''POST /bundles/{uuid}/stop.'''
        async with self.op_span(
            'broker.stop_bundle',
            attributes={'music.bundle.uuid': bundle_uuid},
        ):
            await self._call_route(broker_routes.STOP_BUNDLE, uuid=bundle_uuid)

    async def fail_bundle_input(self, bundle_uuid: str, message: str) -> None:
        '''POST /bundles/{uuid}/input-failure.'''
        async with self.op_span(
            'broker.fail_bundle_input',
            attributes={'music.bundle.uuid': bundle_uuid},
        ):
            await self._call_route(broker_routes.FAIL_BUNDLE_INPUT,
                                   BundleInputFailureRequest(message=message).model_dump(), uuid=bundle_uuid)
