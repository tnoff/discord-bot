'''
HTTP half of the gateway-intent surface, split out of http_broker_client.

Same shape and reasoning as http_guild_queue: gateway coordination the broker pod hosts, so it
gets its own mixin rather than widening HttpBrokerClient further.  Mixed into HttpBrokerClient,
which supplies _call_route, _route_url, _validate, _get_session.

Its routes are declared in routes/gateway_intents.py and are part of the broker seam: they are in
routes/broker.py's ALL, so in HttpBrokerClient.ROUTES_CALLED, and the peer route check covers them.

Like the guild-queue mixin, a 404 is NOT swallowed.  An intent that cannot be submitted means a
command silently does nothing, so a broker that predates these routes should fail loudly.
'''

from discord_core.routes import gateway_intents as intent_routes
from discord_core.types.broker_responses import (
    ClaimIntentsResponse, CompleteIntentResponse, IntentResultResponse, SubmitIntentResponse,
)
from discord_core.types.gateway_intents import SPAN_CONTEXT_PARAM, GatewayIntent, IntentKind, IntentResult
from discord_core.utils.otel import capture_span_context

_NO_CONTENT_STATUS = 204


class HttpGatewayIntentsMixin:
    '''Gateway-intent calls against a remote BrokerHttpServer.'''

    async def submit_intent(self, guild_id: int, kind: IntentKind, params: dict | None = None) -> str:
        '''POST /guilds/{guild_id}/intents — ask the guild's gateway to act.  Returns the id.'''
        async with self.op_span(
            'broker.submit_intent',
            attributes={'music.guild_id': guild_id, 'music.intent.kind': IntentKind(kind).value},
        ):
            # The submitting span rides in the params, which the broker stores as they are, so the gateway's span
            # for the intent can link back to this one. claim_intents takes it out again.
            carried = dict(params or {})
            if (span_context := capture_span_context()) is not None:
                carried[SPAN_CONTEXT_PARAM] = span_context
            payload = await self._call_route(
                intent_routes.SUBMIT_INTENT, {'kind': IntentKind(kind).value, 'params': carried},
                guild_id=guild_id)
        return self._validate(SubmitIntentResponse, payload).intent_id

    async def claim_intents(self, gateway_id: str) -> list[GatewayIntent]:
        '''
        POST /gateways/{gateway_id}/intents/claim — take every pending intent, leasing them.

        Polled several times a second even when idle: an empty (204) answer marks its span idle and
        the collector drops it.
        '''
        async with self.op_span('broker.claim_intents', attributes={'music.gateway_id': gateway_id}):
            payload = await self._call_route(intent_routes.CLAIM_INTENTS, patient=False,
                                             idle=lambda status, _: status == _NO_CONTENT_STATUS,
                                             gateway_id=gateway_id)
        if payload is None:
            return []
        body = self._validate(ClaimIntentsResponse, payload)
        return [self._intent(item) for item in body.intents]

    @staticmethod
    def _intent(item) -> GatewayIntent:
        '''One claimed intent, with the submitter's span context moved out of its params.'''
        params = dict(item.params)
        span_context = params.pop(SPAN_CONTEXT_PARAM, None)
        return GatewayIntent(id=item.id, guild_id=item.guild_id, kind=IntentKind(item.kind),
                             params=params, span_context=span_context)

    async def complete_intent(self, intent_id: str, ok: bool, error: str | None = None) -> bool:
        '''POST /intents/{intent_id}/result — the gateway is done.  False if it had expired.'''
        async with self.op_span(
            'broker.complete_intent',
            attributes={'music.intent.id': intent_id},
        ):
            payload = await self._call_route(intent_routes.COMPLETE_INTENT,
                                             {'ok': ok, 'error': error}, intent_id=intent_id)
        return self._validate(CompleteIntentResponse, payload).recorded

    async def get_intent_result(self, intent_id: str) -> IntentResult:
        '''GET /intents/{intent_id}/result — not done yet is an answer, not an error.'''
        async with self.op_span(
            'broker.get_intent_result',
            attributes={'music.intent.id': intent_id},
        ):
            payload = await self._call_route(intent_routes.GET_INTENT_RESULT, intent_id=intent_id)
        body = self._validate(IntentResultResponse, payload)
        return IntentResult(done=body.done, ok=body.ok, error=body.error)
