'''
HTTP server exposing MediaBroker over aiohttp for cross-process communication.
Schedule with asyncio.create_task(server.serve()).
'''
import logging
from pathlib import Path

from aiohttp import web
from opentelemetry.propagate import extract
from opentelemetry.trace import SpanKind
from pydantic import ValidationError

from discord_core.routes.route import Route
from discord_core.servers.base import AiohttpServerBase
from discord_core.types.download import DownloadResult, LifecycleStatusUpdate
from discord_core.types.media_download import MediaDownload
from discord_core.types.playlist_add_request import parse_media_request
from discord_core.types.search_resolution import SearchResolution
from discord_core.utils.otel import (otel_span_wrapper, create_observable_gauge, METER_PROVIDER,
                                     MetricNaming, AttributeNaming)

from discord_core.routes import broker as broker_routes
from discord_core.routes.cache_corrupt import REPORT_CORRUPT_CACHE_OBJECT
from discord_core.types import broker_bundles, broker_responses
from discord_core.types.player_session import PlayerSession

from discord_broker.interfaces.broker_protocols import (DownloadResultQueue, SearchResultQueue,
                                                     MediaBrokerBase)
from discord_broker.workers.broker_metrics import BrokerMetricNaming
from discord_broker.servers.gateway_intent_handlers import GatewayIntentHandlersMixin
from discord_broker.servers.guild_queue_handlers import GuildQueueHandlersMixin
from discord_broker.workers.gateway_intents import GatewayIntentRegistry
from discord_broker.workers.corrupt_object import evict_corrupt_object
from discord_broker.workers.guild_queue import GuildQueueBroker

logger = logging.getLogger(__name__)

# Counts GET /results/next outcomes: 'hit' when a result was handed to the bot,
# 'empty' on a 204. A healthy system alternates; a rising 'hit' rate with the
# result-queue depth climbing means the bot side has stopped draining.
_RESULT_FETCH_COUNTER = METER_PROVIDER.create_counter(
    name=BrokerMetricNaming.RESULT_FETCH.value,
    description='Result-queue fetch outcomes (hit / empty), by result type',
    unit='1',
)


class BrokerHttpServer(GuildQueueHandlersMixin, GatewayIntentHandlersMixin, AiohttpServerBase):
    '''
    aiohttp HTTP server wrapping a MediaBroker instance.  Exposes the full
    BrokerClient surface so a remote bot pod (HttpBrokerClient) can drive the
    broker over HTTP.  All endpoints respond with JSON.

    Routes:
        POST   /requests/{uuid}           register_request
        PUT    /requests/{uuid}/status    update_request_status
        POST   /downloads                 register_download_result (worker)
        POST   /downloads/register        register_download (MediaDownload)
        GET    /results/next              next_result (204 when empty)
        POST   /search-results            register_search_result (search worker)
        GET    /search-results/next       next_search_result (204 when empty)
        POST   /requests/{uuid}/checkout  checkout
        POST   /requests/{uuid}/release   release
        POST   /requests/{uuid}/remove    remove
        POST   /requests/{uuid}/discard   discard
        POST   /cache/check               check_cache
        POST   /cache/cleanup             cache_cleanup
        POST   /cache/report-corrupt      evict_corrupt_object (workers/corrupt_object.py)
        GET    /cache/count               get_cache_count
        GET    /bundles?guild_id=N        list_bundles_for_guild
        POST   /bundles                   create_bundle
        POST   /bundles/{uuid}/finalize   finalize_bundle
        POST   /bundles/{uuid}/total      set_bundle_total
        POST   /bundles/{uuid}/stop       stop_bundle
        POST   /bundles/{uuid}/input-failure  fail_bundle_input
        DELETE /bundles/{uuid}            delete_bundle

    checkout serialises whatever the engine returns: RedisBroker yields
    CheckoutResult(s3_key) -> s3_key (the bot fetches it), and no result at all
    yields an empty answer.
    '''

    # bandit B104: '0.0.0.0' default is intentional — worker/bot pods reach the broker across the docker/k8s network; callers override host via constructor arg
    def __init__(self, broker: MediaBrokerBase, host: str = '0.0.0.0', port: int = 8081,  # nosec B104
                 *, result_queue: DownloadResultQueue,
                 search_result_queue: SearchResultQueue,
                 guild_queue: GuildQueueBroker | None = None,
                 gateway_intents: GatewayIntentRegistry | None = None):
        super().__init__()
        self._broker = broker
        # The per-guild player queue. Its routes are served only when one is configured.
        self._guild_queue = guild_queue
        # Requests for a gateway to act (join, stop, ...). Its routes are served only when one is configured.
        self._gateway_intents = gateway_intents
        self._host = host
        self._port = port
        # The broker pod passes Redis-backed queues so multiple broker pods
        # share one bot-ready download-result list and one search-result list.
        self._result_queue: DownloadResultQueue = result_queue
        self._search_result_queue: SearchResultQueue = search_result_queue
        # Heartbeat so the broker pod has a first-class liveness series like the
        # bot cogs and the dispatcher. The broker previously emitted no heartbeat
        # at all, so a broker that was down (or not yet accepting connections at
        # startup) was invisible on the dashboard — its outage only surfaced
        # indirectly as the bot's process_download_results loop dying. Emitted
        # under job="discord-broker".
        create_observable_gauge(METER_PROVIDER, MetricNaming.HEARTBEAT.value,
                                self.heartbeat_observations,
                                'Broker HTTP server heartbeat')

    def heartbeat_observations(self, _options=None):
        '''OTEL observable-gauge callback: 1 while the HTTP server is up and
        accepting requests, else 0. Public so it can be exercised directly.'''
        return self._serving_heartbeat_observations('broker')

    def route_handlers(self) -> dict[Route, object]:
        '''Map every route on the broker seam to the handler that serves it.

        Keyed by the shared `routes/broker.py` symbols rather than by literal
        strings, so a route the client calls and a route this server registers
        are the same object. Split out of `build_app()` so the completeness
        test can compare these keys against the registry without standing up
        an Application.
        '''
        return {
            broker_routes.REGISTER_REQUEST: self._handle_register_request,
            broker_routes.UPDATE_STATUS: self._handle_update_status,
            broker_routes.CHECKOUT: self._handle_checkout,
            broker_routes.RELEASE: self._handle_release,
            broker_routes.REMOVE: self._handle_remove,
            broker_routes.DISCARD: self._handle_discard,
            broker_routes.REGISTER_DOWNLOAD: self._handle_register_download,
            broker_routes.REGISTER_DOWNLOAD_DIRECT: self._handle_register_download_direct,
            broker_routes.CHECK_CACHE: self._handle_check_cache,
            broker_routes.CACHE_CLEANUP: self._handle_cache_cleanup,
            broker_routes.CACHE_COUNT: self._handle_get_cache_count,
            REPORT_CORRUPT_CACHE_OBJECT: self._handle_report_corrupt_cache_object,
            broker_routes.LIST_BUNDLES: self._handle_list_bundles_for_guild,
            broker_routes.CREATE_BUNDLE: self._handle_create_bundle,
            broker_routes.FINALIZE_BUNDLE: self._handle_finalize_bundle,
            broker_routes.SET_BUNDLE_TOTAL: self._handle_set_bundle_total,
            broker_routes.STOP_BUNDLE: self._handle_stop_bundle,
            broker_routes.FAIL_BUNDLE_INPUT: self._handle_fail_bundle_input,
            broker_routes.DELETE_BUNDLE: self._handle_delete_bundle,
            broker_routes.LIST_SESSIONS: self._handle_list_player_sessions,
            broker_routes.SAVE_SESSION: self._handle_save_player_session,
            broker_routes.DELETE_SESSION: self._handle_delete_player_session,
            **self._result_poll_handlers(),
            **self.guild_queue_handlers(),
            **self.gateway_intent_handlers(),
        }

    def build_app(self) -> web.Application:
        '''Build and return the aiohttp Application. Exposed for testing.'''
        app = web.Application(middlewares=[self._get_drain_middleware()])
        self.register_seam_routes(app, self.route_handlers())
        self.add_contract_route(app)
        return app

    # ------------------------------------------------------------------
    # Route handlers
    # ------------------------------------------------------------------

    def _result_poll_handlers(self) -> dict:
        '''
        The three result-poll routes, which v2 dropped (#1396) and which are answered at /v1 only, until
        /v1 is retired. Nothing calls them: the broker's workers take the results.

        Written to hold on either side of the core pin that moves them, so the PR that ships v2 stays
        green against the previous core: before it they are module constants in the seam registry
        (and so also served at /v2); after it they are the explicit routes of RESULT_POLL_V1_ONLY.
        '''
        v1_only = getattr(broker_routes, 'RESULT_POLL_V1_ONLY', None) or {
            name: getattr(broker_routes, constant) for name, constant in (
                ('next_result', 'NEXT_RESULT'), ('register_search_result', 'REGISTER_SEARCH_RESULT'),
                ('next_search_result', 'NEXT_SEARCH_RESULT'))}
        return {v1_only['next_result']: self._handle_next_result,
                v1_only['register_search_result']: self._handle_register_search_result,
                v1_only['next_search_result']: self._handle_next_search_result}

    async def _handle_register_request(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        try:
            media_request = parse_media_request(body)
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.register_request', context=ctx, kind=SpanKind.SERVER):
            await self._broker.register_request(media_request)
        return web.json_response(broker_responses.RegisterRequestResponse().model_dump(), status=201)

    async def _handle_update_status(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        uuid = request.match_info['uuid']
        try:
            update = LifecycleStatusUpdate.model_validate(body)
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.update_status', context=ctx, kind=SpanKind.SERVER):
            await self._broker.update_request_status(uuid, update)
        return web.json_response(broker_responses.UpdateStatusResponse().model_dump())

    async def _handle_register_download(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        try:
            result = DownloadResult.model_validate(body)
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        # Persist successful media downloads (zone=AVAILABLE) so checkout finds
        # them; push every result onto the bot-ready queue for next_result —
        # failures and metadata-only PlaylistAddRequest results still need to
        # reach the bot's process_download_results router.
        with otel_span_wrapper('broker.register_download', context=ctx, kind=SpanKind.SERVER):
            if result.status.success and result.file_name is not None:
                await self._broker.register_download_result(result)
            await self._result_queue.put(result)
        return web.json_response(broker_responses.RegisterDownloadResponse().model_dump(), status=202)

    async def _handle_register_download_direct(self, request: web.Request) -> web.Response:
        '''POST /downloads/register — persist a MediaDownload built bot-side.'''
        ctx, body = await self._read_body(request)
        try:
            media_request = parse_media_request(body['request'])
            file_path = Path(body['file_path']) if body.get('file_path') else None
            ytdl_data = body.get('ytdl_data', {})
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        media_download = MediaDownload(file_path, ytdl_data, media_request,
                                       cache_hit=bool(body.get('cache_hit', False)))
        media_download.file_size_bytes = body.get('file_size_bytes')
        with otel_span_wrapper('broker.register_download_direct', context=ctx, kind=SpanKind.SERVER):
            await self._broker.register_download(media_download)
        return web.json_response(broker_responses.RegisterDownloadDirectResponse().model_dump())

    async def _handle_next_result(self, request: web.Request) -> web.Response:
        '''GET /results/next — pop the next bot-ready DownloadResult, or 204.

        The empty (204) path intentionally mints NO span, mirroring the client
        half in BrokerClient.next_result, which has skipped it since it was
        written. This endpoint is polled ~1/second even while idle, and because
        an empty poll leaves no active span on the client there is no context to
        attach to — every one landed in Tempo as its own single-span root trace.
        Measured 2026-08-22: 0.99 spans/s here, the same again on
        /search-results/next, together 22% of everything reaching Tempo and none
        of it attached to a real request.

        This has to be fixed here rather than at the collector: SERVER spans are
        exempt from filter/drop-ok-high-volume-spans by design (dropping the OK
        half of a SERVER span leaves trace-error-rate-server dividing errors by
        errors), so nothing downstream will take these.

        Hit/empty accounting is unchanged — _RESULT_FETCH_COUNTER records both
        outcomes and is what the queue-depth panels read.
        '''
        result = await self._result_queue.get_nowait()
        if result is None:
            _RESULT_FETCH_COUNTER.add(1, {AttributeNaming.OUTCOME.value: 'empty',
                                      AttributeNaming.RESULT_TYPE.value: 'download'})
            return web.Response(status=204)
        _RESULT_FETCH_COUNTER.add(1, {AttributeNaming.OUTCOME.value: 'hit',
                                      AttributeNaming.RESULT_TYPE.value: 'download'})
        with otel_span_wrapper('broker.next_result', context=extract(request.headers),
                               kind=SpanKind.SERVER):
            return web.json_response(result.model_dump(mode='json'))

    async def _handle_register_search_result(self, request: web.Request) -> web.Response:
        '''POST /search-results — push a resolved search onto the bot-ready queue.'''
        ctx, body = await self._read_body(request)
        try:
            resolution = SearchResolution.model_validate(body)
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.register_search_result', context=ctx, kind=SpanKind.SERVER):
            await self._search_result_queue.put(resolution)
        return web.json_response(broker_responses.RegisterSearchResultResponse().model_dump(), status=202)

    async def _handle_next_search_result(self, request: web.Request) -> web.Response:
        '''GET /search-results/next — pop the next bot-ready SearchResolution, or 204.

        Empty polls mint no span, for the reasons spelled out on
        _handle_next_result above.
        '''
        resolution = await self._search_result_queue.get_nowait()
        if resolution is None:
            _RESULT_FETCH_COUNTER.add(1, {AttributeNaming.OUTCOME.value: 'empty',
                                          AttributeNaming.RESULT_TYPE.value: 'search'})
            return web.Response(status=204)
        _RESULT_FETCH_COUNTER.add(1, {AttributeNaming.OUTCOME.value: 'hit',
                                          AttributeNaming.RESULT_TYPE.value: 'search'})
        with otel_span_wrapper('broker.next_search_result', context=extract(request.headers),
                               kind=SpanKind.SERVER):
            return web.json_response(resolution.model_dump(mode='json'))

    async def _handle_checkout(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        uuid = request.match_info['uuid']
        try:
            guild_id = int(body['guild_id'])
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        # A gateway from before guild_path was dropped still sends it; ignored.
        with otel_span_wrapper('broker.checkout', context=ctx, kind=SpanKind.SERVER):
            result = await self._broker.checkout(uuid, guild_id)
        if result is None:
            return web.json_response(broker_responses.CheckoutEmptyResponse().model_dump())
        return web.json_response(broker_responses.CheckoutS3Response(s3_key=result.s3_key).model_dump())

    async def _handle_release(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        uuid = request.match_info['uuid']
        with otel_span_wrapper('broker.release', context=ctx, kind=SpanKind.SERVER):
            await self._broker.release(uuid)
        return web.json_response(broker_responses.ReleaseResponse().model_dump())

    async def _handle_remove(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        uuid = request.match_info['uuid']
        with otel_span_wrapper('broker.remove', context=ctx, kind=SpanKind.SERVER):
            await self._broker.remove(uuid)
        return web.json_response(broker_responses.RemoveResponse().model_dump())

    async def _handle_discard(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        uuid = request.match_info['uuid']
        with otel_span_wrapper('broker.discard', context=ctx, kind=SpanKind.SERVER):
            await self._broker.discard(uuid)
        return web.json_response(broker_responses.DiscardResponse().model_dump())

    async def _handle_check_cache(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        try:
            media_request = parse_media_request(body)
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.check_cache', context=ctx, kind=SpanKind.SERVER):
            cached = await self._broker.check_cache(media_request)
        if cached is None:
            return web.json_response(broker_responses.CheckCacheMissResponse().model_dump())
        return web.json_response(broker_responses.CheckCacheHitResponse(
            download=broker_responses.CachedDownload(
                request=cached.media_request.model_dump(mode='json'),
                file_path=str(cached.file_path) if cached.file_path else None,
                file_size_bytes=cached.file_size_bytes,
                cache_hit=cached.cache_hit,
                ytdl_data=broker_responses.CachedYtdlData(
                    id=cached.id, title=cached.title,
                    webpage_url=cached.webpage_url, uploader=cached.uploader,
                    duration=cached.duration, extractor=cached.extractor,
                ),
            ),
        ).model_dump())

    async def _handle_report_corrupt_cache_object(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        try:
            key = str(body['key'])
            media_request = parse_media_request(body['media_request'])
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.report_corrupt_cache_object', context=ctx, kind=SpanKind.SERVER):
            evicted = await evict_corrupt_object(self._broker, media_request, key)
        return web.json_response(broker_responses.ReportCorruptCacheObjectResponse(evicted=bool(evicted)).model_dump())

    async def _handle_cache_cleanup(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        with otel_span_wrapper('broker.cache_cleanup', context=ctx, kind=SpanKind.SERVER):
            removed = await self._broker.cache_cleanup()
        return web.json_response(broker_responses.CacheCleanupResponse(removed=bool(removed)).model_dump())

    async def _handle_get_cache_count(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        with otel_span_wrapper('broker.get_cache_count', context=ctx, kind=SpanKind.SERVER):
            count = await self._broker.get_cache_count()
        return web.json_response(broker_responses.GetCacheCountResponse(count=int(count)).model_dump())

    async def _handle_create_bundle(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        try:
            guild_id = int(body['guild_id'])
            channel_id = int(body['channel_id'])
            input_string = body.get('input_string')
            has_search_banner = bool(body.get('has_search_banner', False))
            requested_uuid = body.get('uuid')
            if requested_uuid is not None:
                requested_uuid = str(requested_uuid)
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.create_bundle', context=ctx, kind=SpanKind.SERVER):
            uuid = await self._broker.create_bundle(
                guild_id, channel_id,
                input_string=input_string, has_search_banner=has_search_banner,
                bundle_uuid=requested_uuid,
            )
        return web.json_response(broker_responses.CreateBundleResponse(uuid=uuid).model_dump(), status=201)

    async def _handle_finalize_bundle(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        bundle_uuid = request.match_info['uuid']
        with otel_span_wrapper('broker.finalize_bundle', context=ctx, kind=SpanKind.SERVER):
            await self._broker.finalize_bundle(bundle_uuid)
        return web.json_response(broker_responses.FinalizeBundleResponse().model_dump())

    async def _handle_set_bundle_total(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        try:
            total = broker_bundles.SetBundleTotalRequest.model_validate(body).total
        except ValidationError as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.set_bundle_total', context=ctx, kind=SpanKind.SERVER):
            await self._broker.set_bundle_total(request.match_info['uuid'], total)
        return web.json_response(broker_responses.SetBundleTotalResponse().model_dump())

    async def _handle_stop_bundle(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        with otel_span_wrapper('broker.stop_bundle', context=ctx, kind=SpanKind.SERVER):
            await self._broker.stop_bundle(request.match_info['uuid'])
        return web.json_response(broker_responses.StopBundleResponse().model_dump())

    async def _handle_fail_bundle_input(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        try:
            message = broker_bundles.BundleInputFailureRequest.model_validate(body).message
        except ValidationError as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.fail_bundle_input', context=ctx, kind=SpanKind.SERVER):
            await self._broker.fail_bundle_input(request.match_info['uuid'], message)
        return web.json_response(broker_responses.FailBundleInputResponse().model_dump())

    async def _handle_delete_bundle(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        bundle_uuid = request.match_info['uuid']
        with otel_span_wrapper('broker.delete_bundle', context=ctx, kind=SpanKind.SERVER):
            await self._broker.delete_bundle(bundle_uuid)
        return web.json_response(broker_responses.DeleteBundleResponse().model_dump())

    async def _handle_list_player_sessions(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        with otel_span_wrapper('broker.list_player_sessions', context=ctx, kind=SpanKind.SERVER):
            sessions = await self._broker.list_player_sessions()
        return web.json_response(broker_responses.ListPlayerSessionsResponse(
            sessions=sessions).model_dump(mode='json'))

    async def _handle_save_player_session(self, request: web.Request) -> web.Response:
        ctx, body = await self._read_body(request)
        try:
            session = PlayerSession.model_validate(body)
        except Exception as exc:
            raise web.HTTPUnprocessableEntity() from exc
        # The path segment is the addressable identity of the record, so a body
        # that disagrees with it is a caller bug, not something to silently
        # resolve in favour of one side.
        try:
            guild_id = int(request.match_info['guild_id'])
        except ValueError as exc:
            raise web.HTTPUnprocessableEntity() from exc
        if guild_id != session.guild_id:
            raise web.HTTPUnprocessableEntity()
        with otel_span_wrapper('broker.save_player_session', context=ctx, kind=SpanKind.SERVER):
            await self._broker.save_player_session(session)
        return web.json_response(broker_responses.SavePlayerSessionResponse().model_dump(), status=201)

    async def _handle_delete_player_session(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        try:
            guild_id = int(request.match_info['guild_id'])
        except ValueError as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.delete_player_session', context=ctx, kind=SpanKind.SERVER):
            await self._broker.delete_player_session(guild_id)
        return web.json_response(broker_responses.DeletePlayerSessionResponse().model_dump())

    async def _handle_list_bundles_for_guild(self, request: web.Request) -> web.Response:
        ctx = extract(request.headers)
        try:
            guild_id = int(request.query['guild_id'])
        except (KeyError, ValueError) as exc:
            raise web.HTTPUnprocessableEntity() from exc
        with otel_span_wrapper('broker.list_bundles_for_guild', context=ctx, kind=SpanKind.SERVER):
            uuids = await self._broker.list_bundles_for_guild(guild_id)
        return web.json_response(broker_responses.ListBundlesForGuildResponse(uuids=uuids).model_dump())
