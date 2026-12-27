'''
The cases every HTTP queue-worker client must pass, against the seam's contract and no pod.

HttpDownloadClient and HttpYoutubeMusicSearchClient are the same client pointed at two pods. A client's test module
subclasses ``QueueClientSuite``, names its class and the contract table of its prefix, and adds what is specific to
its pod. The client is served by a ``ContractStub``, which fails the test if the client sends a body the request
model refuses, so what is checked here is the client's half of the seam: what it sends, and how it reads each reply
the contract declares. That the pod does the right thing with a body it accepts is the server suite
(``queue_server_suite``), and that the two agree is the round trip (``queue_round_trip_suite``).
'''

import pytest

from discord_core.clients.http_client_base import HttpClientMixin
from discord_core.types import queue_worker_responses as out
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import PlaylistAddRequest
from discord_core.types.queue import SUBMIT_REJECTION_STATUS

from testing.contracts.stub import ContractStub, serving
from testing.queue_worker_support import UNREACHABLE_URL, QueueSuiteBase, playlist_add_request
from testing.tracing_support import record_spans


class QueueClientBase(QueueSuiteBase):
    '''The contract stub and the client under test; not collected itself.'''
    # The contract table of this pod's prefix (testing.contracts.queue_worker.DOWNLOADS or YTMUSIC).
    contracts: dict

    @property
    def routes(self):
        '''The route group the client under test calls.'''
        return self.client_cls.ROUTES

    def make_stub(self) -> ContractStub:
        '''A stub serving this pod's contract.'''
        return ContractStub(self.contracts)

    def make_client(self, tc=None, **kwargs):
        '''A client pointed at the stub's server, or at an address nothing listens on.'''
        if tc is None:
            return self.client_cls(UNREACHABLE_URL, **kwargs)
        return self.client_cls(str(tc.make_url('')), session=tc.session, **kwargs)


class QueueClientProducerBase(QueueClientBase):
    '''The producer half every HTTP queue-worker client must pass, submit aside: clear and block.'''

    @pytest.fixture(autouse=True)
    def _request_spans(self, monkeypatch):
        '''The suite asserts the spans a pod's client emits, and a pod's main turns request spans on.'''
        monkeypatch.setattr(HttpClientMixin, 'TRACE_REQUESTS', True)

    # -- clear / block -----------------------------------------------------------------------

    @pytest.mark.asyncio
    async def test_clear_with_a_predicate_asks_the_pod_to_preserve_playlist_adds(self):
        '''A predicate cannot cross HTTP, so supplying one sends the flag; what the pod dropped comes back as the
        requests it was, and the bundles it kept as a set.'''
        stub = self.make_stub()
        stub.script(self.routes.clear, out.ClearGuildResponse(
            dropped=[self.request(7).model_dump(mode='json')], preserved_bundle_uuids=['keep-bundle']))
        async with serving(stub) as tc:
            result = await self.make_client(tc).clear_guild_queue(7, preserve_predicate=lambda r: not r.download_file)
        assert stub.calls_to(self.routes.clear) == [{'guild_id': 7, 'preserve_playlist_adds': True}]
        assert [type(item) for item in result.dropped] == [MediaRequest]
        assert result.preserved_bundle_uuids == {'keep-bundle'}

    @pytest.mark.asyncio
    async def test_clear_without_a_predicate_keeps_nothing(self):
        '''No predicate sends the flag as false, and each dropped request comes back as its own kind.'''
        stub = self.make_stub()
        stub.script(self.routes.clear, out.ClearGuildResponse(
            dropped=[self.request(7).model_dump(mode='json'), playlist_add_request(7).model_dump(mode='json')],
            preserved_bundle_uuids=[]))
        async with serving(stub) as tc:
            result = await self.make_client(tc).clear_guild_queue(7)
        assert stub.calls_to(self.routes.clear) == [{'guild_id': 7, 'preserve_playlist_adds': False}]
        assert [type(item) for item in result.dropped] == [MediaRequest, PlaylistAddRequest]
        assert result.preserved_bundle_uuids == set()

    @pytest.mark.asyncio
    async def test_block_guild_posts_the_guild_and_returns_true(self):
        '''block_guild sends the guild to the block route.'''
        stub = self.make_stub()
        stub.script(self.routes.block, out.BlockResponse())
        async with serving(stub) as tc:
            assert await self.make_client(tc).block_guild(7) is True
        assert stub.calls_to(self.routes.block) == [{'guild_id': 7}]


class QueueClientSuite(QueueClientProducerBase):
    '''Every case, for a client that also submits.'''

    # -- submit ------------------------------------------------------------------------------

    @pytest.mark.asyncio
    @pytest.mark.parametrize('request_factory', ['plain', 'playlist_add'])
    async def test_submit_sends_the_serialised_request_and_priority(self, request_factory):
        '''The body is exactly what the request model serialises: guild, priority and the request, whichever kind.'''
        sent = self.request(7) if request_factory == 'plain' else playlist_add_request(7)
        stub = self.make_stub()
        stub.script(self.routes.submit, out.SubmitAcceptedResponse(), status=202)
        async with serving(stub) as tc:
            await self.make_client(tc).submit(7, sent, priority=2)
        assert stub.calls_to(self.routes.submit) == [
            {'guild_id': 7, 'priority': 2, 'media_request': sent.model_dump(mode='json')}]

    @pytest.mark.asyncio
    async def test_submit_without_a_priority_sends_none(self):
        '''No priority goes out as null, which the server reads as none.'''
        stub = self.make_stub()
        stub.script(self.routes.submit, out.SubmitAcceptedResponse(), status=202)
        async with serving(stub) as tc:
            await self.make_client(tc).submit(7, self.request(7))
        assert stub.calls_to(self.routes.submit)[0]['priority'] is None

    @pytest.mark.parametrize('expected', list(SUBMIT_REJECTION_STATUS))
    @pytest.mark.asyncio
    async def test_a_refusal_arrives_as_the_in_process_exception(self, expected):
        '''A refusal the contract declares (a blocked guild, a full queue) reaches the caller as the exception the
        cog catches in process, not as a ClientResponseError, and is not retried: it is deterministic, so a retry
        only delays the identical answer.'''
        stub = self.make_stub()
        stub.script(self.routes.submit,
                    out.SubmitRejectedResponse(reason=expected.__name__, detail='refused'),
                    status=SUBMIT_REJECTION_STATUS[expected])
        async with serving(stub) as tc:
            with pytest.raises(expected):
                await self.make_client(tc).submit(7, self.request(7))
        assert len(stub.calls_to(self.routes.submit)) == 1

    @pytest.mark.asyncio
    async def test_a_refusal_is_recorded_on_the_client_span_as_the_status_the_pod_gave(self, mocker):
        '''A refusal is answered, not failed: the call's CLIENT span records the 409 the pod gave.'''
        exporter = record_spans(mocker)
        stub = self.make_stub()
        stub.script(self.routes.submit, out.SubmitRejectedResponse(reason='PutsBlocked', detail='x'), status=409)
        async with serving(stub) as tc:
            with pytest.raises(Exception):
                await self.make_client(tc).submit(7, self.request(7))
        # The call's one CLIENT span is named by route and records what the pod answered; whether a refusal is a
        # fault is the pod's call, and the pod's own request span (see the round-trip suite) ends OK with the reason.
        (span,) = [s for s in exporter.get_finished_spans() if s.kind.name == 'CLIENT']
        assert span.name.startswith('POST ')
        assert span.attributes['http.status_code'] == 409
