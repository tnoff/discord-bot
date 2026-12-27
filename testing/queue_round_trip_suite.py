'''
One real client talking to one real server, for the queue-worker seam: what neither end can show alone.

``queue_client_suite`` shows the client sends what the contract accepts and reads every reply it declares;
``queue_server_suite`` shows the server accepts that and answers those replies. What is left is that the two
*mean the same thing*: that the status a refusal rides on is the one the client decodes, that a fault the server
turns into a 500 is one the client retries, and that a trace crosses the wire in one piece. So this keeps a round
trip per route, the refusals, and the span behaviour that only exists when both halves are in the process.

A pod's test module subclasses ``QueueRoundTripSuite`` and names its client and server classes.
'''
from unittest.mock import AsyncMock

import pytest
from aiohttp import ClientResponseError
from aiohttp.test_utils import TestClient, TestServer
from opentelemetry.trace import StatusCode

from discord_core.types.queue import PutsBlocked, SUBMIT_REJECTION_STATUS

from testing.queue_worker_support import FakeQueueWorker, QueueSuiteBase, playlist_add_request
from testing.tracing_support import record_spans


class QueueRoundTripBase(QueueSuiteBase):
    '''The cases a pod that takes no submit passes: a real client and a real server, clear and block.'''

    def make_pod(self, worker=None):
        '''A (worker, TestClient) pair: a real server over a fake worker.'''
        worker = worker or FakeQueueWorker()
        return worker, TestClient(TestServer(self.server_cls(worker).build_app()))

    def make_client(self, tc):
        '''A real client pointed at the TestClient's server.'''
        return self.client_cls(str(tc.make_url('')), session=tc.session)

    @pytest.mark.asyncio
    async def test_a_clear_round_trip_preserves_what_the_predicate_keeps(self):
        '''The predicate becomes a flag on the wire and a predicate again in the pod: the playlist add is kept (its
        bundle reported back) and only the download is dropped, deserialised back to a request.'''
        _, tc = self.make_pod(FakeQueueWorker(clear_items=[
            self.request(7), playlist_add_request(7, bundle_uuid='keep-bundle')]))
        async with tc:
            result = await self.make_client(tc).clear_guild_queue(7, preserve_predicate=lambda r: not r.download_file)
        assert [item.download_file for item in result.dropped] == [True]
        assert result.preserved_bundle_uuids == {'keep-bundle'}

    @pytest.mark.asyncio
    async def test_a_block_round_trip_blocks_the_guild(self):
        '''block_guild reaches the worker and reports True.'''
        worker, tc = self.make_pod()
        async with tc:
            assert await self.make_client(tc).block_guild(7) is True
        worker.block_guild.assert_awaited_once_with(7)


class QueueRoundTripSuite(QueueRoundTripBase):
    '''Every case, for a pod that also takes submits: the refusals and the span behaviour of a submit.'''

    @pytest.mark.asyncio
    async def test_a_submit_reaches_the_worker_with_its_priority(self):
        '''What the client sends is what the worker is handed.'''
        worker, tc = self.make_pod()
        async with tc:
            await self.make_client(tc).submit(7, self.request(7), priority=2)
        worker.submit.assert_awaited_once()
        args, kwargs = worker.submit.await_args
        assert (args[0], args[1].search_result.raw_search_string, kwargs['priority']) == (
            7, self.request_search_string, 2)

    @pytest.mark.parametrize('expected', list(SUBMIT_REJECTION_STATUS))
    @pytest.mark.asyncio
    async def test_a_refusal_arrives_as_the_exception_the_worker_raised(self, expected):
        '''The worker's own refusal reaches the cog as the same exception, once: the status the server picks is the
        one the client decodes, and a refusal is not retried. Before this, a blocked guild was a 500 the bot retried
        three times and `except PutsBlocked` never matched (trace fc7c6b0b, 2026-08-17).'''
        worker, tc = self.make_pod()
        worker.submit = AsyncMock(side_effect=expected('refused'))
        async with tc:
            with pytest.raises(expected):
                await self.make_client(tc).submit(7, self.request(7))
        assert worker.submit.await_count == 1

    @pytest.mark.asyncio
    async def test_a_genuine_fault_still_raises_and_is_retried(self, mocker):
        '''Only the two refusals are translated. Anything else is a real server fault: a 500, retried, surfacing raw.'''
        mocker.patch('discord_core.utils.retry.async_sleep', new=AsyncMock())  # the 1s, 2s, 4s backoff is not the point
        worker, tc = self.make_pod()
        worker.submit = AsyncMock(side_effect=RuntimeError('boom'))
        async with tc:
            with pytest.raises(ClientResponseError):
                await self.make_client(tc).submit(7, self.request(7))
        assert worker.submit.await_count > 1

    @pytest.mark.asyncio
    async def test_a_refusal_leaves_the_pods_request_span_ok_and_linked(self, mocker):
        '''The pod's request span is a child of the call's client span and ends OK, or every blocked-guild submit
        reads as a server fault.'''
        exporter = record_spans(mocker)
        worker, tc = self.make_pod()
        worker.submit = AsyncMock(side_effect=PutsBlocked('blocked'))
        async with tc:
            with pytest.raises(PutsBlocked):
                await self.make_client(tc).submit(7, self.request(7))
        spans = exporter.get_finished_spans()
        client = next(s for s in spans if s.kind.name == 'CLIENT')
        server = next(s for s in spans if s.kind.name == 'SERVER')
        assert server.parent.span_id == client.context.span_id
        assert server.status.status_code is not StatusCode.ERROR
        assert server.attributes['queue.submit_rejection'] == 'PutsBlocked'

    @pytest.mark.asyncio
    async def test_real_work_is_traced_on_both_halves(self, mocker):
        '''A submit loses work if it fails, so it is traced end to end: one CLIENT span for the call and the pod's
        request span under it, both named by the route.'''
        exporter = record_spans(mocker)
        _, tc = self.make_pod()
        async with tc:
            await self.make_client(tc).submit(7, self.request(7))
        by_kind = {s.kind.name: s.name for s in exporter.get_finished_spans()}
        assert by_kind['CLIENT'] == by_kind['SERVER']
        assert by_kind['CLIENT'].startswith('POST ')
