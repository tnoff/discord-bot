'''MediaSearchHttpServer, tested over HTTP with no client: raw requests in, raw answers out.

The wire shapes it must honour are the contract in `testing/contracts/media_search.py`; the same table drives
the commands pod's client tests, so this is the server's half of the seam. tests/routes/ also runs every
declared reply of this surface against the real handler; what is here is the behaviour around that: which
request bodies are accepted and which are refused.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
import fakeredis.aioredis
import pytest
from aiohttp.test_utils import TestClient, TestServer

from discord_core.clients.redis_client import RedisManager
from discord_core.routes import media_search as routes

from discord_search.servers.media_search_server import MediaSearchHttpServer
from discord_search.workers.search_input_queue import SearchInputQueue



def _served():
    server = MediaSearchHttpServer()
    return server, TestClient(TestServer(server.build_app()))


INPUT = {'request_id': 'in-1', 'guild_id': 1, 'channel_id': 2, 'requester_id': 3, 'requester_name': 'Ada',
         'bundle_uuid': 'b1', 'search': 'a song'}


def _served_with_inputs():
    '''The server over the real input queue, which is what the search pod hands it.'''
    sink = SearchInputQueue(RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True)))
    return TestClient(TestServer(MediaSearchHttpServer(input_sink=sink).build_app()))


@pytest.mark.asyncio
async def test_an_input_is_accepted_and_a_repeat_is_flagged_as_a_duplicate():
    '''`/search/input` stores the `!play` input and answers 202; the same request id again is the same input.'''
    async with _served_with_inputs() as tc:
        first = await tc.post(routes.INPUT.template, json=INPUT)
        again = await tc.post(routes.INPUT.template, json=INPUT)
        first_body, again_body = await first.json(), await again.json()
    assert (first.status, again.status) == (202, 202)
    assert (first_body['duplicate'], again_body['duplicate']) == (False, True)
    assert first_body['request_id'] == 'in-1'


@pytest.mark.asyncio
@pytest.mark.parametrize('body', [{}, {**INPUT, 'tracks': []}, {**INPUT, 'search': None}])
async def test_an_input_that_is_not_a_search_or_tracks_is_refused(body):
    '''A body the request model rejects never reaches the queue.'''
    async with _served_with_inputs() as tc:
        resp = await tc.post(routes.INPUT.template, json=body)
    assert resp.status == 422


@pytest.mark.asyncio
async def test_a_pod_with_no_input_queue_answers_503():
    '''A pod built without a sink says so, rather than accepting an input nothing will expand.'''
    _, client = _served()
    async with client as tc:
        resp = await tc.post(routes.INPUT.template, json=INPUT)
    assert resp.status == 503


@pytest.mark.asyncio
async def test_draining_server_refuses_new_requests():
    '''The shared drain middleware is wired here too, not just on queue servers.'''
    sink = SearchInputQueue(RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True)))
    server = MediaSearchHttpServer(input_sink=sink)
    async with TestClient(TestServer(server.build_app())) as tc:
        server.start_draining()
        resp = await tc.post(routes.INPUT.template, json=INPUT)
    assert resp.status == 503
