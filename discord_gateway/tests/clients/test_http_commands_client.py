'''HttpCommandsClient, tested against the commands seam's contract and a pod that misbehaves.

Two halves, because a contract only describes what a healthy pod may say:

  * what the client SENDS and how it reads the answers the contract declares go through a `ContractStub`
    built from `testing/contracts/commands.py`, the same description the commands pod's real server is proved
    against (tests/routes/specs/commands.py). The stub fails the test if the client sends a body the contract
    refuses, and refuses to play a reply the contract does not declare;
  * what the client does when the pod is down, slow, erroring or answering nonsense is outside any contract,
    so those tests use a stub pod that plays whatever status they ask for.

That the pod does the right thing with a body it accepts is the pod's own tests, plus the round trips in
tests/integration/gateway_to_commands/.
'''
import asyncio
import contextlib

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from pydantic import ValidationError

from discord_core.clients.http_client_base import SeamResponseInvalid
from discord_core.routes import commands as command_routes
from discord_core.routes import guild_teardown
from discord_core.types.command_envelope import CommandEnvelope
from discord_core.types.command_wire import CommandAcceptedResponse
from discord_core.types.guild_teardown import GuildTeardownAccepted
from discord_core.utils.circuit_breaker import CircuitBreaker, CircuitState

from discord_gateway.clients import http_commands_client
from discord_gateway.clients.http_commands_client import HttpCommandsClient
from discord_gateway.interfaces.commands_client import CommandsClient, CommandsUnavailable

from testing.contracts.commands import CONTRACTS
from testing.contracts.stub import ContractStub, serving

ENVELOPE = CommandEnvelope(guild_id=1, channel_id=2, author_id=3, author_display_name='tyler',
                           author_role_ids=(9,))


@pytest.fixture(name='breaker', autouse=True)
def fresh_breaker(monkeypatch):
    '''The breaker is per process; give every test its own so one test's failures do not open it.'''
    breaker = CircuitBreaker(name='commands', failure_threshold=2, recovery_timeout=30.0)
    monkeypatch.setattr(http_commands_client, '_BREAKER', breaker)
    return breaker


def _client(tc) -> HttpCommandsClient:
    return HttpCommandsClient(str(tc.make_url('')), session=tc.session)


def test_the_client_calls_the_commands_seam():
    """The gateway's peer route check is only live if the client names its seam and its routes."""
    assert HttpCommandsClient.SEAM == 'commands'
    assert HttpCommandsClient.ROUTES_CALLED == command_routes.ALL
    assert command_routes.FORWARD_COMMAND in HttpCommandsClient.ROUTES_CALLED


def test_the_client_implements_the_protocol():
    assert callable(getattr(HttpCommandsClient, 'forward'))
    assert set(CommandsClient.__dict__) >= {'forward', 'teardown_guild'}
    assert callable(getattr(HttpCommandsClient, 'teardown_guild'))


def test_the_teardown_route_is_part_of_the_commands_seam():
    """So the gateway's peer route check demands it of the pod, which has served it since #1160."""
    assert guild_teardown.TEARDOWN_GUILD in HttpCommandsClient.ROUTES_CALLED
    assert guild_teardown.ALL == (guild_teardown.TEARDOWN_GUILD,)


def test_the_contract_describes_every_route_the_client_calls():
    """A route the client calls but the contract does not describe would be untested from both ends."""
    assert set(CONTRACTS) == set(HttpCommandsClient.ROUTES_CALLED)


def test_the_base_url_loses_its_trailing_slash():
    assert HttpCommandsClient('http://pod:8080/')._base_url == 'http://pod:8080'  # pylint: disable=protected-access


# ---------------------------------------------------------------------------
# What the contract describes
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_forward_sends_the_envelope_args_and_id():
    stub = ContractStub(CONTRACTS)
    stub.script(command_routes.FORWARD_COMMAND, CommandAcceptedResponse(status='ok', duplicate=False), 202)
    async with serving(stub) as tc:
        reply = await _client(tc).forward('play', ENVELOPE, {'search': 'a song'}, request_id='r-1',
                                          span_context={'trace_id': 'x'})
    assert reply == CommandAcceptedResponse(status='ok', duplicate=False)
    assert stub.paths_to(command_routes.FORWARD_COMMAND) == [{'command': 'play'}]
    body, = stub.calls_to(command_routes.FORWARD_COMMAND)
    assert body['request_id'] == 'r-1'
    assert body['args'] == {'search': 'a song'}
    assert body['span_context'] == {'trace_id': 'x'}
    assert body['envelope']['author_role_ids'] == [9]
    assert body['envelope']['guild_id'] == 1


@pytest.mark.asyncio
async def test_forward_fills_in_a_request_id_and_default_args():
    stub = ContractStub(CONTRACTS)
    stub.script(command_routes.FORWARD_COMMAND, CommandAcceptedResponse(), 202)
    async with serving(stub) as tc:
        await _client(tc).forward('markov.speak', ENVELOPE)
    body, = stub.calls_to(command_routes.FORWARD_COMMAND)
    assert len(body['request_id']) == 32
    assert body['args'] == {'first_word': '', 'sentence_length': 32}


@pytest.mark.asyncio
async def test_forward_reports_a_duplicate():
    stub = ContractStub(CONTRACTS)
    stub.script(command_routes.FORWARD_COMMAND, CommandAcceptedResponse(status='ok', duplicate=True), 202)
    async with serving(stub) as tc:
        assert (await _client(tc).forward('skip', ENVELOPE)).duplicate is True


@pytest.mark.asyncio
async def test_forward_refuses_bad_args_before_sending():
    stub = ContractStub(CONTRACTS)
    async with serving(stub) as tc:
        with pytest.raises(ValidationError):
            await _client(tc).forward('play', ENVELOPE, {})
    assert not stub.calls


@pytest.mark.asyncio
async def test_a_command_the_pod_has_no_handler_for_is_unavailable():
    """A gateway rolled ahead of the commands pod gets 'commands unavailable', not a dropped command."""
    stub = ContractStub(CONTRACTS)
    stub.script(command_routes.FORWARD_COMMAND, status=501)
    async with serving(stub) as tc:
        with pytest.raises(CommandsUnavailable):
            await _client(tc).forward('skip', ENVELOPE)


@pytest.mark.asyncio
async def test_a_422_is_the_senders_bug_and_does_not_count_against_the_pod(breaker):
    stub = ContractStub(CONTRACTS)
    stub.script(command_routes.FORWARD_COMMAND, status=422)
    async with serving(stub) as tc:
        client = _client(tc)
        for _ in range(3):
            with pytest.raises(aiohttp.ClientResponseError) as caught:
                await client.forward('skip', ENVELOPE)
            assert caught.value.status == 422
    assert breaker.state is CircuitState.CLOSED


@pytest.mark.asyncio
async def test_teardown_guild_posts_to_the_guild():
    stub = ContractStub(CONTRACTS)
    stub.script(guild_teardown.TEARDOWN_GUILD, GuildTeardownAccepted(), 202)
    async with serving(stub) as tc:
        assert await _client(tc).teardown_guild(589886587953741824) == GuildTeardownAccepted()
    assert stub.paths_to(guild_teardown.TEARDOWN_GUILD) == [{'guild_id': '589886587953741824'}]


@pytest.mark.asyncio
async def test_teardown_guild_422_is_the_senders_bug(breaker):
    stub = ContractStub(CONTRACTS)
    stub.script(guild_teardown.TEARDOWN_GUILD, status=422)
    async with serving(stub) as tc:
        with pytest.raises(aiohttp.ClientResponseError) as caught:
            await _client(tc).teardown_guild(7)
    assert caught.value.status == 422
    assert breaker.state is CircuitState.CLOSED


# ---------------------------------------------------------------------------
# What the contract does not describe: a pod that is down, slow, failing or wrong
# ---------------------------------------------------------------------------

class StubPod:
    '''A commands pod that remembers every request and answers with a canned status and body.'''

    def __init__(self, status=202, body=None):
        self.status = status
        self.body = {'status': 'ok', 'duplicate': False} if body is None else body
        self.calls = []

    async def handle(self, request: web.Request) -> web.StreamResponse:
        self.calls.append({'match': dict(request.match_info), 'body': await request.json()})
        return web.json_response(self.body, status=self.status)

    def build_app(self) -> web.Application:
        app = web.Application()
        route = command_routes.FORWARD_COMMAND
        app.router.add_route(route.method, route.template, self.handle)
        return app


@contextlib.asynccontextmanager
async def _connected(pod: StubPod):
    async with TestServer(pod.build_app()) as server:
        async with aiohttp.ClientSession() as session:
            yield HttpCommandsClient(str(server.make_url('')), session=session)


@pytest.mark.asyncio
async def test_a_5xx_is_unavailable_and_is_not_retried():
    pod = StubPod(status=503, body={'error': 'busy'})
    async with _connected(pod) as client:
        with pytest.raises(CommandsUnavailable):
            await client.forward('skip', ENVELOPE)
    assert len(pod.calls) == 1


@pytest.mark.asyncio
async def test_a_pod_that_is_down_is_unavailable():
    async with aiohttp.ClientSession() as session:
        client = HttpCommandsClient('http://127.0.0.1:1', session=session)
        with pytest.raises(CommandsUnavailable):
            await client.forward('skip', ENVELOPE)


@pytest.mark.asyncio
async def test_a_pod_slower_than_the_timeout_is_unavailable(monkeypatch):
    monkeypatch.setattr(http_commands_client, 'ACCEPT_TIMEOUT_SECONDS', 0.05)

    async def slow(_request):
        await asyncio.sleep(1)
        return web.json_response({})

    app = web.Application()
    app.router.add_route('POST', command_routes.FORWARD_COMMAND.template, slow)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        client = HttpCommandsClient(str(server.make_url('')), session=session)
        with pytest.raises(CommandsUnavailable):
            await client.forward('skip', ENVELOPE)


@pytest.mark.asyncio
async def test_repeated_failures_open_the_breaker_and_later_commands_fail_fast(breaker):
    pod = StubPod(status=500)
    async with _connected(pod) as client:
        for _ in range(2):
            with pytest.raises(CommandsUnavailable):
                await client.forward('skip', ENVELOPE)
        assert breaker.state is CircuitState.OPEN
        with pytest.raises(CommandsUnavailable, match='breaker is open'):
            await client.forward('skip', ENVELOPE)
    assert len(pod.calls) == 2


@pytest.mark.asyncio
async def test_a_reply_that_does_not_fit_the_model_names_the_peer():
    pod = StubPod(body={'status': 'nope'})
    async with _connected(pod) as client:
        with pytest.raises(SeamResponseInvalid):
            await client.forward('skip', ENVELOPE)


class StubTeardownPod:
    '''A commands pod serving only the teardown route, recording the guild it was asked about.'''

    def __init__(self, status=202, body=None):
        self.status = status
        self.body = {'status': 'ok'} if body is None else body
        self.guild_ids = []

    async def handle(self, request: web.Request) -> web.StreamResponse:
        self.guild_ids.append(request.match_info['guild_id'])
        return web.json_response(self.body, status=self.status)

    def build_app(self) -> web.Application:
        app = web.Application()
        route = guild_teardown.TEARDOWN_GUILD
        app.router.add_route(route.method, route.template, self.handle)
        return app


@contextlib.asynccontextmanager
async def _connected_teardown(pod: StubTeardownPod):
    async with TestServer(pod.build_app()) as server:
        async with aiohttp.ClientSession() as session:
            yield HttpCommandsClient(str(server.make_url('')), session=session)


@pytest.mark.asyncio
async def test_teardown_guild_with_a_5xx_is_unavailable_and_is_not_retried():
    pod = StubTeardownPod(status=503, body={'error': 'busy'})
    async with _connected_teardown(pod) as client:
        with pytest.raises(CommandsUnavailable, match='teardown of guild 7'):
            await client.teardown_guild(7)
    assert len(pod.guild_ids) == 1


@pytest.mark.asyncio
async def test_teardown_guild_with_a_pod_that_is_down_is_unavailable():
    async with aiohttp.ClientSession() as session:
        client = HttpCommandsClient('http://127.0.0.1:1', session=session)
        with pytest.raises(CommandsUnavailable):
            await client.teardown_guild(7)


@pytest.mark.asyncio
async def test_teardown_guild_shares_the_commands_breaker(breaker):
    pod = StubTeardownPod(status=503, body={'error': 'busy'})
    async with _connected_teardown(pod) as client:
        for _ in range(2):
            with pytest.raises(CommandsUnavailable):
                await client.teardown_guild(7)
        assert breaker.state is CircuitState.OPEN
        with pytest.raises(CommandsUnavailable, match='breaker is open'):
            await client.teardown_guild(7)
    assert len(pod.guild_ids) == 2


@pytest.mark.asyncio
async def test_teardown_guild_rejects_an_answer_that_is_not_the_contract():
    pod = StubTeardownPod(body={'status': 'nope'})
    async with _connected_teardown(pod) as client:
        with pytest.raises(SeamResponseInvalid):
            await client.teardown_guild(7)
