'''The commands seam end to end: the gateway's real client against the commands pod's real server.

Deliberately thin. Each pod is tested against the seam's contract on its own: the client against a stub that
serves the contract (discord_gateway/tests/clients/test_http_commands_client.py), the server over raw HTTP
(discord_commands/tests/servers/test_commands_server.py), and the handlers against every declared reply
(tests/routes/). What none of those can show is that a value means the same thing on both sides of the wire:
that the envelope and arguments a caller sends are the ones the handler runs with, that a replayed request id
is recognised, and that a gap in the pod (no handler yet) reaches the caller as "unavailable".
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
import asyncio
import contextlib
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from discord_core.types.command_args import PlayArgs
from discord_core.types.command_envelope import CommandEnvelope
from discord_core.utils.circuit_breaker import CircuitBreaker

from discord_commands.servers.commands_server import CommandsHttpServer
from discord_gateway.clients import http_commands_client
from discord_gateway.clients.http_commands_client import HttpCommandsClient
from discord_gateway.interfaces.commands_client import CommandsUnavailable
from testing.command_queue import make_executor

ENVELOPE = CommandEnvelope(guild_id=1, channel_id=2, author_id=3, author_display_name='tyler',
                           author_role_ids=(9,))


@pytest.fixture(autouse=True)
def fresh_breaker(monkeypatch):
    '''The client's breaker is per process; a test that trips it must not affect the next.'''
    monkeypatch.setattr(http_commands_client, '_BREAKER', CircuitBreaker(name='commands'))


@contextlib.asynccontextmanager
async def served(handlers, teardown=None):
    '''A real server over a real executor, and a real client pointed at it.'''
    executor = make_executor(handlers)
    async with TestServer(CommandsHttpServer(executor, teardown or MagicMock(submit=AsyncMock())).build_app()) as server:
        async with aiohttp.ClientSession() as session:
            yield executor, HttpCommandsClient(str(server.make_url('')), session=session)
    await executor.close()


@pytest.mark.asyncio
async def test_the_envelope_and_arguments_reach_the_handler_whole():
    ran = []

    async def play(env, args):
        ran.append((env, args))

    async with served({'play': play}) as (executor, client):
        reply = await client.forward('play', ENVELOPE, {'search': 'a song'}, request_id='r-1')
        assert (reply.status, reply.duplicate) == ('ok', False)
        await asyncio.gather(*executor._workers.values())  # pylint: disable=protected-access
    assert ran == [(ENVELOPE, PlayArgs(search='a song'))]


@pytest.mark.asyncio
async def test_a_replayed_request_is_reported_as_a_duplicate_and_runs_once():
    ran = []

    async def play(_env, args):
        ran.append(args)

    async with served({'play': play}) as (executor, client):
        first = await client.forward('play', ENVELOPE, {'search': 'a'}, request_id='r-1')
        again = await client.forward('play', ENVELOPE, {'search': 'a'}, request_id='r-1')
        await asyncio.gather(*executor._workers.values())  # pylint: disable=protected-access
    assert (first.duplicate, again.duplicate) == (False, True)
    assert len(ran) == 1


@pytest.mark.asyncio
async def test_a_known_command_with_no_handler_reaches_the_caller_as_unavailable():
    """A gateway rolled ahead of this pod gets 'commands unavailable', not a dropped command."""
    async with served({}) as (_, client):
        with pytest.raises(CommandsUnavailable):
            await client.forward('skip', ENVELOPE)


@pytest.mark.asyncio
async def test_a_teardown_reaches_the_pod_for_the_guild():
    teardown = MagicMock(submit=AsyncMock(return_value=True))
    async with served({}, teardown) as (_, client):
        reply = await client.teardown_guild(42)
    assert reply.status == 'ok'
    teardown.submit.assert_awaited_once_with(42)


@pytest.mark.asyncio
async def test_a_teardown_is_accepted_when_one_is_already_running():
    """The job is idempotent, so the caller is told the same thing either way."""
    teardown = MagicMock(submit=AsyncMock(return_value=False))
    async with served({}, teardown) as (_, client):
        reply = await client.teardown_guild(42)
    assert reply.status == 'ok'
