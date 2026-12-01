'''The commands pod's server, driven over raw HTTP.

What a client does with these answers is the gateway's own tests
(discord_gateway/tests/clients/test_http_commands_client.py, against the same contract), and the two
halves together are tests/integration/gateway_to_commands/.
'''
import contextlib
from unittest.mock import MagicMock

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from discord_core.routes import commands as command_routes
from discord_core.types.command_envelope import CommandEnvelope

from discord_commands.servers.commands_server import CommandsHttpServer
from discord_commands.workers.command_executor import CommandExecutor
from testing.api_paths import under

ENVELOPE = CommandEnvelope(guild_id=1, channel_id=2, author_id=3, author_display_name='tyler',
                           author_role_ids=(9,))


@contextlib.asynccontextmanager
async def served(handlers, teardown=None):
    '''A real server over a real executor, and a session to call it with.'''
    executor = CommandExecutor(handlers)
    commands_server = CommandsHttpServer(executor, teardown or MagicMock())
    async with TestServer(commands_server.build_app()) as server:
        async with aiohttp.ClientSession() as session:
            yield executor, server, session, commands_server
    await executor.close()


def test_it_serves_exactly_the_routes_in_the_registry():
    app = CommandsHttpServer(CommandExecutor({}), MagicMock()).build_app()
    served_routes = {(r.method, r.resource.canonical) for r in app.router.routes()
                     if r.method not in ('HEAD',) and r.resource.canonical != '/_contract'}
    assert {('POST', route.template) for route in command_routes.ALL} <= served_routes
    handlers = CommandsHttpServer(CommandExecutor({}), MagicMock()).route_handlers()
    assert set(handlers) == set(command_routes.ALL)


async def _post(session, server, path, body=None, data=None):
    async with session.post(str(server.make_url(path)), json=body, data=data) as resp:
        return resp.status


@pytest.mark.asyncio
async def test_a_command_the_contract_does_not_know_is_a_422():
    async with served({}) as (_, server, session, _):
        status = await _post(session, server, under('discord_commands', '/commands/not-a-command'), {
            'envelope': ENVELOPE.model_dump(mode='json'), 'args': {}, 'request_id': 'r-1'})
    assert status == 422


@pytest.mark.asyncio
async def test_arguments_that_do_not_fit_are_a_422():
    async with served({'play': lambda *_: None}) as (_, server, session, _):
        status = await _post(session, server, under('discord_commands', '/commands/play'), {
            'envelope': ENVELOPE.model_dump(mode='json'), 'args': {}, 'request_id': 'r-1'})
    assert status == 422


@pytest.mark.asyncio
async def test_a_body_that_is_not_json_is_a_422():
    async with served({'skip': lambda *_: None}) as (_, server, session, _):
        status = await _post(session, server, under('discord_commands', '/commands/skip'), data='not json')
    assert status == 422


@pytest.mark.asyncio
async def test_a_body_without_an_envelope_is_a_422():
    async with served({'skip': lambda *_: None}) as (_, server, session, _):
        status = await _post(session, server, under('discord_commands', '/commands/skip'), {'args': {}, 'request_id': 'r-1'})
    assert status == 422


@pytest.mark.asyncio
async def test_a_draining_server_refuses_new_commands():
    body = {'envelope': ENVELOPE.model_dump(mode='json'), 'args': {}, 'request_id': 'r-1'}
    async with served({'skip': lambda *_: None}) as (_, server, session, commands_server):
        commands_server.start_draining()
        status = await _post(session, server, under('discord_commands', '/commands/skip'), body)
    assert status == 503


@pytest.mark.asyncio
async def test_a_teardown_for_a_guild_id_that_is_not_a_number_is_a_422():
    teardown = MagicMock()
    async with served({}, teardown) as (_, server, session, _):
        status = await _post(session, server, under('discord_commands', '/guilds/not-a-number/teardown'), {})
    assert status == 422
    teardown.submit.assert_not_called()


@pytest.mark.asyncio
async def test_a_draining_server_refuses_a_teardown():
    teardown = MagicMock()
    async with served({}, teardown) as (_, server, session, commands_server):
        commands_server.start_draining()
        status = await _post(session, server, under('discord_commands', '/guilds/42/teardown'), {})
    assert status == 503
    teardown.submit.assert_not_called()
