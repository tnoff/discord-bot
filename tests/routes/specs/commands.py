'''
The commands seam: command forwarding and guild teardown, as the commands pod serves them.

``args`` in the forward body is validated against a model that depends on the ``{command}`` in
the path (``COMMAND_ARGS``), so the document types it as an object and the per-command shapes
live in ``discord_core/types/command_args.py``.
'''
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

from discord_core.routes import commands as command_routes
from discord_core.routes import guild_teardown as teardown_routes
from discord_core.types.command_envelope import CommandEnvelope
from discord_core.types.command_wire import CommandRequestBody

from discord_commands.servers.commands_server import CommandsHttpServer

from testing.api_paths import under
from testing.command_queue import make_executor
from testing.contracts.commands import CONTRACTS
from tests.routes.specs._model import Call, operation, serving

ENVELOPE = CommandEnvelope(guild_id=1, channel_id=2, author_id=3, author_display_name='tyler')


async def _hello(_envelope, _args):
    '''A command that does nothing.'''


@asynccontextmanager
async def environment():
    '''A commands pod serving `hello` only, over a real executor and a stand-in teardown.'''
    executor = make_executor({'hello': _hello})
    try:
        async with serving(CommandsHttpServer(executor, MagicMock(submit=AsyncMock(return_value=True)))) as env:
            yield env
    finally:
        await executor.close()


def forward(request_id: str = 'r-1') -> dict:
    '''A forward body for a command that takes no arguments.'''
    return CommandRequestBody(envelope=ENVELOPE, request_id=request_id).model_dump(mode='json')


async def already_sent(env) -> dict:
    '''The same request id accepted once already.'''
    resp = await env.client.post(under('discord_commands', '/commands/hello'), json=forward())
    assert resp.status == 202
    return {}


OPERATIONS = {
    command_routes.FORWARD_COMMAND: operation(
        CONTRACTS[command_routes.FORWARD_COMMAND],
        (Call(202, body=forward(), path={'command': 'hello'}),
         Call(202, body=forward(), path={'command': 'hello'}, arrange=already_sent),
         Call(422, body={}, path={'command': 'hello'}),
         Call(501, body=forward(), path={'command': 'meta'}))),
    teardown_routes.TEARDOWN_GUILD: operation(
        CONTRACTS[teardown_routes.TEARDOWN_GUILD],
        (Call(202, path={'guild_id': 5}), Call(422, path={'guild_id': 'abc'}))),
}
