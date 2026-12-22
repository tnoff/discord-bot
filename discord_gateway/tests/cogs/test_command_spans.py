'''
Every command a cog registers is a span under its real name, tagged as coming from outside the pods.

The gateway manifest ignores the fake names the wrapper's own tests use (`testcog.`), and no test ran a real
command through it, so the generated telemetry docs listed none of the gateway's SERVER spans. This walks the
commands each cog registers, checks each is wrapped, and runs the wrapper under each one's real cog and command
name so the manifest records them. A command added without `@command_wrapper` fails here.
'''
import pytest
from discord.ext import commands
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from discord_gateway.cogs.general import General
from discord_gateway.cogs.markov import Markov
from discord_gateway.cogs.music import Music
from discord_gateway.cogs.role import RoleAssignment
from discord_gateway.cogs.urban import UrbanDictionary
from discord_gateway.utils.otel_command import command_wrapper

from testing.fakes.command_context import make_command_context
from testing.tracing_support import record_spans

COGS = (General, Markov, Music, RoleAssignment, UrbanDictionary)

# A group only dispatches to its subcommands, which are what a user's message runs and what are wrapped.
COMMANDS = [(cog, command) for cog in COGS for command in cog.__cog_commands__
            if not isinstance(command, commands.Group)]


def _id(case) -> str:
    cog, command = case
    return f'{cog.__cog_name__}.{command.name}'


@pytest.mark.parametrize('case', COMMANDS, ids=_id)
def test_every_command_is_wrapped(case):
    _, command = case
    assert getattr(command.callback, 'command_wrapped', False), f'{command.name} is not under @command_wrapper'


def _context(case):
    cog, command = case
    ctx = make_command_context()
    ctx.command.name = command.name
    ctx.command.cog.qualified_name = cog.__cog_name__
    return ctx


async def _handler(_self, _ctx):
    return 'ok'


@pytest.mark.asyncio
@pytest.mark.parametrize('case', COMMANDS, ids=_id)
async def test_every_command_runs_as_its_own_span(case):
    '''Uses the real tracer, so the span lands in the gateway's telemetry manifest under the command's real name.'''
    assert await command_wrapper(_handler)(None, _context(case)) == 'ok'


@pytest.mark.asyncio
async def test_a_command_is_a_server_span_tagged_external(mocker):
    '''The span is named for the cog and command, and says the work came from a Discord user.'''
    exporter = record_spans(mocker)
    assert await command_wrapper(_handler)(None, _context(COMMANDS[0])) == 'ok'
    (span,) = exporter.get_finished_spans()
    cog, command = COMMANDS[0]
    assert span.name == f'{cog.__cog_name__.lower()}.{command.name}'
    assert span.kind is SpanKind.SERVER
    assert span.attributes['origin'] == 'external'
    assert span.status.status_code is StatusCode.OK
