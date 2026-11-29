'''
The commands seam's contract: forwarding a parsed command to the commands pod, and tearing a guild down.

The request body, the answers and the path parameter are `discord_core` types, which the gateway's client builds
from and the commands pod reads, so this table only adds what core does not hold: the summary and which statuses
a route may answer. A command that the pod accepts is a 202 (taken, not run), and every other answer is the
sender's mistake or this build's gap, never the command failing.

Both ends read this: the commands pod's server is proved against it (tests/routes/specs/commands.py runs every
reply), and the gateway's client is tested against a stub that serves it
(discord_gateway/tests/clients/test_http_commands_client.py), so neither needs the other pod.
'''
from discord_core.routes import commands as command_routes
from discord_core.routes import guild_teardown as teardown_routes
from discord_core.types.command_wire import CommandAcceptedResponse, CommandRequestBody
from discord_core.types.guild_teardown import GuildTeardownAccepted

from testing.contracts.model import Contract, reply


CONTRACTS = {
    command_routes.FORWARD_COMMAND: Contract(
        'Hand a command to the pod. 202 means accepted, not run.', request=CommandRequestBody,
        replies=(reply(202, CommandAcceptedResponse, doc='Taken. `duplicate` is true when this '
                                                          'request_id was accepted before.'),
                 reply(422, doc='Not JSON, does not fit the body, unknown command, or bad arguments.'),
                 reply(501, doc='A known command this build has no handler for.'))),
    teardown_routes.TEARDOWN_GUILD: Contract(
        "Start releasing a guild's queues. 202 means started, not finished.", path={'guild_id': int},
        replies=(reply(202, GuildTeardownAccepted), reply(422, doc='guild_id is not an integer.'))),
}
