'''
The media-search seam, proved against the search pod's real server.

What the route takes and answers is the shared contract (`testing/contracts/media_search.py`, which the
commands pod's client tests read too); this module adds what only the serving pod can: a live server over an
input queue fake, and the calls that make it produce every declared reply.
'''
from unittest.mock import AsyncMock

from discord_core.routes import media_search as media_search_routes
from discord_core.types.search_input import SearchInputResponse

from discord_search.servers.media_search_server import MediaSearchHttpServer

from testing.contracts.media_search import CONTRACTS
from tests.routes.specs._model import Call, operation, serving

def environment():
    '''A media-search pod over an input queue that accepts every input.'''
    sink = AsyncMock()
    sink.submit_input.return_value = False
    return serving(MediaSearchHttpServer(input_sink=sink), sink=sink)


async def input_already_accepted(env) -> dict:
    '''An input whose request id the queue already holds.'''
    env.parts.sink.submit_input.return_value = True
    return {}


async def no_input_queue(env) -> dict:
    '''A pod that was started without an input queue.'''
    env.server.input_sink = None
    return {}


INPUT = {'request_id': 'r1', 'guild_id': 1, 'channel_id': 2, 'requester_id': 3, 'requester_name': 'someone',
         'bundle_uuid': 'b1', 'search': 'a song'}


OPERATIONS = {
    media_search_routes.INPUT: operation(CONTRACTS[media_search_routes.INPUT], (
        Call(202, body=INPUT, variant=SearchInputResponse),
        Call(202, body=INPUT, arrange=input_already_accepted, variant=SearchInputResponse),
        Call(422, body={}),
        Call(503, body=INPUT, arrange=no_input_queue))),
}
