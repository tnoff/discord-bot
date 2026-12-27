'''
The media-search seam's contract: handing a `!play` input to the search pod.

The request body and the response are `discord_core` types, which the client builds from and the server reads,
so this table only adds what core does not hold: the summary and which statuses a route may answer.

Both ends read this: the search pod's server is proved against it (tests/routes/specs/media_search.py runs
every reply), and the commands pod's client is tested against a stub that serves it
(discord_commands/tests/clients/test_http_media_search_client.py), so neither needs the other pod.
'''
from discord_core.routes import media_search as media_search_routes
from discord_core.types.search_input import SearchInputRequest, SearchInputResponse

from testing.contracts.model import Contract, reply


CONTRACTS = {
    media_search_routes.INPUT: Contract(
        'Hand a `!play` input to the search pod, which expands it and queues each track.',
        request=SearchInputRequest,
        replies=(reply(202, SearchInputResponse, doc='Stored; `duplicate` when the request id was already accepted.'),
                 reply(422, doc='Not exactly one of search and tracks, or not an input.'),
                 reply(503, doc='This pod has no input queue.'))),
}
