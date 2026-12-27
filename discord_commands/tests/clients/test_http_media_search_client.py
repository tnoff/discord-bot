'''HttpMediaSearchClient, tested against the media-search contract and nothing else.

The client is served by a `ContractStub` built from `testing/contracts/media_search.py`, the same description
the search pod's real server is proved against. So this checks the client's half of the seam: the bodies it
sends are ones the contract accepts (the stub records a violation, and the test fails, if not), and it reads
the reply the contract declares. It does not need the search pod, and that is the point.

That the pod does the right thing with a body it accepts is the pod's own tests
(discord_search/tests/servers/test_media_search_server.py).
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
import pytest

from discord_core.routes import media_search as routes
from discord_core.types.search_input import SearchInputRequest, SearchInputResponse

from discord_commands.clients.http_media_search_client import HttpMediaSearchClient

from ci._image_deps import measure
from testing.contracts.media_search import CONTRACTS
from testing.contracts.stub import ContractStub, serving
from testing.api_paths import under


def _client(tc) -> HttpMediaSearchClient:
    return HttpMediaSearchClient(str(tc.make_url('')), session=tc.session)


@pytest.mark.asyncio
async def test_the_stub_refuses_a_reply_the_contract_does_not_declare():
    '''The guard the other tests lean on: a test cannot make the pod say something it never says.'''
    stub = ContractStub(CONTRACTS)
    with pytest.raises(AssertionError, match='declares no 404 reply'):
        stub.script(routes.INPUT, status=404)
    with pytest.raises(AssertionError, match='is none of'):
        stub.script(routes.INPUT, {'unexpected': True}, status=202)


@pytest.mark.asyncio
async def test_the_stub_flags_a_body_the_contract_refuses():
    '''...and a client that sends one fails the test even if it ignores the answer.'''
    stub = ContractStub(CONTRACTS)
    stub.script(routes.INPUT, SearchInputResponse(request_id='r-1', duplicate=False), status=202)
    with pytest.raises(AssertionError, match='broke the contract'):
        async with serving(stub) as tc:
            await tc.post(under('discord_search', '/search/input'), json={'request_id': 'r-1'})


def test_http_client_pulls_in_no_provider_sdk():
    '''
    Importing this module must not pull spotipy into a process.

    The search pod's provider client imports both SDKs at module scope to catch their exceptions, and this class
    lives apart from it for that reason. Measured in a clean interpreter, the same way the per-image
    boundaries are, because an import chain is not something to verify by reading: the ytmusicapi leak that
    CrashLooped a pod was invisible in the source too.
    '''
    imported = set(measure('discord_commands.clients.http_media_search_client')['packages'])
    assert 'spotipy' not in imported


@pytest.mark.asyncio
@pytest.mark.parametrize('duplicate', [False, True])
async def test_submit_input_sends_the_input_and_says_whether_it_was_a_repeat(duplicate):
    '''The input goes out as the contract describes it, and the pod's duplicate flag comes back.'''
    request = SearchInputRequest(request_id='r-1', guild_id=11, channel_id=22, requester_id=33, requester_name='Tyler',
                                 bundle_uuid='b-1', search='foo bar')
    stub = ContractStub(CONTRACTS)
    stub.script(routes.INPUT, SearchInputResponse(request_id='r-1', duplicate=duplicate), status=202)
    async with serving(stub) as tc:
        result = await _client(tc).submit_input(request)
    assert result is duplicate
    assert stub.calls_to(routes.INPUT)[0]['request_id'] == 'r-1'
    assert stub.calls_to(routes.INPUT)[0]['search'] == 'foo bar'
