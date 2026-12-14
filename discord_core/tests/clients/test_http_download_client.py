'''HttpDownloadClient, tested against the downloader's queue-worker contract and nothing else.

The shared cases are `testing/queue_client_suite.py`; what the downloader pod does with a body it accepts is
discord_downloader/tests/servers/test_download_server.py, and that the two agree is
tests/integration/commands_to_downloader/test_download_round_trip.py.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
import pytest
from aiohttp import ClientResponseError

from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.media_request import MediaRequest
from discord_core.types.search import SearchResult

from discord_core.clients.http_download_client import HttpDownloadClient

from testing.contracts.queue_worker import DOWNLOADS
from testing.queue_client_suite import QueueClientSuite


class TestHttpDownloadClient(QueueClientSuite):
    '''The shared queue-client cases, against the downloader's contract.'''
    client_cls = HttpDownloadClient
    contracts = DOWNLOADS


@pytest.mark.asyncio
async def test_a_status_with_no_rejection_type_is_raised_as_is(mocker):
    '''Only the statuses SUBMIT_REJECTION_BY_STATUS names become rejections; a 500 is the caller's error to see.'''
    client = HttpDownloadClient('http://localhost:9999')
    error = ClientResponseError(request_info=mocker.MagicMock(), history=(), status=500)
    mocker.patch.object(client, '_call_route', side_effect=error)
    with pytest.raises(ClientResponseError) as raised:
        await client.submit(1, MediaRequest(guild_id=1, channel_id=2, requester_name='a', requester_id=3,
                                            search_result=SearchResult(search_type=SearchType.DIRECT,
                                                                       raw_search_string='https://example.com/x')))
    assert raised.value is error
