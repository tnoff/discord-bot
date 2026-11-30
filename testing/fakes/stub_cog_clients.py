'''
Plain mocks for the clients a cog holds, for gateway tests that need the attribute to exist and nothing more.

`in_process_stack` stands up the broker, downloader and search code behind those attributes, which is right for a
test of what that code does and wrong for a test of the cog: it carries three other pods into the test. The
tests that need the real thing are in tests/integration/gateway_to_broker/.
'''
from typing import Any
from unittest.mock import AsyncMock


def attach_stub_broker(cog: Any) -> AsyncMock:
    '''Give the cog a mock broker client. Every call answers with a mock.'''
    cog.broker_client = AsyncMock()
    return cog.broker_client


def attach_stub_download(cog: Any) -> AsyncMock:
    '''Give the cog a mock download client.'''
    cog.download_client = AsyncMock()
    return cog.download_client


def attach_stub_search(cog: Any) -> AsyncMock:
    '''Give the cog a mock ytmusic search client.'''
    cog.youtube_music_search_client = AsyncMock()
    return cog.youtube_music_search_client
