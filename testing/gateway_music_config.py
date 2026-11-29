'''
The gateway's `music` config as its tests build it, and the fixture that keeps cleanup from reaching a commands pod.
'''
from unittest.mock import AsyncMock

import pytest

from discord_gateway.clients.http_commands_client import HttpCommandsClient

from testing.helpers import merge_config_blocks


BASE_MUSIC_CONFIG = {
    'general': {
        'commands_http_url': 'http://commands:8086',
        'include': {
            'music': True
        }
    },
    'music': {
        'broker_client': {'url': 'http://broker-host:8081'},
    },
}

# The blocks the gateway used to need for the downloader and the search pod. The commands pod reads
# them now; a deployed gateway config may still carry them, and must still load.
LEGACY_CLIENT_BLOCKS = {
    'download_client': {'url': 'http://downloader-host:8083'},
    'youtube_music_search_client': {'url': 'http://search-host:8084'},
    'media_search_client': {'url': 'http://search-host:8084'},
}


def music_config(*overrides: dict) -> dict:
    '''
    Deep-merge test overrides onto BASE_MUSIC_CONFIG.

    Call sites used to write `override | BASE_MUSIC_CONFIG`, which was safe only
    because the base had no 'music' key. It has one now — broker_client is required
    config — and a shallow merge would silently drop either the override's music
    settings or the required broker url, depending on operand order. Two levels of merge is all this config shape needs.
    '''
    return merge_config_blocks(BASE_MUSIC_CONFIG, *overrides)


@pytest.fixture(name='teardown_guild', autouse=True)
def fixture_teardown_guild(mocker):
    '''The commands pod, which cleanup asks to clear the guild's queued work.'''
    return mocker.patch.object(HttpCommandsClient, 'teardown_guild', new_callable=AsyncMock)


def music_download_config(download: dict) -> dict:
    '''The gateway config with music enabled and `music.download` set to `download`.'''
    return music_config({'general': {'include': {'music': True}}, 'music': {'download': download}})
