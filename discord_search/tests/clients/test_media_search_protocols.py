'''Tests for the media-search Protocol and the YouTube prefixes the search pod shares.'''
import pytest

from discord_search.utils.catalog import CatalogResponse

from discord_search.clients.media_search_protocols import MediaSearchClient
from discord_search.utils.integrations import common as integration_common


class FakeMediaSearch:
    '''Implements both provider calls.'''

    async def spotify_source(self, playlist_id=None, album_id=None, track_id=None):
        '''Return a one-item catalog naming whichever id was given.'''
        chosen = playlist_id or album_id or track_id
        return CatalogResponse(items=[{'search_string': chosen}])

    async def youtube_source(self, playlist_id):
        '''Return an empty catalog.'''
        return CatalogResponse(collection_name=playlist_id)


class OnlySpotify:
    '''Missing the youtube call.'''

    async def spotify_source(self, playlist_id=None, album_id=None, track_id=None):
        '''Return an empty catalog named after the ids.'''
        return CatalogResponse(collection_name=f'{playlist_id}{album_id}{track_id}')


@pytest.mark.asyncio
async def test_media_search_protocol_is_runtime_checkable():
    '''A class with both calls conforms; one missing a call does not'''
    assert isinstance(FakeMediaSearch(), MediaSearchClient)
    assert not isinstance(OnlySpotify(), MediaSearchClient)
    catalog = await FakeMediaSearch().spotify_source(track_id='t1')
    assert [item.search_string for item in catalog.items] == ['t1']
def test_shared_constants_describe_the_youtube_prefixes():
    '''The prefixes hold the documented values'''
    assert integration_common.YOUTUBE_VIDEO_PREFIX == 'https://www.youtube.com/watch?v='
    assert integration_common.YOUTUBE_SHORT_PREFIX == 'https://www.youtube.com/shorts/'
