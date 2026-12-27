
import requests
from opentelemetry.trace import SpanKind

from discord_core.utils.otel import otel_span_wrapper

from discord_search.utils.catalog import CatalogResponse, CatalogItem
from discord_search.utils.integrations.common import YOUTUBE_VIDEO_PREFIX

from discord_search.utils.integrations.third_party_naming import ThirdPartyNaming

YOUTUBE_API_URL = 'https://www.googleapis.com/youtube/v3'
# Seconds. requests has no default timeout, and playlist_get runs on a worker thread
# that a hung connection would hold forever.
REQUEST_TIMEOUT = 30


class YoutubeApiError(Exception):
    '''
    A YouTube Data API call failed or answered with a shape we do not understand.

    LocalMediaSearchClient turns this into MediaSearchError, the same way it did for the
    google client's HttpError. The message never carries the API key: it travels in a header,
    not the URL, so neither this message nor a requests exception's URL can leak it.
    '''


class YoutubeClient():
    '''
    Youtube API Functions

    Plain REST against the two Data API v3 endpoints we use (playlists.list, playlistItems.list),
    not google-api-python-client: that package bundles discovery documents for every Google API
    (115MB unpacked) and releases constantly, and we use none of it. Changes to the endpoints are
    tracked by Renovate, see the youtube-api-revisions datasource in renovate.json.
    '''
    def __init__(self, google_api_token: str):
        self.google_api_token = google_api_token
        self.session = requests.Session()
        self.session.headers['x-goog-api-key'] = google_api_token

    def _get(self, resource: str, **params) -> dict:
        '''GET one v3 resource and return the decoded JSON body, or raise YoutubeApiError.'''
        try:
            response = self.session.get(f'{YOUTUBE_API_URL}/{resource}', params=params, timeout=REQUEST_TIMEOUT)
        except requests.RequestException as exc:
            raise YoutubeApiError(f'youtube {resource} request failed: {type(exc).__name__}') from exc
        if not response.ok:
            raise YoutubeApiError(f'youtube {resource} returned {response.status_code}: {self._error_message(response)}')
        try:
            return response.json()
        except ValueError as exc:
            raise YoutubeApiError(f'youtube {resource} returned a body that is not JSON') from exc

    @staticmethod
    def _error_message(response: requests.Response) -> str:
        '''Google wraps failures as {"error": {"message": ...}}; fall back to the HTTP reason.'''
        try:
            return response.json()['error']['message']
        except (ValueError, KeyError, TypeError):
            return response.reason or 'no detail'

    def playlist_get(self, playlist_id: str, pagination_limit: int = 50) -> CatalogResponse:
        '''
        Youtube Playlist Get

        playlist_id : ID of youtube playlist
        pagination_limit : Pagination limit for each API call
        '''
        with otel_span_wrapper('youtube.playlist_get', attributes={ThirdPartyNaming.YOUTUBE_PLAYLIST.value: playlist_id}, kind=SpanKind.CLIENT):
            try:
                playlist = self._get('playlists', part='snippet', id=playlist_id)
                if not playlist['items']:
                    raise YoutubeApiError(f'youtube playlist {playlist_id} not found')
                playlist_title = playlist['items'][0]['snippet']['title']

                items = []
                page_token = None
                while True:
                    # A None pageToken is dropped by requests, which is what the first page needs.
                    page = self._get('playlistItems', part='snippet', playlistId=playlist_id,
                                     maxResults=pagination_limit, pageToken=page_token)
                    for item in page['items']:
                        items.append(CatalogItem(search_string=f'{YOUTUBE_VIDEO_PREFIX}{item["snippet"]["resourceId"]["videoId"]}',
                                                 title=item['snippet']['title']))
                    page_token = page.get('nextPageToken')
                    if page_token is None:
                        return CatalogResponse(items=items, collection_name=playlist_title)
            except (KeyError, TypeError) as exc:
                raise YoutubeApiError(f'youtube playlist {playlist_id} response had an unexpected shape: {exc!r}') from exc
