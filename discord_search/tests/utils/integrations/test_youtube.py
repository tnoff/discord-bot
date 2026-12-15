import pytest
import requests

from discord_search.utils.integrations.youtube import YoutubeApiError, YoutubeClient, YOUTUBE_API_URL, REQUEST_TIMEOUT


class FakeResponse():
    def __init__(self, body=None, status_code=200, reason='OK', not_json=False):
        self.body = body
        self.status_code = status_code
        self.reason = reason
        self.not_json = not_json

    @property
    def ok(self):
        return self.status_code < 400

    def json(self):
        if self.not_json:
            raise ValueError('not json')
        return self.body


def playlist_body(title='Example Playlist'):
    return {'items': [{'snippet': {'title': title}}]}


def items_body(*video_ids, next_token=None):
    body = {'items': [{'snippet': {'title': f'title {video_id}', 'resourceId': {'videoId': video_id}}} for video_id in video_ids]}
    if next_token:
        body['nextPageToken'] = next_token
    return body


class FakeSession():
    '''Stands in for requests.Session, answering each GET from a queue and recording the calls.'''
    def __init__(self, responses):
        self.headers = {}
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append({'url': url, 'params': params, 'timeout': timeout})
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def make_client(mocker, responses):
    session = FakeSession(responses)
    mocker.patch('discord_search.utils.integrations.youtube.requests.Session', return_value=session)
    return YoutubeClient('secret-key'), session


def test_youtube_playlist_get(mocker):
    client, session = make_client(mocker, [FakeResponse(playlist_body()), FakeResponse(items_body('1234ABC', '1234ABCDEFG'))])
    result = client.playlist_get('1234')
    assert len(result.items) == 2
    assert '1234ABC' in result.items[0].search_string
    assert result.items[0].title == 'title 1234ABC'
    assert result.collection_name == 'Example Playlist'
    assert [call['url'] for call in session.calls] == [f'{YOUTUBE_API_URL}/playlists', f'{YOUTUBE_API_URL}/playlistItems']
    assert session.calls[0]['params'] == {'part': 'snippet', 'id': '1234'}
    assert session.calls[1]['params'] == {'part': 'snippet', 'playlistId': '1234', 'maxResults': 50, 'pageToken': None}
    assert all(call['timeout'] == REQUEST_TIMEOUT for call in session.calls)


def test_youtube_api_key_travels_in_a_header_not_the_url(mocker):
    '''requests exception messages and OTel spans both record the URL, so a key in it would leak.'''
    client, session = make_client(mocker, [FakeResponse(playlist_body()), FakeResponse(items_body('a'))])
    client.playlist_get('1234')
    assert session.headers == {'x-goog-api-key': 'secret-key'}
    assert all('secret-key' not in str(call) for call in session.calls)


def test_youtube_playlist_get_follows_next_page_token(mocker):
    client, session = make_client(mocker, [FakeResponse(playlist_body()),
                                           FakeResponse(items_body('first', next_token='page-2')),
                                           FakeResponse(items_body('second'))])
    result = client.playlist_get('1234', pagination_limit=1)
    assert [call['params']['pageToken'] for call in session.calls[1:]] == [None, 'page-2']
    assert all(call['params']['maxResults'] == 1 for call in session.calls[1:])
    assert [item.title for item in result.items] == ['title first', 'title second']
    assert result.collection_name == 'Example Playlist'


def test_youtube_playlist_not_found(mocker):
    client, _ = make_client(mocker, [FakeResponse({'items': []})])
    with pytest.raises(YoutubeApiError) as exc:
        client.playlist_get('missing')
    assert 'missing not found' in str(exc.value)


def test_youtube_http_error_carries_googles_message(mocker):
    body = {'error': {'code': 403, 'message': 'The request cannot be completed because you have exceeded your quota.'}}
    client, _ = make_client(mocker, [FakeResponse(body, status_code=403, reason='Forbidden')])
    with pytest.raises(YoutubeApiError) as exc:
        client.playlist_get('1234')
    assert '403' in str(exc.value)
    assert 'exceeded your quota' in str(exc.value)


@pytest.mark.parametrize('body', [None, {}, {'error': 'flat string'}, {'error': {}}])
def test_youtube_http_error_without_googles_envelope_uses_reason(mocker, body):
    client, _ = make_client(mocker, [FakeResponse(body, status_code=502, reason='Bad Gateway')])
    with pytest.raises(YoutubeApiError) as exc:
        client.playlist_get('1234')
    assert '502: Bad Gateway' in str(exc.value)


def test_youtube_http_error_with_non_json_body_and_no_reason(mocker):
    client, _ = make_client(mocker, [FakeResponse(status_code=500, reason='', not_json=True)])
    with pytest.raises(YoutubeApiError) as exc:
        client.playlist_get('1234')
    assert '500: no detail' in str(exc.value)


def test_youtube_transport_error_does_not_leak_exception_text(mocker):
    '''The requests exception text embeds the URL, so only its type is kept.'''
    client, _ = make_client(mocker, [requests.ConnectionError('GET /youtube/v3/playlists?key=secret-key failed')])
    with pytest.raises(YoutubeApiError) as exc:
        client.playlist_get('1234')
    assert 'ConnectionError' in str(exc.value)
    assert 'secret-key' not in str(exc.value)
    assert isinstance(exc.value.__cause__, requests.ConnectionError)


def test_youtube_ok_response_that_is_not_json(mocker):
    client, _ = make_client(mocker, [FakeResponse(not_json=True)])
    with pytest.raises(YoutubeApiError) as exc:
        client.playlist_get('1234')
    assert 'not JSON' in str(exc.value)


@pytest.mark.parametrize('playlist, page', [
    ({'unexpected': True}, None),
    (playlist_body(), {'unexpected': True}),
    (playlist_body(), {'items': [{'snippet': {'title': 'no resource id'}}]}),
    ([], None),
])
def test_youtube_unexpected_response_shape_is_api_error(mocker, playlist, page):
    responses = [FakeResponse(playlist)] + ([FakeResponse(page)] if page is not None else [])
    client, _ = make_client(mocker, responses)
    with pytest.raises(YoutubeApiError) as exc:
        client.playlist_get('1234')
    assert 'unexpected shape' in str(exc.value)
