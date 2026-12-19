'''
`extract` and `resolve_field` are pure over a discovery document, so they run against a small hand-written one.
`main` reads and writes the committed slice, which these tests point at a temp dir.
'''
import copy
import json

import pytest

from ci import _youtube_api_contract as contract

USED = {'things': {'list': {'parameters': ['part', 'id'], 'response': ['items[].snippet.title', 'nextPageToken']}}}

DISCOVERY = {
    'resources': {'things': {'methods': {'list': {
        'httpMethod': 'GET',
        'path': 'v3/things',
        'parameters': {
            'part': {'type': 'string', 'location': 'query', 'required': True, 'repeated': True,
                     'description': 'prose that must not matter'},
            'id': {'type': 'string', 'location': 'query'},
            'unused': {'type': 'string', 'location': 'query'},
        },
        'response': {'$ref': 'ThingListResponse'},
    }}}},
    'schemas': {
        'ThingListResponse': {'properties': {
            'items': {'type': 'array', 'items': {'$ref': 'Thing'}},
            'nextPageToken': {'type': 'string', 'description': 'prose'},
            'other': {'type': 'string'},
        }},
        'Thing': {'properties': {'snippet': {'$ref': 'ThingSnippet'}}},
        'ThingSnippet': {'properties': {'title': {'type': 'string', 'description': 'prose'}}},
        'Alias': {'$ref': 'Thing'},
    },
}


def test_extract_keeps_only_what_is_used_and_no_prose():
    assert contract.extract(DISCOVERY, USED) == {'things.list': {
        'httpMethod': 'GET',
        'path': 'v3/things',
        'parameters': {'id': {'type': 'string', 'location': 'query'},
                       'part': {'type': 'string', 'location': 'query', 'required': True, 'repeated': True}},
        'response': {'items[].snippet.title': {'type': 'string'}, 'nextPageToken': {'type': 'string'}},
    }}


def test_extract_flags_a_removed_method():
    gone = {'resources': {}, 'schemas': {}}
    assert contract.extract(gone, USED) == {'things.list': {'method': contract.MISSING}}


def test_extract_flags_a_removed_parameter_and_field():
    changed = copy.deepcopy(DISCOVERY)
    del changed['resources']['things']['methods']['list']['parameters']['id']
    del changed['schemas']['ThingSnippet']['properties']['title']
    result = contract.extract(changed, USED)['things.list']
    assert result['parameters']['id'] == {'type': contract.MISSING}
    assert result['response']['items[].snippet.title'] == {'type': contract.MISSING}


def test_extract_flags_a_method_with_no_response():
    changed = copy.deepcopy(DISCOVERY)
    del changed['resources']['things']['methods']['list']['response']
    result = contract.extract(changed, USED)['things.list']
    assert result['response'] == {'items[].snippet.title': {'type': contract.MISSING},
                                  'nextPageToken': {'type': contract.MISSING}}


def test_extract_defaults_to_the_real_used_list():
    discovery = {'resources': {}, 'schemas': {}}
    assert set(contract.extract(discovery)) == {'playlists.list', 'playlistItems.list'}


def test_a_field_that_stopped_being_an_array_is_missing():
    changed = copy.deepcopy(DISCOVERY)
    changed['schemas']['ThingListResponse']['properties']['items'] = {'type': 'string'}
    assert contract.resolve_field(changed['schemas'], 'ThingListResponse', 'items[].snippet.title') == {
        'type': contract.MISSING}


def test_an_array_without_items_is_missing():
    changed = copy.deepcopy(DISCOVERY)
    changed['schemas']['ThingListResponse']['properties']['items'] = {'type': 'array'}
    assert contract.resolve_field(changed['schemas'], 'ThingListResponse', 'items[].snippet.title') == {
        'type': contract.MISSING}


def test_a_type_change_shows_in_the_slice():
    changed = copy.deepcopy(DISCOVERY)
    changed['schemas']['ThingSnippet']['properties']['title']['type'] = 'integer'
    assert contract.resolve_field(changed['schemas'], 'ThingListResponse', 'items[].snippet.title') == {
        'type': 'integer'}


def test_refs_are_followed_through_a_chain():
    assert contract.resolve_field(DISCOVERY['schemas'], 'Alias', 'snippet.title') == {'type': 'string'}


def test_dump_is_sorted_and_newline_terminated():
    text = contract.dump({'b': 1, 'a': 2})
    assert text == '{\n  "a": 2,\n  "b": 1\n}\n'


def test_diff_is_empty_when_equal_and_names_the_change_otherwise():
    assert contract.diff('a\n', 'a\n') == ''
    assert '-a' in contract.diff('a\n', 'b\n')
    assert '+b' in contract.diff('a\n', 'b\n')


@pytest.fixture(name='slice_file')
def fixture_slice_file(tmp_path, monkeypatch):
    '''Point the committed slice at a temp dir and give the script a discovery file; return both paths.'''
    (tmp_path / 'ci').mkdir()
    committed = tmp_path / 'ci' / 'youtube-api-contract.json'
    monkeypatch.setattr(contract, 'REPO_ROOT', tmp_path)
    monkeypatch.setattr(contract, 'CONTRACT_FILE', committed)
    monkeypatch.setattr(contract, 'USED', USED)
    source = tmp_path / 'discovery.json'
    source.write_text(json.dumps(DISCOVERY))
    return committed, source


def test_main_update_then_check_passes(slice_file, capsys):  # pylint: disable=redefined-outer-name
    committed, source = slice_file
    assert contract.main(['--update', '--source', str(source)]) == 0
    assert json.loads(committed.read_text())['things.list']['path'] == 'v3/things'
    assert contract.main(['--source', str(source)]) == 0
    assert 'unchanged' in capsys.readouterr().out


def test_main_check_fails_with_a_diff_when_the_api_moved(slice_file, capsys):  # pylint: disable=redefined-outer-name
    committed, source = slice_file
    contract.main(['--update', '--source', str(source)])
    moved = copy.deepcopy(DISCOVERY)
    moved['schemas']['ThingSnippet']['properties']['title']['type'] = 'integer'
    source.write_text(json.dumps(moved))
    before = committed.read_text()
    assert contract.main(['--source', str(source)]) == 1
    captured = capsys.readouterr()
    assert '+        "type": "integer"' in captured.out
    assert '--update' in captured.err
    assert committed.read_text() == before


def test_main_check_fails_when_nothing_is_committed(slice_file):  # pylint: disable=redefined-outer-name
    _, source = slice_file
    assert contract.main(['--source', str(source)]) == 1


def test_main_fetches_when_no_source_is_given(slice_file, monkeypatch):  # pylint: disable=redefined-outer-name
    committed, source = slice_file
    contract.main(['--update', '--source', str(source)])
    monkeypatch.setattr(contract, 'fetch_discovery', lambda: DISCOVERY)
    assert contract.main([]) == 0
    assert committed.exists()


def test_fetch_discovery_refuses_plain_http():
    with pytest.raises(ValueError, match='non-https'):
        contract.fetch_discovery('http://example.com/x')


def test_fetch_discovery_decodes_the_response(monkeypatch):
    class Response:
        '''Context-manager stand-in for the urlopen result.'''
        def __enter__(self):
            return self
        def __exit__(self, *exc):
            return False
        def read(self):
            return b'{"a": 1}'
    seen = {}
    def fake_urlopen(url, timeout):
        seen['url'], seen['timeout'] = url, timeout
        return Response()
    monkeypatch.setattr(contract.urllib.request, 'urlopen', fake_urlopen)
    assert contract.fetch_discovery() == {'a': 1}
    assert seen == {'url': contract.DISCOVERY_URL, 'timeout': contract.FETCH_TIMEOUT}
