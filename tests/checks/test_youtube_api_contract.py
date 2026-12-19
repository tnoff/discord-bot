'''
`ci/_youtube_api_contract.py` keeps a hand-written list (`USED`) of what the YouTube client sends and reads, and the
committed slice is built from it. Nothing else ties that list to the client, so this does: it reads `youtube.py`
and fails if the client sends a parameter the slice does not record, or the slice records one it no longer sends,
or a field name the slice walks is not a string the client indexes with.

It reads two repo files (the client and the slice), so it is on the always-run side of the test selection.
'''
import ast
import json

from ci import _youtube_api_contract as contract

CLIENT = contract.REPO_ROOT / 'discord_search' / 'utils' / 'integrations' / 'youtube.py'


def _client_calls():
    '''resource -> keyword names, for every `self._get('<resource>', kw=...)` in the client.'''
    calls = {}
    for node in ast.walk(ast.parse(CLIENT.read_text(encoding='utf-8'))):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == '_get'
                and isinstance(node.args[0], ast.Constant)):
            calls.setdefault(node.args[0].value, set()).update(kw.arg for kw in node.keywords)
    return calls


def test_the_slice_lists_the_parameters_the_client_sends():
    calls = _client_calls()
    assert set(calls) == set(contract.USED), 'the client calls a resource ci/_youtube_api_contract.py does not list'
    for resource, methods in contract.USED.items():
        assert set(methods['list']['parameters']) == calls[resource], resource


def test_the_slice_walks_only_names_the_client_indexes_with():
    indexed = {node.value for node in ast.walk(ast.parse(CLIENT.read_text(encoding='utf-8')))
               if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    for methods in contract.USED.values():
        for path in methods['list']['response']:
            for token in path.split('.'):
                assert token.removesuffix('[]') in indexed, f'{path}: the client never uses {token!r}'


def test_the_committed_slice_has_exactly_what_used_lists():
    committed = json.loads(contract.CONTRACT_FILE.read_text(encoding='utf-8'))
    expected = {f'{resource}.{method}': (sorted(wanted['parameters']), sorted(wanted['response']))
                for resource, methods in contract.USED.items() for method, wanted in methods.items()}
    assert {key: (sorted(value['parameters']), sorted(value['response'])) for key, value in committed.items()} == expected
