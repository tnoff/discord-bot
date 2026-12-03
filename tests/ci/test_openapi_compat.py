'''
The API breaking-change guard: what it calls breaking, what it lets through, and that it builds the
base from a real checkout of the base ref.

The comparison is exercised on small hand-written documents, one rule at a time, so each rule is
pinned to the sentence in ci/_openapi_compat.py's docstring that promises it. The worktree is a real
scratch git repo, because `git worktree add` of a depth-1 fetched ref is the whole reason no shared
workflow has to change, and a mock cannot prove that.
'''
import json
import subprocess

import pytest

import ci._git_diff as git_diff
import ci._openapi_compat as compat
from ci._scratch_repo import commit, head_sha, init_scratch_repo


def _document(paths=None, schemas=None) -> dict:
    document = {'openapi': '3.1.0', 'info': {'title': 't', 'version': 'v1'}, 'paths': paths or {}}
    if schemas:
        document['components'] = {'schemas': schemas}
    return document


def _object(properties: dict, required=()) -> dict:
    return {'type': 'object', 'properties': properties, 'required': list(required)}


def _operation(body=None, reply=None, parameters=None, status='200') -> dict:
    operation = {'responses': {status: {'description': 'ok'}}}
    if parameters:
        operation['parameters'] = parameters
    if body is not None:
        operation['requestBody'] = {'required': True, 'content': {'application/json': {'schema': body}}}
    if reply is not None:
        operation['responses'][status]['content'] = {'application/json': {'schema': reply}}
    return operation


def _one(operation: dict, path='/v1/thing', method='post', schemas=None) -> dict:
    return _document({path: {method: operation}}, schemas)


def _problems(base: dict, head: dict, retired=frozenset()) -> list:
    return compat.document_problems(base, head, retired)


STRING, INTEGER = {'type': 'string'}, {'type': 'integer'}


def test_an_unchanged_document_has_no_problems():
    document = _one(_operation(body=_object({'a': STRING}, ['a']), reply=_object({'b': INTEGER}, ['b'])))
    assert _problems(document, document) == []


def test_a_new_operation_and_a_new_response_field_are_fine():
    base = _one(_operation(reply=_object({'b': INTEGER}, ['b'])))
    head = _document({'/v1/thing': {'post': _operation(reply=_object({'b': INTEGER, 'c': STRING}, ['b', 'c']))},
                      '/v1/other': {'get': _operation()}})
    assert _problems(base, head) == []


def test_a_removed_operation_is_breaking():
    base = _document({'/v1/thing': {'post': _operation(), 'get': _operation()}})
    head = _document({'/v1/thing': {'post': _operation()}})
    assert _problems(base, head) == ['GET /v1/thing: removed']


def test_a_removed_path_is_breaking_unless_its_major_is_retired():
    base = _document({'/v1/thing': {'get': _operation()}, '/v2/thing': {'get': _operation()}})
    head = _document({})
    assert len(_problems(base, head)) == 2
    assert _problems(base, head, frozenset({1})) == ['GET /v2/thing: removed']


def test_a_path_with_no_major_is_never_exempt():
    base = _document({'/health': {'get': _operation()}})
    assert _problems(base, _document({}), frozenset({1})) == ['GET /health: removed']


def test_a_removed_response_status_is_breaking():
    base = _one(_operation(), method='get')
    base['paths']['/v1/thing']['get']['responses']['404'] = {'description': 'missing'}
    assert _problems(base, _one(_operation(), method='get')) == ['GET /v1/thing 404 response: removed']


def test_a_response_body_that_disappears_is_breaking():
    assert _problems(_one(_operation(reply=_object({}))), _one(_operation())) == \
        ['POST /v1/thing 200 response: body removed']


def test_a_new_required_request_field_is_breaking():
    base = _one(_operation(body=_object({'a': STRING}, ['a'])))
    head = _one(_operation(body=_object({'a': STRING, 'b': STRING}, ['a', 'b'])))
    assert _problems(base, head) == ['POST /v1/thing request.b: now required']


def test_a_new_optional_request_field_is_fine():
    base = _one(_operation(body=_object({'a': STRING}, ['a'])))
    head = _one(_operation(body=_object({'a': STRING, 'b': STRING}, ['a'])))
    assert _problems(base, head) == []


def test_a_removed_or_retyped_request_field_is_breaking():
    base = _one(_operation(body=_object({'a': STRING, 'b': STRING})))
    assert _problems(base, _one(_operation(body=_object({'a': INTEGER, 'b': STRING})))) == \
        ["POST /v1/thing request.a: type 'string' became 'integer'"]
    assert _problems(base, _one(_operation(body=_object({'a': STRING})))) == \
        ['POST /v1/thing request.b: field removed']


def test_a_request_body_that_appears_required_or_disappears_is_breaking():
    assert _problems(_one(_operation()), _one(_operation(body=_object({})))) == \
        ['POST /v1/thing request body: new and required']
    assert _problems(_one(_operation(body=_object({}))), _one(_operation())) == \
        ['POST /v1/thing request body: removed']


def test_an_optional_new_request_body_is_fine():
    head = _one(_operation(body=_object({})))
    head['paths']['/v1/thing']['post']['requestBody']['required'] = False
    assert _problems(_one(_operation()), head) == []


def test_a_response_field_that_goes_missing_or_changes_type_is_breaking():
    base = _one(_operation(reply=_object({'a': STRING, 'b': STRING}, ['a'])))
    assert _problems(base, _one(_operation(reply=_object({'a': STRING}, ['a'])))) == \
        ['POST /v1/thing 200 response.b: field removed']
    assert _problems(base, _one(_operation(reply=_object({'a': INTEGER, 'b': STRING}, ['a'])))) == \
        ["POST /v1/thing 200 response.a: type 'string' became 'integer'"]


def test_a_response_field_that_stops_being_always_present_is_breaking():
    base = _one(_operation(reply=_object({'a': STRING}, ['a'])))
    head = _one(_operation(reply=_object({'a': STRING}, [])))
    assert _problems(base, head) == ['POST /v1/thing 200 response.a: no longer always present']


def test_enum_values_may_only_grow_in_a_request_and_shrink_in_a_response():
    two, three = {'type': 'string', 'enum': ['a', 'b']}, {'type': 'string', 'enum': ['a', 'b', 'c']}
    assert _problems(_one(_operation(body=two)), _one(_operation(body=three))) == []
    assert _problems(_one(_operation(body=three)), _one(_operation(body=two))) == \
        ["POST /v1/thing request: enum value 'c' no longer accepted"]
    assert _problems(_one(_operation(reply=three)), _one(_operation(reply=two))) == []
    assert _problems(_one(_operation(reply=two)), _one(_operation(reply=three))) == \
        ["POST /v1/thing 200 response: enum value 'c' added"]


def test_a_union_may_grow_in_a_request_and_shrink_in_a_response():
    one = {'anyOf': [STRING]}
    two = {'anyOf': [STRING, INTEGER]}
    assert _problems(_one(_operation(body=one)), _one(_operation(body=two))) == []
    assert _problems(_one(_operation(body=two)), _one(_operation(body=one))) == \
        ['POST /v1/thing request: a integer alternative is no longer accepted']
    assert _problems(_one(_operation(reply=two)), _one(_operation(reply=one))) == []
    assert _problems(_one(_operation(reply=one)), _one(_operation(reply=two))) == \
        ['POST /v1/thing 200 response: a integer alternative was added']


def test_a_field_that_becomes_nullable_is_a_union_change():
    assert _problems(_one(_operation(body=_object({'a': STRING}))),
                     _one(_operation(body=_object({'a': {'anyOf': [STRING, {'type': 'null'}]}})))) == []
    assert _problems(_one(_operation(reply=_object({'a': STRING}))),
                     _one(_operation(reply=_object({'a': {'anyOf': [STRING, {'type': 'null'}]}})))) == \
        ['POST /v1/thing 200 response.a: a null alternative was added']


def test_models_are_followed_through_refs_and_arrays_and_maps():
    ref = {'$ref': '#/components/schemas/Item'}
    base = _one(_operation(body={'type': 'array', 'items': ref}),
                schemas={'Item': _object({'name': STRING})})
    retyped = _one(_operation(body={'type': 'array', 'items': ref}),
                   schemas={'Item': _object({'name': INTEGER})})
    assert _problems(base, retyped) == ["POST /v1/thing request[].name: type 'string' became 'integer'"]
    mapping = {'type': 'object', 'additionalProperties': ref}
    assert _problems(_one(_operation(reply=mapping), schemas={'Item': _object({'n': STRING})}),
                     _one(_operation(reply=mapping), schemas={'Item': _object({})})) == \
        ['POST /v1/thing 200 response{}.n: field removed']


def test_a_model_that_contains_itself_terminates():
    tree = _object({'child': {'$ref': '#/components/schemas/Tree'}, 'name': STRING})
    document = _one(_operation(reply={'$ref': '#/components/schemas/Tree'}), schemas={'Tree': tree})
    assert _problems(document, document) == []


def test_parameters():
    path = {'name': 'id', 'in': 'path', 'required': True, 'schema': STRING}
    flag = {'name': 'flag', 'in': 'query', 'required': False, 'schema': STRING}
    base = _one(_operation(parameters=[path, flag]), method='get')
    assert _problems(base, _one(_operation(parameters=[path]), method='get')) == \
        ["GET /v1/thing query parameter 'flag': removed"]
    assert _problems(base, _one(_operation(parameters=[path, {**flag, 'required': True}]), method='get')) == \
        ["GET /v1/thing query parameter 'flag': now required"]
    assert _problems(base, _one(_operation(parameters=[path, {**flag, 'schema': INTEGER}]), method='get')) == \
        ["GET /v1/thing query parameter 'flag': type 'string' became 'integer'"]
    extra = {'name': 'other', 'in': 'query', 'required': True, 'schema': STRING}
    assert _problems(base, _one(_operation(parameters=[path, flag, extra]), method='get')) == \
        ["GET /v1/thing query parameter 'other': new and required"]
    assert _problems(base, _one(_operation(parameters=[path, flag, {**extra, 'required': False}]),
                                method='get')) == []


def _measured(documents: dict, retired=None, pods=None) -> dict:
    return {'documents': documents, 'pods': pods or {name: 'discord_broker' for name in documents},
            'retired': retired or {}}


def test_compare_names_the_document_and_reads_the_retired_majors_from_the_head():
    base = _measured({'broker': _document({'/v1/a': {'get': _operation()}}), 'gone': _document()})
    head = _measured({'broker': _document({})}, retired={'discord_broker': [1]})
    assert compat.compare(base, head) == ['gone: the whole document is gone']
    assert compat.compare(base, _measured({'broker': _document({})}, retired={})) == [
        'broker: GET /v1/a: removed', 'gone: the whole document is gone']


def test_compare_finds_the_pod_of_a_document_the_head_no_longer_lists():
    base = _measured({'broker': _document({'/v1/a': {'get': _operation()}})})
    head = _measured({'broker': _document({})}, pods={}, retired={'discord_broker': [1]})
    assert compat.compare(base, head) == []


@pytest.fixture(name='repo')
def fixture_repo(tmp_path, monkeypatch):
    init_scratch_repo(tmp_path, monkeypatch)
    monkeypatch.setattr(compat, 'REPO_ROOT', tmp_path)
    (tmp_path / 'marker').write_text('base\n', encoding='utf-8')
    commit(tmp_path, 'base')
    return tmp_path


def test_the_base_is_a_real_checkout_of_the_ref_and_is_removed_afterwards(repo):
    base = head_sha(repo)
    (repo / 'marker').write_text('head\n', encoding='utf-8')
    commit(repo, 'head')
    with compat.checked_out(base) as tree:
        assert (tree / 'marker').read_text(encoding='utf-8') == 'base\n'
        assert tree.exists()
    assert not tree.exists()
    assert str(tree) not in git_diff.git_output('worktree', 'list', cwd=repo).stdout


def test_a_pull_requests_base_branch_is_fetched_at_depth_one(repo, tmp_path_factory, monkeypatch):
    origin = tmp_path_factory.mktemp('origin')
    git_diff.git_output('clone', '-q', str(repo), str(origin / 'clone'))
    clone = origin / 'clone'
    git_diff.git_output('remote', 'set-url', 'origin', str(repo), cwd=clone)
    expected = head_sha(repo)
    monkeypatch.setattr(compat, 'REPO_ROOT', clone)
    monkeypatch.setattr(git_diff, 'REPO_ROOT', clone)
    assert compat.resolve_base(None, {'GITHUB_BASE_REF': 'main'}) == expected
    assert compat.resolve_base('origin/main', {'GITHUB_BASE_REF': 'main'}) == 'origin/main'
    assert compat.resolve_base(None, {}) is None


def _fake_measure(base_documents, head_documents, calls=None):
    def measure(cwd, python=None):  # pylint: disable=unused-argument
        if calls is not None:
            calls.append(cwd)
        return head_documents if cwd == compat.REPO_ROOT else base_documents
    return measure


def test_main_passes_when_nothing_breaks(repo, capsys):
    document = _measured({'broker': _document({'/v1/a': {'get': _operation()}})})
    assert compat.main(['--base', head_sha(repo)], {}, _fake_measure(document, document)) == 0
    assert 'no breaking change' in capsys.readouterr().err


def test_main_lists_every_breaking_change_and_how_to_resolve_it(repo, capsys):
    base = _measured({'broker': _document({'/v1/a': {'get': _operation()}})})
    head = _measured({'broker': _document({})})
    assert compat.main(['--base', head_sha(repo)], {}, _fake_measure(base, head)) == 1
    err = capsys.readouterr().err
    assert 'broker: GET /v1/a: removed' in err
    assert 'RETIRED_MAJORS' in err and '/v(N+1)' in err


def test_main_measures_the_base_in_its_own_checkout(repo):
    calls = []
    document = _measured({})
    compat.main(['--base', head_sha(repo)], {}, _fake_measure(document, document, calls))
    assert calls[0] == repo and calls[1] != repo


def test_main_fails_when_this_checkout_cannot_build_its_documents(repo, capsys):
    def measure(cwd, python=None):  # pylint: disable=unused-argument
        raise subprocess.CalledProcessError(1, 'python', stderr='Traceback\nKeyError: no spec for [...]')
    assert compat.main(['--base', head_sha(repo)], {}, measure) == 2
    assert 'KeyError: no spec' in capsys.readouterr().err


def test_main_passes_with_a_note_when_the_base_cannot_build_documents(repo, capsys):
    def measure(cwd, python=None):  # pylint: disable=unused-argument
        if cwd == compat.REPO_ROOT:
            return _measured({})
        raise subprocess.CalledProcessError(1, 'python', stderr='ModuleNotFoundError: tests.routes._openapi')
    assert compat.main(['--base', head_sha(repo)], {}, measure) == 0
    assert 'cannot build the OpenAPI documents' in capsys.readouterr().err


@pytest.mark.usefixtures('repo')
def test_main_has_nothing_to_compare_outside_a_pull_request(capsys):
    assert compat.main([], {}, _fake_measure({}, {})) == 0
    assert 'nothing to compare' in capsys.readouterr().err


def test_the_probe_prints_what_compare_reads():
    '''The real probe against the real tree, so a rename in the generator breaks here and not in CI.'''
    result = compat.measure(compat.REPO_ROOT)
    assert set(result) == {'documents', 'pods', 'retired'}
    assert set(result['documents']) == set(result['pods'])
    assert compat.compare(result, result) == []
    json.dumps(result)
