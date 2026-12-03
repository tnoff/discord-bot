'''
Fail a pull request that breaks a pod's API without moving it to a new major (#1297, phase 4).

A pod's URL carries one integer major (`/v1/...`, discord_core/routes/versions.py) that moves only
when the contract breaks. This is what makes "only when it breaks" true: it builds the OpenAPI
documents (tests/routes/_openapi.py, the same generator that writes docs/openapi/) from the PR's
own source AND from the base branch's source, and compares them. A change that a client built
against the base would trip over is a problem unless it ships as a new major beside the old one.

    python -m ci._openapi_compat                 # in CI: GITHUB_BASE_REF names the base branch
    python -m ci._openapi_compat --base origin/main

WHY THE SOURCE AND NOT THE COMMITTED DOCUMENTS
----------------------------------------------
docs/openapi/*.yaml is rendered by tests/ against the PINNED core, so a change to core's routes or
bodies reaches those files only in the pin-bump PR, after core has been released. Comparing the
files would catch a breaking change one release late. This builds both sides from source with the
checkout's own core on the path (the same arrangement as the topology probe in _seam_topology.py),
so the core PR itself fails.

WHAT COUNTS AS BREAKING
-----------------------
Compared per operation (method + path), and the direction matters, because a client sends requests
and reads responses:

  * an operation, or a documented response status, that disappears;
  * REQUEST (parameters and body): a parameter or field removed, retyped, newly required, or an
    enum value dropped. The server must keep accepting everything the old client sent;
  * RESPONSE: a field removed, retyped, no longer always present, or an enum value added. The
    server must keep answering with everything the old client reads. A NEW response field is fine.

Fields are compared after following `$ref`s, so a model nested three levels down is checked too.
The rules are deliberately conservative: a removed request field would be harmless to a server that
ignores unknown ones, but the document cannot say which kind it is, and the cost of a false alarm is
writing `v2` alongside, not an outage.

RETIRING A MAJOR
----------------
Paths under a major a pod has declared retired (`RETIRED_MAJORS` in versions.py) may disappear. That
is the one escape, and it lives in the repository so the PR that retires `/v1` says so in a place a
reviewer reads. Everything under any other major is held to the rules above.

HOW THE BASE IS BUILT
---------------------
`git worktree add` of the base ref, and the same probe run with that directory as the working
directory, so `import discord_core` resolves to the base's copy. In CI the base is fetched at depth
1, like ci/_run_tests.py does, so no shared workflow has to change. A base too old to have the
generator is not an error: there is nothing to compare against, and it says so and passes.
'''
import contextlib
import json
import os
import re
import subprocess  # nosec B404 - fixed argv, no shell
import sys
import tempfile
from pathlib import Path
from typing import Iterator, Optional

from ci._git_diff import REPO_ROOT, base_head_parser, git_output

_MAJOR = re.compile(r'^/v(\d+)(?:/|$)')

#: Built by the interpreter that imports the code being measured: every served surface's document,
#: the pod behind each document, and the majors each pod has retired (absent before they existed).
_PROBE = (
    'import json; '
    'from tests.routes import _openapi; '
    'from discord_core.routes import versions; '
    'print(json.dumps({"documents": _openapi.measure_all(), '
    '"pods": {name: image.replace("-", "_") for name, image in _openapi.providers().items()}, '
    '"retired": {pod: sorted(majors) for pod, majors in getattr(versions, "RETIRED_MAJORS", {}).items()}}))'
)


def measure(cwd: Path, python: str = sys.executable) -> dict:
    '''The documents, pods and retired majors of the code checked out at `cwd`.'''
    result = subprocess.run([python, '-c', _PROBE], cwd=cwd, capture_output=True,  # nosec B603
                            text=True, check=True)
    return json.loads(result.stdout.strip().splitlines()[-1])


@contextlib.contextmanager
def checked_out(ref: str) -> Iterator[Path]:
    '''A temporary worktree of `ref`, removed afterwards.'''
    with tempfile.TemporaryDirectory(prefix='openapi-base-') as scratch:
        path = Path(scratch) / 'base'
        git_output('worktree', 'add', '--detach', '--quiet', str(path), ref)
        try:
            yield path
        finally:
            git_output('worktree', 'remove', '--force', str(path), check=False)


def _flatten(schema, components: dict, seen: tuple = ()):
    '''`schema` with every `$ref` replaced by what it names, so two documents compare by shape.

    A model that contains itself is cut at the second visit: what it nests is already being compared
    one level up.
    '''
    if isinstance(schema, list):
        return [_flatten(item, components, seen) for item in schema]
    if not isinstance(schema, dict):
        return schema
    ref = schema.get('$ref')
    if ref:
        name = ref.rsplit('/', 1)[-1]
        if name in seen:
            return {'$cycle': name}
        return _flatten(components.get(name, {}), components, (*seen, name))
    return {key: _flatten(value, components, seen) for key, value in schema.items()}


def _variants(schema: dict) -> list:
    return schema.get('anyOf') or schema.get('oneOf') or []


def _shape_problems(base: dict, head: dict, side: str, where: str) -> list:
    '''Why `head` is not a safe replacement for `base` on the `request` or `response` side.'''
    if _variants(base) or _variants(head):
        return _union_problems(base, head, side, where)
    problems = []
    if base.get('type') != head.get('type'):
        return [f'{where}: type {base.get("type")!r} became {head.get("type")!r}']
    problems += _enum_problems(base, head, side, where)
    base_props = base.get('properties', {})
    head_props = head.get('properties', {})
    for name, base_prop in base_props.items():
        if name not in head_props:
            problems.append(f'{where}.{name}: field removed')
        else:
            problems += _shape_problems(base_prop, head_props[name], side, f'{where}.{name}')
    base_required, head_required = set(base.get('required', [])), set(head.get('required', []))
    if side == 'request':
        problems += [f'{where}.{name}: now required' for name in sorted(head_required - base_required)]
    else:
        problems += [f'{where}.{name}: no longer always present'
                     for name in sorted(base_required - head_required) if name in head_props]
    if isinstance(base.get('items'), dict) and isinstance(head.get('items'), dict):
        problems += _shape_problems(base['items'], head['items'], side, f'{where}[]')
    extra_base, extra_head = base.get('additionalProperties'), head.get('additionalProperties')
    if isinstance(extra_base, dict) and isinstance(extra_head, dict):
        problems += _shape_problems(extra_base, extra_head, side, f'{where}{{}}')
    return problems


def _enum_problems(base: dict, head: dict, side: str, where: str) -> list:
    base_values, head_values = base.get('enum'), head.get('enum')
    if base_values is None and head_values is None:
        return []
    if side == 'request':
        dropped = [value for value in (base_values or []) if head_values is not None and value not in head_values]
        return [f'{where}: enum value {value!r} no longer accepted' for value in dropped]
    added = [value for value in (head_values or []) if base_values is not None and value not in base_values]
    return [f'{where}: enum value {value!r} added' for value in added]


def _union_problems(base: dict, head: dict, side: str, where: str) -> list:
    '''A union may grow on the request side and may only shrink on the response side.'''
    base_variants, head_variants = _variants(base) or [base], _variants(head) or [head]
    # Every variant the old side offered must still be offered, request; every variant the new
    # side may answer with must already have been promised, response.
    required, offered = (base_variants, head_variants) if side == 'request' else (head_variants, base_variants)
    problems = []
    for variant in required:
        if not any(not _shape_problems(*((variant, other) if side == 'request' else (other, variant)),
                                       side, where) for other in offered):
            problems.append(f'{where}: a {variant.get("type", "variant")} alternative '
                            f'{"is no longer accepted" if side == "request" else "was added"}')
    return problems


def _parameter_problems(base: dict, head: dict, where: str) -> list:
    problems = []
    head_by_key = {(p['name'], p['in']): p for p in head}
    base_by_key = {(p['name'], p['in']): p for p in base}
    for key, parameter in base_by_key.items():
        label = f'{where} {parameter["in"]} parameter {key[0]!r}'
        if key not in head_by_key:
            problems.append(f'{label}: removed')
            continue
        other = head_by_key[key]
        if other.get('required') and not parameter.get('required'):
            problems.append(f'{label}: now required')
        problems += _shape_problems(parameter.get('schema', {}), other.get('schema', {}), 'request', label)
    for key, parameter in head_by_key.items():
        if key not in base_by_key and parameter.get('required'):
            problems.append(f'{where} {parameter["in"]} parameter {key[0]!r}: new and required')
    return problems


def _body(operation: dict, components: dict) -> Optional[dict]:
    content = operation.get('requestBody', {}).get('content', {}).get('application/json', {})
    return _flatten(content['schema'], components) if 'schema' in content else None


def _response_schema(response: dict, components: dict) -> Optional[dict]:
    content = response.get('content', {}).get('application/json', {})
    return _flatten(content['schema'], components) if 'schema' in content else None


def operation_problems(base: dict, head: dict, base_components: dict, head_components: dict, where: str) -> list:
    '''Every way `head`, one operation, would break a client written against `base`.'''
    problems = _parameter_problems(base.get('parameters', []), head.get('parameters', []), where)
    base_body, head_body = _body(base, base_components), _body(head, head_components)
    if base_body is not None and head_body is None:
        problems.append(f'{where} request body: removed')
    elif head_body is not None and base_body is None and head.get('requestBody', {}).get('required'):
        problems.append(f'{where} request body: new and required')
    elif base_body is not None:
        problems += _shape_problems(base_body, head_body, 'request', f'{where} request')
    for status, response in base.get('responses', {}).items():
        label = f'{where} {status} response'
        if status not in head.get('responses', {}):
            problems.append(f'{label}: removed')
            continue
        base_schema = _response_schema(response, base_components)
        head_schema = _response_schema(head['responses'][status], head_components)
        if base_schema is not None and head_schema is None:
            problems.append(f'{label}: body removed')
        elif base_schema is not None:
            problems += _shape_problems(base_schema, head_schema, 'response', label)
    return problems


def _major(path: str) -> Optional[int]:
    found = _MAJOR.match(path)
    return int(found.group(1)) if found else None


def document_problems(base: dict, head: dict, retired: frozenset = frozenset()) -> list:
    '''Breaking changes between two OpenAPI documents, ignoring paths under a `retired` major.'''
    base_components = base.get('components', {}).get('schemas', {})
    head_components = head.get('components', {}).get('schemas', {})
    problems = []
    for path, operations in base.get('paths', {}).items():
        if _major(path) in retired:
            continue
        for method, operation in operations.items():
            where = f'{method.upper()} {path}'
            other = head.get('paths', {}).get(path, {}).get(method)
            if other is None:
                problems.append(f'{where}: removed')
            else:
                problems += operation_problems(operation, other, base_components, head_components, where)
    return problems


def compare(base: dict, head: dict) -> list:
    '''Breaking changes from `base` to `head`, each as `<document>: <what>`; both are `measure()` results.'''
    problems = []
    for name, document in base['documents'].items():
        if name not in head['documents']:
            problems.append(f'{name}: the whole document is gone')
            continue
        pod = head['pods'].get(name, base['pods'].get(name))
        retired = frozenset(head['retired'].get(pod, []))
        problems += [f'{name}: {problem}'
                     for problem in document_problems(document, head['documents'][name], retired)]
    return problems


def resolve_base(base: Optional[str], environ=None) -> Optional[str]:
    '''The ref to compare against: `--base`, or the base branch of a pull request (fetched at depth 1).'''
    environ = os.environ if environ is None else environ
    if base:
        return base
    branch = environ.get('GITHUB_BASE_REF')
    if not branch:
        return None
    git_output('fetch', '--no-tags', '--depth=1', '--quiet', 'origin', branch)
    return git_output('rev-parse', 'FETCH_HEAD').stdout.strip()


def _last_lines(error: subprocess.CalledProcessError, count: int = 8) -> str:
    '''The tail of a failed probe's stderr: the exception, not the whole traceback.'''
    return '\n'.join((error.stderr or str(error)).strip().splitlines()[-count:])


def main(argv=None, environ=None, measure_fn=measure) -> int:
    '''Exit 1 with the list of breaking changes; 0 when there are none or nothing to compare against;
    2 when this checkout cannot build its own documents.'''
    parser = base_head_parser(__doc__, base_required=False,
                              base_help='compare against this ref instead of the PR\'s base branch')
    args = parser.parse_args(argv)
    ref = resolve_base(args.base, environ)
    if ref is None:
        print('openapi-compat: not a pull request and no --base, nothing to compare', file=sys.stderr)
        return 0
    try:
        head = measure_fn(REPO_ROOT)
    except subprocess.CalledProcessError as error:
        print(f'openapi-compat: this checkout cannot build the OpenAPI documents, so nothing can be compared:\n'
              f'{_last_lines(error)}', file=sys.stderr)
        return 2
    with checked_out(ref) as base_tree:
        try:
            base = measure_fn(base_tree)
        except subprocess.CalledProcessError as error:
            print(f'openapi-compat: {ref} cannot build the OpenAPI documents, nothing to compare '
                  f'({_last_lines(error, 1)})', file=sys.stderr)
            return 0
    problems = compare(base, head)
    if not problems:
        print(f'openapi-compat: no breaking change against {ref}', file=sys.stderr)
        return 0
    print(f'openapi-compat: {len(problems)} breaking change(s) against {ref}. A pod\'s `/vN` moves only when '
          'its contract breaks: serve the new shape under `/v(N+1)` beside the old one, or declare the '
          'old major in RETIRED_MAJORS (discord_core/routes/versions.py) to remove it.', file=sys.stderr)
    for problem in problems:
        print(f'  {problem}', file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main())
