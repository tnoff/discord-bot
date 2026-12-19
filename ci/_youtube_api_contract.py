'''
Check that the YouTube Data API still has the shape `discord_search/utils/integrations/youtube.py` relies on.

Google publishes a machine-readable description of the API (the discovery document). We call two methods,
`playlists.list` and `playlistItems.list`, send a handful of query parameters and read a handful of response
fields. This extracts exactly that slice into `ci/youtube-api-contract.json`, and compares the live document with
the committed slice:

    python3 -m ci._youtube_api_contract             # check: exit 0 if unchanged, else print the diff, exit 1
    python3 -m ci._youtube_api_contract --update    # rewrite the committed slice from the live document

ci.yml runs the check on the PR Renovate raises for a new revision date (`.github/youtube-api-revision.txt`). If
it passes, nothing we depend on moved and the PR can merge. If it fails, look at the diff, change the client if
the change calls for it, then `--update` in a normal PR and rebase Renovate's.

WHY A SLICE. The whole document is ~500 KB and changes whenever Google touches anything. Only the parameters we send
and the response fields we read are recorded, with their type, format, location, required and deprecated flags.
Descriptions are left out on purpose: Google rewords them without changing behavior.

WHAT IT CANNOT SEE. The discovery document is the contract, not the announcements. A deprecation notice, a quota
change or a behavior change that is only in Google's prose is invisible here: skim the revision history entries
between the two dates (https://developers.google.com/youtube/data/revision_history) when reviewing a bump.

USED below is the hand-kept list of what the client uses. tests/checks/test_youtube_api_contract.py fails if the
client sends a parameter, or reads a field, that is not listed.

Standard library only: the CI job has no installed package.
'''
import argparse
import difflib
import json
import sys
import urllib.request
from pathlib import Path
from typing import Optional

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACT_FILE = REPO_ROOT / 'ci' / 'youtube-api-contract.json'
DISCOVERY_URL = 'https://youtube.googleapis.com/$discovery/rest?version=v3'
FETCH_TIMEOUT = 30

#: resource -> method -> what the client sends and reads. A response path walks `properties`, and `name[]` steps
#: into an array's items.
USED = {
    'playlists': {
        'list': {
            'parameters': ['part', 'id'],
            'response': ['items[].snippet.title'],
        },
    },
    'playlistItems': {
        'list': {
            'parameters': ['part', 'playlistId', 'maxResults', 'pageToken'],
            'response': ['items[].snippet.title', 'items[].snippet.resourceId.videoId', 'nextPageToken'],
        },
    },
}

#: The flags of a parameter that change how a caller must use it.
PARAMETER_KEYS = ('type', 'format', 'location', 'required', 'repeated', 'enum', 'default', 'minimum', 'maximum',
                  'deprecated')
#: The flags of a response field that change how a caller must read it.
FIELD_KEYS = ('type', 'format', 'deprecated')
MISSING = 'MISSING'


def _pick(source: dict, keys: tuple) -> dict:
    '''The listed keys of `source` that it has.'''
    return {key: source[key] for key in keys if key in source}


def _deref(schemas: dict, schema: dict) -> dict:
    '''Follow a `$ref` to the named schema; anything else is returned as is.'''
    while '$ref' in schema:
        schema = schemas[schema['$ref']]
    return schema


def resolve_field(schemas: dict, root: str, path: str) -> dict:
    '''The slice of the field at `path` under the schema named `root`, or {'type': MISSING} if it is not there.'''
    schema = schemas[root]
    for token in path.split('.'):
        is_array = token.endswith('[]')
        name = token[:-2] if is_array else token
        properties = _deref(schemas, schema).get('properties', {})
        if name not in properties:
            return {'type': MISSING}
        schema = _deref(schemas, properties[name])
        if is_array:
            if schema.get('type') != 'array' or 'items' not in schema:
                return {'type': MISSING}
            schema = _deref(schemas, schema['items'])
    return _pick(schema, FIELD_KEYS)


def extract(discovery: dict, used: Optional[dict] = None) -> dict:
    '''The contract slice for everything in `used` (default USED), as plain JSON-ready data.'''
    used = USED if used is None else used
    schemas = discovery['schemas']
    contract = {}
    for resource, methods in used.items():
        for method, wanted in methods.items():
            found = discovery.get('resources', {}).get(resource, {}).get('methods', {}).get(method)
            key = f'{resource}.{method}'
            if found is None:
                contract[key] = {'method': MISSING}
                continue
            parameters = found.get('parameters', {})
            response = found.get('response', {}).get('$ref')
            contract[key] = {
                'httpMethod': found.get('httpMethod'),
                'path': found.get('path'),
                'parameters': {name: _pick(parameters[name], PARAMETER_KEYS) if name in parameters else {'type': MISSING}
                               for name in sorted(wanted['parameters'])},
                'response': {path: resolve_field(schemas, response, path) if response else {'type': MISSING}
                             for path in sorted(wanted['response'])},
            }
    return contract


def dump(contract: dict) -> str:
    '''The committed form: sorted keys, two-space indent, trailing newline.'''
    return json.dumps(contract, indent=2, sort_keys=True) + '\n'


def diff(committed: str, live: str) -> str:
    '''A unified diff of the committed slice against the live one; empty when they match.'''
    return ''.join(difflib.unified_diff(committed.splitlines(keepends=True), live.splitlines(keepends=True),
                                        'ci/youtube-api-contract.json (committed)', 'live discovery document'))


def fetch_discovery(url: str = DISCOVERY_URL) -> dict:
    '''Download and decode the discovery document.'''
    if not url.startswith('https://'):
        raise ValueError(f'refusing a non-https discovery url: {url}')
    with urllib.request.urlopen(url, timeout=FETCH_TIMEOUT) as response:  # nosec B310 - https only, checked above
        return json.loads(response.read().decode('utf-8'))


def main(argv=None) -> int:
    '''Check (default) or --update the committed slice against the discovery document.'''
    parser = argparse.ArgumentParser(description='Check the YouTube Data API slice this repo depends on.')
    parser.add_argument('--update', action='store_true', help='rewrite ci/youtube-api-contract.json from the live document')
    parser.add_argument('--source', help='read the discovery document from this file instead of Google')
    args = parser.parse_args(argv)
    if args.source:
        with open(args.source, encoding='utf-8') as handle:
            discovery = json.load(handle)
    else:
        discovery = fetch_discovery()
    live = dump(extract(discovery))
    if args.update:
        CONTRACT_FILE.write_text(live, encoding='utf-8')
        print(f'wrote {CONTRACT_FILE.relative_to(REPO_ROOT)}', file=sys.stderr)
        return 0
    committed = CONTRACT_FILE.read_text(encoding='utf-8') if CONTRACT_FILE.exists() else ''
    changes = diff(committed, live)
    if not changes:
        print('YouTube Data API: the endpoints and fields we use are unchanged.')
        return 0
    sys.stdout.write(changes)
    print('\nThe YouTube Data API changed under us. Read the diff, adjust discord_search if needed, then run\n'
          '`python3 -m ci._youtube_api_contract --update` and commit the result.', file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main())
