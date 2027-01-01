'''
The API version of each serving pod, and which pods still answer the old unversioned paths (#1297).

Every pod that serves HTTP to another pod has one integer major, and its routes live under
`/v<major>/`. The major moves only when the pod's contract breaks; core and pod releases carry
their own semver and are not this number.

**Keyed by package name** (`discord_broker`), not by seam. A pod can serve several seams
(the broker serves four registries, the search pod serves media search and the YouTube Music
queue worker), and a seam's route shape can be served by two pods, so the pod is the one thing
that has a single answer.

**Imported by `servers/base.py`**, so every serving pod loads it. It is plain data and two string
functions, with no seam knowledge, for the same reason `route.py` is: it should not change when
routes do. What changes it is a pod moving to a new major, or entering and leaving the migration.

THE MIGRATION, per #1297
------------------------
`PENDING_VERSIONING` is the pods whose routes have not moved under their prefix yet. The tests
require every pod NOT in it to serve only prefixed paths.

SEVERAL MAJORS AT ONCE
----------------------
`API_MAJOR` is the pod's current major: every route constant and every client is written against
it. `OLDER_MAJORS` lists the majors below it the pod still answers. A server registers each route
under all of them with one handler, so a client on the previous release keeps working while the
servers are rolled out first. A route that changed shape is the exception: it is declared a second
time at the older major, as its own `Route` with its own handler and models, and that explicit
route is registered instead of the alias. Retiring an old major is the reverse: move it from
`OLDER_MAJORS` to `RETIRED_MAJORS`, and drop its explicit routes.

`LEGACY_UNVERSIONED` is the pods that, while moving, also answer the old paths: a server registers
each prefixed route a second time without the prefix, so a client still on the previous release
keeps working while servers are deployed first. Each entry carries the core version by which it
must be gone, and tests/routes/test_api_versions.py fails once core reaches it.
'''
from discord_core.routes.route import UNVERSIONED

SERVING_PODS = (
    'discord_broker',
    'discord_commands',
    'discord_db',
    'discord_dispatcher',
    'discord_downloader',
    'discord_search',
)

#: The current major of each serving pod's API. The db pod is on its second: v2 drops the four markov routes
#: only the markov loop called (#1358), which now runs in the db pod against its local client. So are the
#: broker (v2 drops the three result-poll routes), the downloader (drops GET /downloads/status) and the
#: search pod (drops GET /search/ytmusic/status), none of which anything calls any more (#1396). The search
#: pod is on its third: v3 drops POST /search/spotify and /search/youtube, which no client called (#1254), and /v2 is retired with them. v4 drops POST /search/ytmusic, which nothing
#: calls either, and /v3 is retired with it. The db pod is on its third: v3 drops the six `video_cache` catalog
#: routes, since the broker finds a cached song by its manifest now (#1571), and /v2 is retired with them. The broker
#: is on its third: v3 drops the checkout, release and remove request routes and the cache cleanup and count routes,
#: which nothing calls, and /v2 is retired with them (#1254). The db pod is on its fourth: v4 requires `guild_id` on the
#: ten playlist routes keyed by a row id, so a sharded db can find the shard (#1431).
API_MAJOR: dict[str, int] = {pod: 1 for pod in SERVING_PODS} | {
    'discord_db': 4, 'discord_broker': 3, 'discord_downloader': 2, 'discord_search': 4}

#: Pods whose routes are still unversioned.
PENDING_VERSIONING: frozenset[str] = frozenset()

#: Majors below `API_MAJOR` that a pod still serves beside it, oldest first. None now: the db pod's /v1 and
#: the broker's, downloader's and search pod's were retired once no client called them. A pod that breaks its
#: contract bumps `API_MAJOR` and lists the major it leaves here; clients move to the new one and the old one
#: is then retired (below).
#: The db pod answers /v3 beside /v4 until no client is left on it: v4 makes `guild_id` required on the ten playlist
#: routes keyed by a row id, which /v3 still answers as its own routes (#1431).
OLDER_MAJORS: dict[str, tuple[int, ...]] = {'discord_db': (3,)}

#: Majors a pod no longer serves, which a PR may therefore remove from its documents. Breaking a
#: still-served major fails ci/_openapi_compat.py; the way through is a new major beside the old
#: one, and then listing the old one here when it is time to drop it.
RETIRED_MAJORS: dict[str, frozenset[int]] = {
    'discord_db': frozenset({1, 2}), 'discord_broker': frozenset({1, 2}), 'discord_downloader': frozenset({1}),
    'discord_search': frozenset({1, 2, 3})}

#: Versioned pods that still also answer the unversioned paths -> the core version
#: ("3.40.0") by which that must have ended. Empty since 3.38.0: every pod serves only `/v1`.
LEGACY_UNVERSIONED: dict[str, str] = {}


def served_majors(pod: str) -> tuple[int, ...]:
    '''Every major `pod` answers, oldest first; the last is its current one.'''
    return (*OLDER_MAJORS.get(pod, ()), API_MAJOR[pod])


def older_templates(pod: str, template: str) -> list[str]:
    '''`template` spelled under each older major `pod` still serves, or none.

    Only a template under the pod's CURRENT major has older spellings: that is the major every client
    and registry constant is written against. A route whose shape changed is declared a second time
    as its own constant at the older major, and that one is registered as itself.
    '''
    if pod not in OLDER_MAJORS:
        return []
    start = f'{prefix(pod)}/'
    if not template.startswith(start):
        return []
    return [f'/v{major}/{template[len(start):]}' for major in OLDER_MAJORS.get(pod, ())]


def prefix(pod: str) -> str:
    '''The path prefix of `pod`'s current API: `/v1`.'''
    return f'/v{API_MAJOR[pod]}'


def versioned(pod: str, path: str) -> str:
    '''`path` (leading slash, or empty) under `pod`'s prefix.'''
    return f'{prefix(pod)}{path}'


def legacy_template(pod: str, template: str) -> str | None:
    '''The unversioned spelling of `template`, or None if it is not under `pod`'s prefix.

    Only a template that really starts with `/v<major>/` has one: stripping blindly would turn a
    path that merely begins with the same letters into a different route.
    '''
    start = f'{prefix(pod)}/'
    if template.startswith(start):
        return template[len(start) - 1:]
    return None


def serves_legacy(pod: str) -> bool:
    '''True while `pod` still answers its unversioned paths.'''
    return pod in LEGACY_UNVERSIONED



def label(pod: str) -> str:
    '''How `pod`'s API is named in docs and metrics: `v1`, or `unversioned` while it has not moved.'''
    return UNVERSIONED if pod in PENDING_VERSIONING else prefix(pod).lstrip('/')
