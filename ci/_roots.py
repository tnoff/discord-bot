'''
The import roots this repo has: `discord_core` and one per pod.

WHY THIS FILE EXISTS AT ALL
---------------------------
A path-keyed reader that does not recognise a root contributes NO images for
it, so a moved file builds nothing -- silently. That is the under-build
criterion 3 exists to prevent, arriving through the front door rather than the
back. Every such reader asks here instead of spelling a package name out.

It imports nothing but `pathlib`. `_affected_images` runs in ci.yml's `changes`
job, which has no installed package and no dependencies, and must not import
`_image_deps` (which shells out to a real interpreter per entrypoint). A table
both can read has to cost nothing to import.

HISTORY, FOR WHEN A COMMENT ELSEWHERE MENTIONS IT
-------------------------------------------------
Criterion 7 kept one root, `discord_bot`, with `core/`, `seams/` and `services/` nested inside it. Criterion 8
hoisted each folder to its own top-level package so each could be published on its own, then folded the
seams back into `discord_core`. `discord_bot/` has not existed on disk since #997, and the helpers here that
read its spelling were removed once nothing used them.
'''
from pathlib import Path

#: The two kinds of home a module can have. `core` is the shared package; a `service` is one pod.
CORE_DIR = 'core'
SERVICES_DIR = 'services'

CORE_ROOT = 'discord_core'

#: Service folder -> distribution import root. `bot` becomes `discord_gateway`:
#: the pod is the Discord gateway connection, the whole cog surface and the HTTP
#: client hub that fans out to the other five. Renaming the PACKAGE is internal.
#: The IMAGE and the console script were renamed from `discord-bot` to
#: `discord-gateway` afterwards, which meant a new OCI repo path, new docker-apps
#: manifests and a cutover.
SERVICE_ROOTS = {
    'gateway': 'discord_gateway',
    'broker': 'discord_broker',
    'db': 'discord_db',
    'dispatcher': 'discord_dispatcher',
    'downloader': 'discord_downloader',
    'search': 'discord_search',
    'commands': 'discord_commands',
}

#: Every legal top-level import root.
#:
#: Checked for EQUALITY against the packages actually on disk, the same idiom as
#: ALL_IMAGES and IMAGE_IMPORTS. That equality is what keeps the silent under-build
#: shut: a root that appears in the tree without being declared here is not
#: recognised by `module_for`, so files under it would contribute no images --
#: and the test fails instead.
ROOTS = frozenset({CORE_ROOT, *SERVICE_ROOTS.values()})

#: Root -> the (kind, name) home it stands for.
_HOMES = {
    CORE_ROOT: (CORE_DIR, None),
    **{root: (SERVICES_DIR, name) for name, root in SERVICE_ROOTS.items()},
}

#: Prefixes for matching a module name. Trailing dots, so a BARE root is not
#: matched -- callers that want the root itself say so.
MODULE_PREFIXES = tuple(sorted(root + '.' for root in ROOTS))


def home_of(module: str) -> tuple | None:
    '''The folder a module lives in -- `('core', None)`, `('services', 'gateway')`.

    Read from the dotted path, so this stays a fact about the tree rather than
    about the closure, which is what lets the two be compared. None for a module
    outside a declared root.
    '''
    return _HOMES.get(module.split('.')[0])


def root_of(path: str) -> str | None:
    '''The declared import root a repo-relative path sits under, or None.'''
    root = path.split('/')[0]
    return root if root in ROOTS and root != path else None


def folder_of(module: str) -> str | None:
    '''The on-disk folder a module lives in: `discord_core.utils.otel` -> `discord_core`.

    Diagnostics name the folder a reader would actually go looking in.
    '''
    return module.split('.')[0] if home_of(module) is not None else None


def package_dirs(repo_root: Path) -> list:
    """Every declared import root that actually exists, as a directory.

    The suite is full of scans written as `REPO_ROOT / 'discord_core'` -- the
    orphan guard, the client-validation scan, the metric-ownership scan. Each
    one is a path-keyed reader that nobody thinks of as one, and adding a root
    makes them cover strictly less without failing.

    Scans go through here so a new root is covered the moment it exists, rather
    than the next time somebody remembers these exist.
    """
    return [repo_root / root for root in sorted(ROOTS)
            if (repo_root / root / '__init__.py').is_file()]


#: The name every package's own test tree is nested under.
#: `discord_core/tests/`, `discord_gateway/tests/`, etc. are real,
#: `__init__.py`-bearing packages -- the same convention the old central
#: `tests/` used -- so a plain `rglob('*.py')` finds them as readily as any
#: production module. Callers here answer "what does this repo SHIP", and
#: test code is exactly what a Dockerfile's COPY line and each pyproject.toml's
#: `packages.find` exclude both already agree does not ship.
TESTS_DIR = 'tests'


def source_files(repo_root: Path) -> list:
    """Every first-party `.py` file that ships, across every root that exists.

    Excludes each root's own `tests/` subtree -- see `TESTS_DIR` -- so a test
    file does not have to be reachable from a real entrypoint the way a
    shipped module does. `test_the_declared_roots_are_exactly_the_packages_on_disk`
    and the Dockerfiles are the check that test code does NOT ship; this is
    the check that everything else does.
    """
    return sorted(path for directory in package_dirs(repo_root)
                  for path in directory.rglob('*.py')
                  if TESTS_DIR not in path.relative_to(directory).parts)


def dirs_for(repo_root: Path, kind: str, name: str | None = None) -> list:
    """Directories holding one home: `dirs_for(root, 'core')` is `discord_core/`.

    Rules keyed on a folder go through here for the same reason scans go through
    `package_dirs`: this project has twice shipped a rule that stopped matching
    the moment the thing it guards moved, and both times it passed rather than
    failed.
    """
    roots = {CORE_DIR: [CORE_ROOT], SERVICES_DIR: sorted(SERVICE_ROOTS.values())}.get(kind, [])
    if name is not None:
        roots = [SERVICE_ROOTS[name]] if kind == SERVICES_DIR and name in SERVICE_ROOTS else []
    return [repo_root / root for root in roots if (repo_root / root / '__init__.py').is_file()]


# discord_core modules that ship ahead of their consumers (#1030 Phase 2): reached by fewer than two images.
#
# Pods install discord_core from a released tag, so a pod cannot import a core module until that
# module has been released, and the release has to be merged first. The commands contract is the
# case: the commands pod serves it and the gateway forwards through it, and neither can import it in
# the change that adds it. Until the second consumer lands the module is reached by no image or by
# one, which `test_every_module_is_claimed_by_some_image`, `_affected_images` and the core-is-shared
# layout rule all treat as a violation (and rightly, for anything else).
#
# A listed module is exempt from all three. (A change to it builds no image: like all of core, it
# reaches an image only through a pod's pin.) test_ships_ahead_modules_are_not_yet_shared fails as soon as two images reach a listed
# module, which is the signal to delete it from this set: it is a queue of contracts waiting for a
# second consumer, not a place for anything to live.
#
# Queued today, all for #1356 (the search pod expands an input itself and queues each track): the input
# type, and the track queuer and player queue that moved out of the commands pod so the search pod shares
# them, and the HTTP queue-worker and download clients the search pod's track worker needs to reach the
# downloader. The commands and search pods adopt them when they pin the release that carries them, and each entry
# comes out of this set once two images reach it.
SHIPS_AHEAD_OF_CONSUMER = frozenset({
    'discord_core.types.search_input',
    'discord_core.utils.track_queuer',
    'discord_core.utils.player_queue',
    'discord_core.clients.http_queue_worker_client',
    'discord_core.clients.http_download_client',
})
