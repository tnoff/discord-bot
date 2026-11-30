'''
A package's own tests may use itself, the pinned `discord_core`, and the shared test infrastructure in
`testing/` (the fakes and helpers). They may not import another pod's production code.

Why it matters. `discord_core` is the independent, released artifact the pods depend on, so its tests may
not depend on a pod at all. And a pod's test tree that quietly imports a sibling pod is not testing the pod:
it is an integration test sitting in the wrong place, which makes the pod's tests depend on code that is not
its own, widens which PRs have to run them, and hides what the seam between the two actually is. The one
tree that is allowed to import several pods is the central `tests/`, and what belongs there is exactly the
tests that need more than one.

No package gets an exception: core's tests import no pod, and neither do any pod's. A test that needs two pods
lives in the central `tests/` (`tests/integration/`, one directory per seam).

What counts as an import: a real `import` / `from ... import`, and a dotted string naming a pod's module
(the target of a `patch(...)`), the same two things `ci/_affected_tests.py` follows, so the two cannot
disagree about what a test depends on.
'''
from ci._affected_tests import referenced_modules
from ci._git_diff import REPO_ROOT
from ci._roots import CORE_ROOT, SERVICE_ROOTS

PODS = frozenset(SERVICE_ROOTS.values())

#: The pods whose own tests still run another pod's production code through the shared `testing/` fakes, mapped
#: to the pods they reach. It may only shrink: a new entry or a wider set fails, and so does an entry that no
#: longer holds (delete it). Empty is the goal, and what every other package already is.
KNOWN_COUPLED_THROUGH_SHARED_TESTS = {
    'discord_gateway': frozenset({'discord_broker', 'discord_db', 'discord_downloader', 'discord_search'}),
    'discord_commands': frozenset({'discord_broker', 'discord_db', 'discord_downloader', 'discord_gateway',
                                   'discord_search'}),
}


def cross_pod_imports(repo_root=REPO_ROOT) -> dict:
    '''Every test file under a package's own tests/ that names another pod, mapped to the pods it names.'''
    found = {}
    for package in (CORE_ROOT, *sorted(PODS)):
        for path in sorted((repo_root / package / 'tests').rglob('*.py')):
            relative = path.relative_to(repo_root).as_posix()
            modules = referenced_modules(path.read_text(encoding='utf-8'), '.'.join(relative.split('/')[:-1]))
            others = ({module.split('.')[0] for module in modules} & PODS) - {package}
            if others:
                found[relative] = frozenset(others)
    return found


def test_no_package_test_imports_another_pod():
    '''A cross-pod import in a package's tests is a test in the wrong tree: put it in tests/integration/, or, if it
    only needs a model class or a patch target, reach it through the shared helpers (testing/db_helpers.py,
    testing/fakes/in_process_stack.py).'''
    found = cross_pod_imports()
    assert not found, f'package tests that import another pod: {found}'


def test_core_tests_import_no_pod():
    '''Said on its own because it is the one that points a dependency the wrong way: core is the artifact the pods
    depend on.'''
    found = {path: pods for path, pods in cross_pod_imports().items() if path.startswith(f'{CORE_ROOT}/')}
    assert not found, f'discord_core tests must not import a pod: {found}'


def _module_names(path, repo_root):
    relative = path.relative_to(repo_root).as_posix()
    return referenced_modules(path.read_text(encoding='utf-8'), '.'.join(relative.split('/')[:-1]))


def _shared_test_file(module, repo_root):
    '''The file a `testing.*` module name stands for, or None.'''
    base = repo_root / module.replace('.', '/')
    for candidate in (base.with_suffix('.py'), base / '__init__.py'):
        if candidate.is_file():
            return candidate
    return None


def _pods_named_by_shared_fakes(test_file, repo_root) -> set:
    '''The pods named by the `testing/` modules `test_file` imports, and by what those import in turn.'''
    named, seen, stack = set(), set(), [test_file]
    while stack:
        current = stack.pop()
        if current in seen:
            continue
        seen.add(current)
        for module in _module_names(current, repo_root):
            root = module.split('.')[0]
            shared = _shared_test_file(module, repo_root) if root == 'testing' else None
            if shared is not None:
                stack.append(shared)
            elif root in PODS and current != test_file:
                named.add(root)
    return named


def pods_reached_through_shared_tests(repo_root=REPO_ROOT) -> dict:
    '''For each package, the other pods its tests reach by way of `testing/`. A direct import is
    `cross_pod_imports`' business and is not counted here.'''
    found = {}
    for package in (CORE_ROOT, *sorted(PODS)):
        reached = set()
        for path in sorted((repo_root / package / 'tests').rglob('*.py')):
            reached |= _pods_named_by_shared_fakes(path, repo_root)
        reached.discard(package)
        if reached:
            found[package] = frozenset(reached)
    return found


def test_package_tests_reach_no_other_pod_through_the_shared_fakes():
    '''The rule above, followed through `testing/`. A fake built on a pod's real classes carries that pod into every
    test tree that uses it, which is what made a change to the broker select the gateway's and commands' tests
    even though neither imports it. Break the dependency (a contract stub, or a fake that needs only core) rather
    than add to the list.'''
    found = pods_reached_through_shared_tests()
    assert found == KNOWN_COUPLED_THROUGH_SHARED_TESTS, (
        f'reached through testing/: {found}; expected {KNOWN_COUPLED_THROUGH_SHARED_TESTS}. A package may reach '
        f'fewer pods than listed (then shrink the list) but never more.')


def test_the_shared_fake_scan_follows_testing_modules(tmp_path):
    '''A pod's test that imports a shared fake which imports another pod reaches that pod; a fake of its own does not.'''
    _write(tmp_path, 'testing/fakes/uses_db.py', 'from discord_db.database import BASE\n')
    _write(tmp_path, 'testing/fakes/chain.py', 'from testing.fakes.uses_db import BASE\n')
    _write(tmp_path, 'testing/fakes/own.py', 'from discord_gateway.cogs.music import Music\n')
    _write(tmp_path, 'discord_gateway/tests/test_a.py', 'from testing.fakes.chain import BASE\n')
    _write(tmp_path, 'discord_gateway/tests/test_b.py', 'from testing.fakes.own import Music\n')
    _write(tmp_path, 'discord_search/tests/test_c.py', 'from testing.fakes.own import Music\n')
    assert pods_reached_through_shared_tests(tmp_path) == {
        'discord_gateway': frozenset({'discord_db'}),
        'discord_search': frozenset({'discord_gateway'}),
    }


def _write(root, relative, text):
    target = root / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding='utf-8')


def test_the_scan_sees_an_import_a_patch_target_and_core(tmp_path):
    '''The guards above are vacuous if the scan cannot find these, and wrong if it flags the rest.'''
    _write(tmp_path, 'discord_gateway/tests/test_import.py', 'from discord_db.database import BASE\n')
    _write(tmp_path, 'discord_gateway/tests/test_patch.py',
           'def test_x(mocker):\n    mocker.patch("discord_downloader.interfaces.download_protocols.sleep")\n')
    _write(tmp_path, 'discord_core/tests/test_core.py', 'from discord_dispatcher.utils.retry import x\n')
    _write(tmp_path, 'discord_gateway/tests/test_fine.py',
           'from discord_core.utils.common import y\nfrom discord_gateway.cogs.music import z\n'
           'from testing.helpers import fake_context\n')
    _write(tmp_path, 'discord_db/tests/test_own.py', 'from discord_db.database import BASE\n')
    found = cross_pod_imports(tmp_path)
    assert found == {
        'discord_gateway/tests/test_import.py': frozenset({'discord_db'}),
        'discord_gateway/tests/test_patch.py': frozenset({'discord_downloader'}),
        'discord_core/tests/test_core.py': frozenset({'discord_dispatcher'}),
    }
