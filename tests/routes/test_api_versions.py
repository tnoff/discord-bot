'''
Each serving pod's API versioning is in the state routes/versions.py says it is in (#1297).

The declarations are the contract; these tests are what makes them true of the built servers.
'''
import re
from importlib import metadata

import pytest

from discord_core.routes import versions

from tests.routes._seam_servers import SEAMS, served_every_spelling

_MAJOR = re.compile(r'^/v(\d+)/')


def _pod(image: str) -> str:
    return image.replace('-', '_')


def _version(text: str) -> tuple[int, ...]:
    return tuple(int(part) for part in text.strip().split('.'))


def _serving_pods_in_the_seam_table() -> set[str]:
    return {_pod(image) for *_, image in SEAMS}


def test_the_declared_pods_are_the_pods_that_serve_a_seam():
    '''A pod that starts serving has to be given a version, and one that stops has to lose it.'''
    assert _serving_pods_in_the_seam_table() == set(versions.SERVING_PODS)


@pytest.mark.parametrize('name,factory,_expected,image', SEAMS, ids=[s[0] for s in SEAMS])
def test_a_moved_pod_serves_only_paths_under_its_prefix(name, factory, _expected, image):
    pod = _pod(image)
    if pod in versions.PENDING_VERSIONING:
        pytest.skip(f'{pod} has not moved under its prefix yet')
    start = f'{versions.prefix(pod)}/'
    paths = {path for _method, path in served_every_spelling(factory().build_app())}
    # While migrating, the unversioned spelling of a prefixed path is also served.
    allowed_legacy = {versions.legacy_template(pod, path) for path in paths}
    # Each older major the pod still answers is a prefix it may serve under too (#1297).
    older = tuple(f'/v{major}/' for major in versions.OLDER_MAJORS.get(pod, ()))
    unversioned = {path for path in paths
                   if not path.startswith((start, *older)) and path not in allowed_legacy}
    assert unversioned == set(), f'{name}: served outside {start}'


@pytest.mark.parametrize('name,factory,_expected,image', SEAMS, ids=[s[0] for s in SEAMS])
def test_a_migrating_pod_serves_every_path_both_ways(name, factory, _expected, image):
    pod = _pod(image)
    if not versions.serves_legacy(pod):
        pytest.skip(f'{pod} is not migrating')
    routes = served_every_spelling(factory().build_app())
    for method, path in routes:
        legacy = versions.legacy_template(pod, path)
        if legacy is not None:
            assert (method, legacy) in routes, f'{name}: {method} {path} has no legacy spelling'


def test_a_pod_cannot_be_both_unmoved_and_serving_legacy_paths():
    assert not set(versions.LEGACY_UNVERSIONED) & versions.PENDING_VERSIONING


def test_the_legacy_paths_are_gone_by_the_core_version_they_were_promised_for():
    '''The retirement deadline. Reaching it with the entry still there fails the build, which is
    how "removed in the next release" stays true.'''
    # The INSTALLED core, not this checkout's VERSION file: this suite runs against the pinned core,
    # and the declarations it checks are that copy's. The checkout's own copy is checked by
    # discord_core/tests, so a release that empties the table does not fail here until it is pinned.
    current = _version(metadata.version('discord-core'))
    overdue = {pod: due for pod, due in versions.LEGACY_UNVERSIONED.items()
               if current >= _version(due)}
    assert overdue == {}, f'core is {current}; remove these from LEGACY_UNVERSIONED: {overdue}'


@pytest.mark.parametrize('name,factory,_expected,image', SEAMS, ids=[s[0] for s in SEAMS])
def test_a_pod_serves_exactly_the_majors_it_declares(name, factory, _expected, image):
    '''Each major in `served_majors` answers, and none outside it does: a retired major is gone.'''
    pod = _pod(image)
    spelled = {int(match.group(1))
               for _method, path in served_every_spelling(factory().build_app())
               if (match := _MAJOR.match(path))}
    assert spelled == set(versions.served_majors(pod)), f'{name}: serves v{sorted(spelled)}'
