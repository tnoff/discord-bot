'''
The CI build filter: which images a set of changed files actually affects.

Every test here drives the pure `affected()` rather than the git-backed main(),
so the cases that matter -- a deletion, a test-only dependency bump, a file no
image claims -- are stated directly instead of being staged as commits.

The closure fixtures are deliberately tiny and hand-written. Using the real
ci/image-closure.json would make these tests restate whatever the tree
happens to look like today, so a regression would change the fixture and the
expectation together and assert nothing.
'''
import json

import pytest
import yaml

import ci._run_tests as run_tests
from ci._affected_images import (
    affected, images_for_pyproject, module_for,
)
from ci._affected_tests import Selection
from ci._image_deps import CLOSURE_DOC, REPO_ROOT
from ci._roots import ROOTS


NOT_PACKAGES = frozenset({'ci', 'testing'})

CLOSURE = {'images': [
    {'image': 'bot', 'entrypoint': 'discord_gateway.cli.bot', 'dockerfile': 'docker/Dockerfile.gateway',
     'modules': ['discord_gateway', 'discord_gateway.cogs.music', 'discord_gateway.shared']},
    {'image': 'db', 'entrypoint': 'discord_db.cli.database', 'dockerfile': 'docker/Dockerfile.db',
     'modules': ['discord_db', 'discord_gateway.shared', 'discord_db.store']},
]}


def _affected(files, base_closure=None, deleted=()):
    return affected(files, deleted, CLOSURE, base_closure)


@pytest.mark.parametrize('path, expected', [
    ('discord_gateway/cogs/music.py', 'discord_gateway.cogs.music'),
    ('discord_gateway/__init__.py', 'discord_gateway'),
    ('discord_gateway/cogs/__init__.py', 'discord_gateway.cogs'),
    ('testing/helpers.py', None),
    ('discord_gateway/data.txt', None),
    ('README.md', None),
    # Every declared root answers, so a moved file never builds nothing silently.
    ('discord_core/utils/otel.py', 'discord_core.utils.otel'),
    ('discord_core/__init__.py', 'discord_core'),
    ('discord_db/database.py', 'discord_db.database'),
    ('discord_downloader/__init__.py', 'discord_downloader'),
    # An UNDECLARED root is not first-party. Recognising any `*/**.py` would
    # make scripts/foo.py an orphan and fail CI on a file that builds nothing.
    ('discord_notathing/x.py', None),
    ('discord_bot.py', None),
    # The criterion 7 umbrella root, retired from disk and from ROOTS: a path under it is undeclared too.
    ('discord_bot/cogs/music.py', None),
    ('discord_bot/core/utils/otel.py', None),
    ('discord_bot/services/bot/cogs/music.py', None),
    # All five seams folded into `discord_core` (criterion 8's seam-fold
    # reversal) and were fully retired from ROOTS -- a path under any of
    # them is now exactly as undeclared as discord_notathing above.
    ('discord_seam_queue_worker/workers/redis_guild_queue.py', None),
    ('discord_seam_dispatch/clients/http_dispatch_client.py', None),
    # Criterion 8 step 5 nested each package's own test tree inside its own
    # directory, so a path under it now passes the root_of() check the same
    # as production code -- but no entrypoint's closure will ever claim it.
    # This is the exact shape that made PR #1005's "Detect image-input
    # changes" job fail on all 166 of them: root_of() alone cannot tell test
    # code apart from shipped code once both live under the same root.
    ('discord_core/tests/utils/test_otel.py', None),
    ('discord_gateway/tests/cogs/test_music.py', None),
    ('discord_db/tests/__init__.py', None),
])
def test_module_for(path, expected):
    '''Paths map to module names, and non-modules map to nothing.'''
    assert module_for(path) == expected


def test_a_move_without_a_regenerated_closure_fails_loudly():
    """
    Moving a module without regenerating the closure is an orphan, not silence.

    This is the hazard criterion 7 step 2 exists to prevent, and it is worth a
    test rather than an argument. A filter that did not recognise the new path
    would contribute no images for it and the move would build NOTHING -- the
    silent under-build criterion 3 exists to stop, arriving through the back
    door. The new path maps to a module name like any other; it is simply a name
    the stale closure does not claim, so it lands in the orphan list and CI stops.

    The old path is attributed by the base closure, which is what tells a move
    apart from a deletion.
    """
    images, orphans = _affected(
        ['discord_gateway/cogs/music.py', 'discord_gateway/cogs/player/music.py'],
        base_closure=CLOSURE, deleted=['discord_gateway/cogs/music.py'])
    assert orphans == ['discord_gateway/cogs/player/music.py']
    assert images == {'bot'}


def test_a_move_with_a_regenerated_closure_builds_only_the_owning_image():
    """The same move, done properly, is an ordinary one-image change."""
    moved = {'images': [
        {**image,
         'modules': ['discord_gateway.cogs.player.music' if m == 'discord_gateway.cogs.music' else m
                     for m in image['modules']]}
        for image in CLOSURE['images']
    ]}
    images, orphans = affected(
        ['discord_gateway/cogs/music.py', 'discord_gateway/cogs/player/music.py'],
        ['discord_gateway/cogs/music.py'], moved, CLOSURE)
    assert not orphans
    assert images == {'bot'}


def test_a_bot_only_module_builds_only_the_bot():
    '''The whole point: a change one image can reach does not build the others.'''
    images, orphans = _affected(['discord_gateway/cogs/music.py'])
    assert images == {'bot'}
    assert not orphans


def test_a_shared_module_builds_every_image_that_claims_it():
    '''Fanout is read from the closure, not guessed from the path.'''
    images, _ = _affected(['discord_gateway/shared.py'])
    assert images == {'bot', 'db'}


def test_documentation_builds_nothing():
    '''A file no image consumes yields no images rather than defaulting to all.'''
    images, orphans = _affected(['README.md', 'docs/architecture.md'])
    assert images == set()
    assert not orphans


def test_unclaimed_module_is_an_orphan_not_an_empty_answer():
    '''
    A module in the tree that no image reaches fails the build.

    This is the 2026-09-04 shape: "no image needs this" and "the graph has not
    caught up" look identical from here, and only one is safe to skip.
    '''
    images, orphans = _affected(['discord_gateway/nowhere.py'])
    assert orphans == ['discord_gateway/nowhere.py']
    assert images == set()


def test_a_core_module_builds_no_image_and_is_no_orphan():
    '''
    A core module is not an orphan and builds nothing, whether or not an image reaches it today: core reaches an
    image only through a pod's pin, which is a pyproject.toml change in that pod.

    That is what lets a core contract ship ahead of its consumer (_roots.SHIPS_AHEAD_OF_CONSUMER, empty when
    nothing is waiting): the module is released first, and a pod adopts it by moving its pin.
    '''
    images, orphans = _affected(['discord_core/types/command_wire.py'])
    assert not orphans
    assert images == set()


def test_a_deleted_module_is_attributed_to_its_old_owners():
    '''
    Deleting a module is not an orphan, and it does not silently build nothing.

    The file is gone from the head closure, which looks exactly like a module no
    image claims. The base closure is what tells them apart.
    '''
    base = {'images': [
        {'image': 'bot', 'entrypoint': 'discord_gateway.cli.bot', 'dockerfile': 'docker/Dockerfile.gateway',
         'modules': ['discord_gateway', 'discord_gateway.gone']},
        {'image': 'db', 'entrypoint': 'discord_db.cli.database', 'dockerfile': 'docker/Dockerfile.db',
         'modules': ['discord_db']},
    ]}
    images, orphans = _affected(['discord_gateway/gone.py'], base_closure=base,
                                deleted=['discord_gateway/gone.py'])
    assert not orphans, 'a deletion must not be reported as an unreachable module'
    assert images == {'bot'}


def test_dockerfile_change_builds_only_its_own_image():
    '''Each Dockerfile is an input to exactly one image.'''
    images, _ = _affected(['docker/Dockerfile.db'])
    assert images == {'db'}


def test_entrypoint_is_genuinely_all_six():
    '''Every image COPYs it, so all-six is correct rather than lazy.'''
    assert _affected(['docker/entrypoint.sh'])[0] == {'bot', 'db'}


def test_dockerignore_is_genuinely_all_six():
    '''It decides what every image's build context contains, and no Dockerfile names it, so without
    this a change to it would build and scan nothing.'''
    assert _affected(['.dockerignore'])[0] == {'bot', 'db'}


def test_retired_root_version_reaches_no_image():
    '''
    The repo-wide VERSION is gone and no Dockerfile COPYs it, so deleting it (or
    a stray one reappearing) builds nothing and is not an orphan either.
    '''
    images, orphans = _affected(['VERSION'], deleted=['VERSION'])
    assert images == set()
    assert not orphans


def test_alembic_belongs_to_the_db_image_alone():
    '''Only Dockerfile.db COPYs the migrations.'''
    assert _affected(['alembic/env.py'])[0] == {'db'}
    assert _affected(['alembic.ini'])[0] == {'db'}


def test_docker_files_no_image_copies_build_nothing():
    '''
    The old filter matched `docker/*` and rebuilt six for these.

    No Dockerfile COPYs the sample configs or the compose file, so a change to
    one of them cannot alter any image.
    '''
    images, _ = _affected(['docker/discord.bot.cnf.example', 'docker/docker-compose.multiprocess.yml'])
    assert images == set()


# The extras/TOML-diffing tests this file used to carry here -- a [test] bump
# building nothing, a [db]/[storage] dependency bump reaching only the extras
# that pulled it, an unparseable base falling back to every image, and
# `extra_closure`'s self-reference resolution -- are gone along with the
# machinery they tested. Criterion 8 step 5 retired the per-image extras on
# one pyproject.toml entirely; `images_for_pyproject` no longer reads any
# TOML content (there is nothing left to diff, and so nothing that can fail
# to parse), only the CHANGED PATH, so the replacement tests below check paths
# rather than dependency-string edits.
def test_root_pyproject_bump_builds_nothing():
    '''
    The root pyproject.toml holds only the shared `test` extra and tool
    config as of criterion 8 step 5 -- it installs no production package of
    its own, so a change to it reaches no deployed image. This is the
    [test]-bump-builds-nothing case, now true of the WHOLE file rather than
    one extra inside it.
    '''
    images, _ = _affected(['pyproject.toml'])
    assert images == set()


def test_a_packages_own_pyproject_bump_builds_only_its_image():
    '''Each package's own pyproject.toml reaches exactly the images whose
    measured closure claims a module under that root -- the same rule a .py
    change under it already gets, not a separate mechanism.'''
    closure = {'images': [
        {'image': 'bot', 'entrypoint': 'discord_gateway.cli.bot', 'dockerfile': 'docker/Dockerfile.gateway',
         'modules': ['discord_core.shared', 'discord_gateway.cogs.music']},
        {'image': 'db', 'entrypoint': 'discord_db.cli.database', 'dockerfile': 'docker/Dockerfile.db',
         'modules': ['discord_core.shared', 'discord_db.store']},
    ]}
    images, _ = affected(['discord_gateway/pyproject.toml'], [], closure, None)
    assert images == {'bot'}


def test_a_core_change_builds_no_image_because_pods_install_it_from_a_pinned_tag():
    '''discord_core is not copied into any image, so editing its source or its own pyproject.toml
    changes none of them. The pod's pin bump is what rebuilds the pod.'''
    closure = {'images': [
        {'image': 'bot', 'entrypoint': 'discord_gateway.cli.bot', 'dockerfile': 'docker/Dockerfile.gateway',
         'modules': ['discord_core.shared', 'discord_gateway.cogs.music']},
        {'image': 'db', 'entrypoint': 'discord_db.cli.database', 'dockerfile': 'docker/Dockerfile.db',
         'modules': ['discord_core.shared', 'discord_db.store']},
    ]}
    images, orphans = affected(['discord_core/shared.py', 'discord_core/pyproject.toml'], [], closure, None)
    assert images == set()
    assert not orphans


def test_a_pin_bump_builds_the_pod_alongside_a_core_change():
    '''The release flow: core and one pod's pin in the same push builds that pod only.'''
    closure = {'images': [
        {'image': 'bot', 'entrypoint': 'discord_gateway.cli.bot', 'dockerfile': 'docker/Dockerfile.gateway',
         'modules': ['discord_core.shared', 'discord_gateway.cogs.music']},
        {'image': 'db', 'entrypoint': 'discord_db.cli.database', 'dockerfile': 'docker/Dockerfile.db',
         'modules': ['discord_core.shared', 'discord_db.store']},
    ]}
    images, _ = affected(['discord_core/shared.py', 'discord_gateway/pyproject.toml'], [], closure, None)
    assert images == {'bot'}


def test_images_for_pyproject_of_an_undeclared_root_is_empty():
    '''No TOML to fail to parse any more -- an unrecognised root just answers
    with no images, the same as any other path no image claims.'''
    assert images_for_pyproject('discord_notathing/pyproject.toml', {'bot': set()}) == set()


def test_generated_closure_covers_every_image_the_matrix_needs():
    '''
    The committed artifact is well-formed and complete.

    Weak on purpose: test_image_closure_is_current already checks it matches a
    live measurement. This checks the shape ci.yml depends on -- every image has
    a dockerfile and a non-empty module list -- so a malformed regeneration is
    caught here rather than as a confusing YAML error in the changes job.
    '''
    closure = json.loads(CLOSURE_DOC.read_text(encoding='utf-8'))
    assert closure['images'], 'no images in the generated closure'
    for image in closure['images']:
        assert image['image'], image
        assert image['dockerfile'], image
        assert image['modules'], f'{image["image"]} claims no modules'
        # Every claimed module sits under SOME declared root.
        assert all(module.split('.')[0] in ROOTS for module in image['modules']), (
            f'{image["image"]} claims a module under an undeclared root: '
            f'{[m for m in image["modules"] if m.split(".")[0] not in ROOTS]}'
        )


def test_cd_yml_gates_each_push_on_its_own_image():
    """`cd.yml` must ask `_affected_images` and gate every push per image.

    It used to be one boolean over a `case` glob gating all six pushes, so a
    change confined to discord_db (#1017) pushed and bumped all six images.
    The pairing is read from the workflow rather than restated here, so adding
    an image to the closure without a gated `push-<image>` job fails.
    """
    workflow = (REPO_ROOT / '.github/workflows/cd.yml').read_text(encoding='utf-8')
    assert 'ci._affected_images' in workflow, 'cd.yml no longer uses the shared filter'
    assert "outputs.image ==" not in workflow, 'a single all-six boolean gate is back'
    closure = json.loads(CLOSURE_DOC.read_text(encoding='utf-8'))
    for image in (i['image'] for i in closure['images']):
        gate = f"contains(needs.release.outputs.images, '\"{image}\"')"
        assert workflow.count(gate) == 1, f'push job for {image} is not gated on exactly its own image'


def test_cd_yml_has_a_push_and_a_bump_job_for_exactly_every_image():
    """Every image in the closure has a `push-<image>` job and a `bump-<image>` job wired to it, and
    `cd.yml` has no others (discord-bot#1012).

    The build matrix in `ci.yml` is generated from the closure, but the push and bump jobs are written
    out by hand: a matrix leg's outputs cannot be addressed by a downstream job, so the bump cannot
    follow a matrix of pushes. An image added to the closure without them builds and scans on every PR
    and never ships, or ships and is never pinned in docker-apps. That is how discord_db went unshipped
    for four days (2026-09-04, "a green build matrix is not a shipped image").

    The gate test above only counts the gate strings; this one reads the job graph, so a gate sitting on
    a mis-named job, a bump with no `needs`, or a push to the wrong Dockerfile or OCIR repo fails too.
    """
    jobs = yaml.safe_load((REPO_ROOT / '.github/workflows/cd.yml').read_text(encoding='utf-8'))['jobs']
    closure = json.loads(CLOSURE_DOC.read_text(encoding='utf-8'))['images']
    images = {i['image']: i for i in closure}

    assert {n.removeprefix('push-') for n in jobs if n.startswith('push-')} == set(images), (
        'the push-<image> jobs in cd.yml do not match the images in ci/image-closure.json')
    assert {n.removeprefix('bump-') for n in jobs if n.startswith('bump-')} == set(images), (
        'the bump-<image> jobs in cd.yml do not match the images in ci/image-closure.json')

    for name, image in images.items():
        push, bump = jobs[f'push-{name}'], jobs[f'bump-{name}']
        assert f"'\"{name}\"'" in push['if'], f'push-{name} is not gated on its own image'
        assert push['with']['dockerfile'] == image['dockerfile'], f'push-{name} builds the wrong Dockerfile'
        assert push['with']['repo_name'] == f'${{{{ vars.OCI_REPO_NAME_{name.upper()} }}}}', (
            f'push-{name} pushes to the wrong OCIR repository')
        assert bump['needs'] == f'push-{name}', f'bump-{name} does not wait for push-{name}'
        assert bump['with']['bump_source'] == f'discord-{name}', f'bump-{name} bumps the wrong docker-apps pin'
        assert bump['with']['image'] == f'${{{{ needs.push-{name}.outputs.image }}}}', f'bump-{name} sends the wrong image'
        assert bump['with']['image_tag'] == f'${{{{ needs.push-{name}.outputs.secondary_tag }}}}', (
            f'bump-{name} sends the wrong tag')


def test_the_declared_roots_are_exactly_the_packages_on_disk():
    """Every import root in the tree is declared, and every declared one is real
    or still to come.

    This is what keeps `module_for` honest. It recognises a fixed set rather
    than any top-level directory, so a root that appears on disk WITHOUT being
    declared is not first-party to the filter -- its files contribute no images
    and build nothing. Equality in the on-disk direction is the check that
    cannot be satisfied by the migration quietly not happening.

    The other direction was deliberately NOT equality while the migration ran: most
    roots did not exist yet, which was the point of declaring them a step early. Every
    declared root exists now, so `test_the_tox_gates_cover_every_root_on_disk` and the
    Dockerfile checks hold against the roots that do.
    """
    # `ci/` (the CI tooling) and `testing/` (the shared test infrastructure) are importable but are not packages that ship.
    on_disk = {entry.name for entry in REPO_ROOT.iterdir()
               if entry.is_dir() and (entry / '__init__.py').is_file()
               and not entry.name.startswith(('.', 'test')) and entry.name not in NOT_PACKAGES}
    undeclared = on_disk - ROOTS
    assert not undeclared, (
        f'these importable top-level packages are not declared in _roots.py: '
        f'{sorted(undeclared)}\n'
        'module_for() does not recognise them, so a change to a file inside one '
        'builds no images and reports nothing. Add them to ROOTS.'
    )


def test_the_tox_gates_cover_every_root_on_disk():
    """pylint, bandit and coverage have to name every import root that exists.

    NOT on the criterion 8 step 1 list, and it belongs there. `tox.ini` runs
    `pylint discord_bot/`, `bandit -r discord_bot/` and `pytest
    --cov=discord_bot`, all three keyed on the root by name. The moment a
    package is hoisted out of `discord_bot/`, all three go on passing while
    covering strictly less -- and the coverage one is the worst of them, because
    `--cov-fail-under=100` stays green against a shrinking denominator. A gate
    that quietly stops measuring the thing it guards is the failure this project
    has logged five times under other names.

    Asserted against roots that EXIST rather than all declared ones, so this
    stays green through step 1 -- where nothing has moved -- and fails on the
    first PR that hoists a package without widening the gates.
    """
    tox = (REPO_ROOT / 'tox.ini').read_text(encoding='utf-8')
    on_disk = sorted(root for root in ROOTS if (REPO_ROOT / root / '__init__.py').is_file())
    assert on_disk, 'no declared root exists on disk -- this test stopped checking anything'

    gates = {
        'pylint': [line for line in tox.splitlines() if 'pylint' in line and '.pylintrc.test' not in line],
        'bandit': [line for line in tox.splitlines() if 'bandit -r' in line],
    }
    for name, lines in gates.items():
        assert lines, f'no {name} invocation found in tox.ini -- the gate or this test moved'
        text = ' '.join(lines)
        missing = [root for root in on_disk if root not in text]
        assert not missing, (
            f'tox.ini\'s {name} gate does not cover {missing}.\n'
            f'  {text.strip()}\n'
            'It would keep passing while measuring less than the whole tree.'
        )

    # Coverage is covered by CONSTRUCTION rather than by enumeration, which is
    # strictly better: pyproject's source root is the repo, so a new package is
    # measured the moment it exists and no list can fall behind.
    #
    # Enumerating `--cov=<root>` also had a second cost that only shows at more
    # than one root. Coverage writes one <source> per root and strips the
    # matching root off each filename, so `discord_core/utils/otel.py` is
    # recorded as `utils/otel.py`; diff-cover then reconstructs the path by
    # testing each <source>, and a name under several roots resolves to the
    # first that exists. Measured at the media_search move: four names collided
    # and coverage.xml held one entry for each instead of three.
    # The pytest invocations moved out of tox.ini into ci/_run_tests.py, so the checks on
    # them follow: tox.ini must still CALL that driver (or no test would run at all), and every
    # command it can issue must use bare --cov.
    assert 'python -m ci._run_tests' in tox, (
        'tox.ini no longer runs ci/_run_tests.py, which is where pytest is invoked now.'
    )
    commands = [
        *run_tests.full_plan('python'),
        *run_tests.narrowed_plan(Selection(False, ('discord_core', 'discord_db'), ('discord_db',), ''), 'python'),
    ]
    pytest_commands = [command for command in commands if 'pytest' in command]
    assert pytest_commands, 'no pytest invocation found in the _run_tests plans -- the gate or this test moved'
    for command in pytest_commands:
        assert '--cov' in command, f'{command} does not measure coverage'
        assert not any(arg.startswith('--cov=') for arg in command), (
            f'{command} enumerates --cov=<root> again. That makes coverage.xml ambiguous '
            'for any filename present under more than one root, and diff-cover then '
            'reports the wrong file. Use bare --cov with pyproject\'s source root.'
        )
    pyproject = (REPO_ROOT / 'pyproject.toml').read_text(encoding='utf-8')
    assert '[tool.coverage.run]' in pyproject and 'source = ["."]' in pyproject, (
        'pyproject no longer sets a single repo-rooted coverage source, so '
        'tox.ini\'s bare --cov measures nothing in particular.'
    )
