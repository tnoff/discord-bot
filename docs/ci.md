# CI

How the GitHub Actions workflows are laid out, what a change can skip, and how the test run is narrowed to what a pull request can affect. For the package versions a PR must bump, see [Development](DEVELOPMENT.md#per-package-versions).

## Workflows

Three workflows plus `notify-failure.yml`:

- `ci.yml` (pull requests): `changes` decides what the diff can affect; `checks` runs the secret scan, the
  workflow-contract check, the package version check and the `discord_core` pin check as steps of one job; `tox`
  and the per-image `build` legs run when their inputs changed; `bump-version` handles Renovate's `dev-` PRs;
  `youtube-contract` runs on Renovate's YouTube Data API revision-date PR and compares Google's discovery document
  with the slice we use (`ci/youtube-api-contract.json`, `ci/_youtube_api_contract.py`): green means nothing we
  depend on moved, red prints the diff, and `python3 -m ci._youtube_api_contract --update` refreshes the slice.
  `CI result` is the one required context.
- `cd.yml` (push to `main`): `Release` (scope of the push, changelog fold, package tags, GitLab mirror), a push
  and a docker-apps bump job per image, the tox cache warm-up when a `pyproject.toml` or `tox.ini` changed, and
  TechDocs when `docs/`, `mkdocs.yml`, `catalog-info.yaml` or the root docs changed. The docs publish on the
  `discord-gateway` Component.
- `scheduled.yml` (weekly, or by hand): Renovate, stale-branch cleanup and the tox cache warm-up. A manual run
  does Renovate by default; branch cleanup is an opt-in checkbox and `tox` can be `off`, `cache` or `full`.

## What CI skips

`ci.yml`'s `changes` job runs `ci/_skippable_changes.py` over the PR's
diff and skips work a change cannot affect:

| The PR changes only | Skipped |
|---|---|
| `renovate.json` | everything |
| the above, root prose (`README.md`, `AGENTS.md`, `CONTRIBUTING.md`, `DEVELOPMENT.md`, `CHANGELOG.md`, `LICENSE`, `mkdocs.yml`) or `docs/` | the tox matrix |

A docs-only PR still runs the secret scan, the version and pin checks and the
workflow-contract check, which take seconds. The image build is separately
conditional on the images a change reaches.

It is an allow-list: a path not named in the module runs everything. These docs
and `docs/openapi/` are deliberately **not** on it, because tests compare them
against the code (`docs/architecture.md`, the seven `docs/pods/<pod>.md` config blocks,
`docs/monitoring/trace_linking.md`); editing
one by hand can fail a test. The exception is an edit to one of those that
leaves every `<!-- BEGIN GENERATED(...) -->` block byte-identical: the test splices a
regenerated body into those blocks and compares, so prose around them cannot change
the result, and that edit skips tox. A new or deleted doc, or any change inside a
block, runs it. `test_no_test_reads_a_file_that_skips_tox` fails if a test starts
reading a doc that is on the list. Prose inside a package, including its
`changelog.d/`, is that package changing and is never skipped.

## Which tests CI runs

`ci.yml`'s `tox` job runs `ci/_run_tests.py` (called from `tox.ini`), which narrows
pytest to the packages and central test files a pull request can affect. The same module is the only place pytest
is invoked now, so its docstring is where the two-pass structure and the coverage rules live.

How it decides, from `ci/_affected_tests.py`: it parses every first-party file and builds
the import graph (imports, relative imports, and dotted strings such as `monkeypatch` targets,
followed through the shared `testing.*` fakes). A package's `tests/` tree runs when something it can
reach changed, and so does each file of the central `tests/` tree, one at a time. Rules worth knowing:

- **A `discord_core` change selects only `discord_core`'s tests.** Core is a released, versioned
  artifact: every pod pins a tag, and the pods' tests (and the central ones) run against that pin, not this
  checkout. The pods meet a new core in the PR that bumps their pin, which is where a break shows up.
  That only holds because pytest is told not to put the repo root first on `sys.path`
  (`--import-mode=append`, and `python -P` in CI); `ci/_run_tests.py` checks the installed core
  against the pin before a run and refuses to narrow if it is not the pin. `test_every_pod_pins_core`
  guards the pins.
- **A central test file that reads the repo always runs.** The import graph cannot see a dependency
  that is not an import, so any file that (or whose shared helpers) mentions `REPO_ROOT`/`__file__`,
  runs `subprocess`, reads TOML, or holds a string naming a repo path (`docs/…`, `.github/…`,
  `discord_x/…`) is on the always-run side. That is **derived on every run**, not a list to maintain;
  `repo_reads` in `_affected_tests.py` is the detector, and it is deliberately generous.
- **Central inputs don't force a full run.** `docs/openapi/`, `docs/monitoring/`, `docs/architecture.md`,
  `docs/pods/`, `.github/`, `docker/`, `.dockerignore`, `.pylintrc*`, `catalog-info.yaml` and the
  measured image closure are read only by those always-running files (or by nothing), so changing one
  selects no package.
  `test_no_package_test_reads_a_central_input` fails if a package's own tests start naming one;
  if you need that, drop the path from `CENTRAL_INPUTS`.
- **A package's own inputs select only that package.** `alembic/` and `alembic.ini` are read only by
  `discord_db`'s tests (and the always-running central ones), so changing one runs the db test tree and
  not the packages that import `discord_db`. `test_only_the_owning_package_tests_read_a_package_input`
  fails if another package's tests start reading one.
- **Anything else it cannot classify runs everything**: the root `pyproject.toml` (a test-dependency bump can change test behavior), `tox.ini`,
  a data file under `tests/`, a deleted or moved file. So does every run that is not a
  pull request: local `tox`, or a manual run of `scheduled.yml` with `run_tests`.

Coverage is gated at 100% on the whole tree for a full run. A narrowed run gates each package
whose *source* changed, which is exact because every test that can execute it is in the run. A
test-only edit is not gated, and nothing runs the full suite on a schedule any more: a coverage drop from
one shows up in the next pull request that runs everything, or in a manual run of `scheduled.yml` with
`run_tests`.

**Locally** a plain `venv/bin/pytest` uses whichever core your venv has, normally an editable install of this
checkout, which is convenient for development. CI uses the pin. A change to a pod that needs core code
that has not been released yet will therefore pass locally and fail there until core is tagged and the pins
are bumped, which is the point.

Core is covered only by its own tests (`discord_core/tests`), because the pods and the central tests run
against the pinned release, not this checkout, so the 100% gate on the whole tree also holds core to 100%
on its own terms. A core change needs core tests; a pod test no longer carries it.

Try it before pushing, from a venv with the packages installed:

```bash
venv/bin/python -m ci._affected_tests --base origin/main      # what would run
venv/bin/python -m ci._run_tests --base origin/main --dry-run  # the commands
venv/bin/python -m ci._run_tests --base origin/main            # run them
```

**What keeps it narrow.** The savings exist because a test does not import pods it does not
use, and does not read the repo. Importing a pod from the root `conftest.py` or from
`testing/helpers.py` puts that pod on *every* test's path and silently turns the narrowing back into a
full run; that coupling once made most PRs select all eight packages.
`test_root_conftest_reaches_no_pod` fails if it comes back, and
`test_the_root_conftest_and_shared_helpers_read_nothing_from_the_repo` is the same guard for a
repo read, which would mark every central file as always-run. Put fixtures that need a pod in a
module only the tests that need them import, as `testing/db_helpers.py` does.
