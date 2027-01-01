# Development

Setup, test, lint, and conventions for working in this repo. User-facing
configuration is in [README.md](README.md) and [docs/pods/](docs/pods/common.md). Longer guides:
[Testing](docs/testing.md), [CI](docs/ci.md), [API versions](docs/api_versions.md) and
[Writing a cog](docs/cogs/writing_a_cog.md).

## System dependencies

`ffmpeg` must be on `PATH` for music-related tests and the music cog:

```bash
# Debian/Ubuntu
apt install ffmpeg

# macOS
brew install ffmpeg
```

## Installation

This repo is eight Python packages — `discord_core` (shared by every pod)
plus one per pod (`discord_gateway`, `discord_dispatcher`, `discord_broker`,
`discord_db`, `discord_downloader`, `discord_search`, `discord_commands`), each with its own
`pyproject.toml` and its own real `dependencies`. There is no single-package
`.[bot,search,test]`-style extra any more; the root `pyproject.toml` only
holds the `test` extra and installs no production code of its own
(`packages = []`).

Use a virtualenv. Editable install every package you need, plus the root's
`test` extra — if in doubt, install all eight (this is what `tox.ini`'s
`deps =` does, and what the full test suite needs regardless of which pod
you're actually changing):

```bash
virtualenv venv
source venv/bin/activate
pip install -e ./discord_core -e ./discord_gateway -e ./discord_broker \
            -e ./discord_db -e ./discord_dispatcher -e ./discord_downloader \
            -e ./discord_search -e ./discord_commands -e ".[test]"
```

Each package's own `pyproject.toml` documents what it depends on and why
(e.g. `discord_search` pulls in spotipy/ytmusicapi, `discord_db` pulls in
SQLAlchemy/asyncpg/alembic). `discord_core` is the one every pod installs
alongside its own — it carries the shared set (aiohttp, redis, pydantic, the
OTel stack, etc.).

### Per-package versions

Each of the eight packages has its own `VERSION` file
(`discord_core/VERSION`, `discord_gateway/VERSION`, …) and its own
`CHANGELOG.md`. There is no repo-wide `VERSION`, `vX.Y.Z` tag or release: a
package is released by its own `<short>-vX.Y.Z` tag (`core-v…`, `gateway-v…`),
cut by `cd.yml`'s `Release` job. The root `CHANGELOG.md` is the
history through 3.0.0 and is no longer written to.

A PR that touches a package bumps that package's own `VERSION`. A change confined to
the package's own `tests/` directory does not count — test code ships in no image or
distribution, so it would only cut an empty release — but source next to it does.
`ci.yml`'s `checks` job
(`ci/_package_versions.py`) fails a PR that changes a package without
also changing that package's `VERSION`. Renovate's `dev-` PRs are bumped for
you: the `bump-version` job runs the same module with `--list` to find the
touched packages, bumps each one's `VERSION` (patch) and adds a fragment under
that package's `changelog.d/`. Anything else bumps by hand, and may add a
fragment (`<package>/changelog.d/<name>.md`) to describe the change.

On merge, `cd.yml` runs its release steps only when a package's `VERSION` changed: it
folds every package's fragments into its `CHANGELOG.md` in a single commit (`docs:
assemble changelog …`), then tags each package whose `VERSION` is new, in the same run.
The tag lands on the fold commit, so it carries its own changelog section.

An image is pushed, and its docker-apps pin bump triggered, only when **its own pod's
`VERSION` changed and** `ci/_affected_images.py` says one of its inputs changed. A docs, CI or
tests-only merge pushes nothing, and a `discord_core`-only change pushes no pod image (the pods
pin a released core, so the change reaches an image through that pod's pin bump). A change to
`docker/` or `alembic/` alone, which bumps no package, therefore ships with the next pod
`VERSION` bump rather than on its own.

There is no dependency-propagation rule — a `discord_core`-only change does not
require bumping every pod's `VERSION` too. Every pod installs `discord_core`
from its own pinned `core-v…` tag, so a core change reaches a pod only when that
pod's pin is bumped, which is a change to the pod's `pyproject.toml` and bumps
its `VERSION` like any other.

### API versions

Each serving pod has an integer API major, moved only when its contract breaks, and a PR cannot break it by accident:
tox runs `python -m ci._openapi_compat` against the base branch. How to make, roll out and retire a breaking change is
in [API versions](docs/api_versions.md).

## Running the bot

```bash
discord-gateway /path/to/config.yml
```

`discord-gateway` (`discord_gateway.cli.bot`) is one of seven pods and will not
start on its own: it hard-requires `general.dispatch_http_url` and `general.commands_http_url`, pointing at running
`discord-dispatcher` and `discord-commands` instances (it takes no database URL). See
[Gateway](docs/pods/gateway.md#running-it) and [Architecture](docs/architecture.md).
`docker/docker-compose.multiprocess.yml` is the easiest way to bring up the other pods for local development
([Setup](docs/setup.md)). Every pod's config keys are on its page under [docs/pods/](docs/pods/common.md).

## Tests

**Always invoke through the project venv** — system Python has an older
`dappertable` that causes ~27 false failures.

How the tests are laid out, how a seam is tested and the shared fakes are in [Testing](docs/testing.md).
Database tests run on SQLite (`fake_engine`), so the suite needs no database server.

Passing `tests/` explicitly collects only the central tree and silently skips the
other packages (this broke CI once, PR #1005), so give pytest **no path argument**:

```bash
venv/bin/pytest -q                                   # full suite, every package
venv/bin/pytest discord_gateway/tests/cogs/test_music.py -q   # single file
venv/bin/pytest --cov --cov-report=html               # coverage, no path arg either
```

Coverage threshold is 100% (`--cov-fail-under=100` in `tox.ini`), measured
against `source = ["."]` in `pyproject.toml`'s `[tool.coverage.run]` — repo-rooted,
not a single package. All async tests must be marked `@pytest.mark.asyncio`
(mode is `strict`); see `[tool.pytest.ini_options]` in `pyproject.toml`.

## Linting

```bash
venv/bin/pylint --ignore=tests discord_core/ discord_gateway/ discord_broker/ \
    discord_db/ discord_dispatcher/ discord_downloader/ discord_search/ discord_commands/   # production code
venv/bin/pylint --rcfile .pylintrc.test tests/ testing/ ci/ discord_core/tests/ discord_gateway/tests/ \
    discord_broker/tests/ discord_db/tests/ discord_dispatcher/tests/ discord_downloader/tests/ \
    discord_search/tests/ discord_commands/tests/                         # test code
```

`--ignore=tests` on the production line matters: each package's own `tests/`
now lives *inside* it, so a plain scan would otherwise lint test code under
the production rcfile too.

Target score is 10.00/10. Tox runs both pylint invocations, bandit, and
pytest across py313–py315 (pytest narrowed to the packages a PR can affect — see
[CI](docs/ci.md#which-tests-ci-runs)):

```bash
tox
```

## CI

`ci.yml` (pull requests), `cd.yml` (push to `main`), `scheduled.yml` (weekly) and `notify-failure.yml`. A PR that touches
only docs skips the tox matrix, and the tox job narrows pytest to the packages a change can reach. The workflow layout,
the skip rules and how the narrowing works are in [CI](docs/ci.md). Try it before pushing:

```bash
venv/bin/python -m ci._run_tests --base origin/main --dry-run  # what would run
```

## Alembic migrations

Alembic reads `DATABASE_URL` from the environment.

```bash
alembic upgrade head                                       # apply migrations
alembic revision --autogenerate -m "description of change" # generate one
```

After editing `discord_db/database.py`, regenerate the revision and review
the generated `op.*` calls — autogenerate doesn't catch every change. Alembic
itself, and the schema it manages, belong only to the `discord_db` pod — no
other package has a database connection.

The db pod rolls with the old pod still serving while the new one migrates, so
the old code briefly runs against the new schema. Keep a revision additive (new
table, nullable column, index). Anything that drops, renames or `alter_column`s
what the previous release still uses must be split: release N adds the new
schema and uses it, release N+1 removes the old one. That second revision sets
`CONTRACT_STEP = '<why it is safe>'`, and for that one release discord-db's
strategy goes back to `Recreate`. `discord_db/tests/test_migration_guard.py`
fails a new revision that does this without the marker.

## Adding a new cog

Cogs live only in `discord_gateway`. Add a field to `IncludeConfig`, append the class to `POSSIBLE_COGS`
(`discord_gateway/cli/_lib/cog_registry.py`) and write it on `CogHelperBase`: see [Writing a cog](docs/cogs/writing_a_cog.md).

## Database

Only `discord_db` holds a database engine; every other pod reaches data over HTTP. Rules for code inside the db pod
(both backends, async sessions, retrying) are in [Db pod](docs/pods/db.md#writing-code-in-the-db-pod).

## Error handling

- **No broad `except Exception`** in production code — let it propagate so
  tracebacks are visible. Catch only specific exceptions (`RateLimited`,
  `NotFound`, `PydanticValidationError`, etc.).
- `async_retry_discord_message_command` handles Discord transient errors
  (`RateLimited`, `DiscordServerError`, `TimeoutError`,
  `ServerDisconnectedError`); everything else is a real bug.
- The sanctioned broad-excepts live in the dispatcher worker loop and its
  request handlers (`discord_dispatcher/workers/message_dispatcher.py`,
  each tagged `# pylint: disable=broad-except`) — see
  [AGENTS.md](AGENTS.md#broad-except-is-rare-and-pylint-annotated).
