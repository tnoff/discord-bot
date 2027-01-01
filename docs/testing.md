# Testing

How the tests are laid out, how a pod-to-pod seam is tested, and the shared fixtures and fakes. How to run them, and how CI chooses which to run, are in [Development](DEVELOPMENT.md#tests) and [CI](ci.md).

## Layout

Each package has its own `tests/` tree, mirroring its own layout
(`discord_core/tests/`, `discord_gateway/tests/`, …). A package's tests may use that package, the
pinned `discord_core` and the shared test infrastructure in `testing/` (fakes, helpers, suites), but not another pod's production
code, and core's tests import no pod at all. Anything that needs two pods (a real HTTP client in one
pod tested against a real server in another, the CI import-boundary/build-filter checks) is an integration
test and lives in the central `tests/` at repo root; `tests/checks/test_package_test_imports.py` enforces it, with no exceptions; the integration tests are in
`tests/integration/`, one directory per seam, named `<client>_to_<server>` (`commands_to_search`: the bot's commands pod
calling the search pod).

**Testing a seam: contract first, one round trip last.** A pod-to-pod seam is tested from each end against one
description of it, so neither end needs the other pod. The description is a `Contract` per route
(`testing/contracts/<seam>.py`: request model, declared replies, built from `discord_core` alone). The *server*
pod proves its handlers against it (`tests/routes/` runs every declared reply on a live handler, and the pod's own
`tests/servers/` cover the behaviour around that over raw HTTP). The *client* pod tests its client against a
`ContractStub` (`testing/contracts/stub.py`) that serves the contract: the stub fails the test if the client sends a
body the request model refuses, and refuses to play a reply the contract does not declare. What neither end can
show alone is that a value *means* the same thing on both sides, so `tests/integration/<client>_to_<server>/` keeps one round
trip per route against the real server. Media search, the dispatch fetches (`testing/contracts/dispatch_fetches.py`, whose result route is polled, so the
stub plays a `script_sequence`) and the queue-worker seam (`testing/contracts/queue_worker.py`, one contract per
prefix, with `queue_client_suite` / `queue_server_suite` / `queue_round_trip_suite` as the three layers) are done
this way; the rest still have the older wire tests in `tests/integration/` and are being converted.

The repo-root folders besides the packages: `testing/` (the shared test infrastructure the pods' tests import: `helpers`,
`db_helpers`, the `*_suite` bases, and `fakes/`, the test doubles; it holds no tests), `tests/` (the tests that belong
to no single pod: `routes/` the pods' OpenAPI contracts, `integration/` the two-pod tests, `checks/` repo-wide
conventions, the generated-doc checks and the few tests that read two pods to pin a shared value or shape, `fakes/` the tests of the doubles, `ci/` the tests of the CI tooling) and `ci/`, the CI and doc tooling itself (change selection, the image build filter,
version and pin checks, the generators behind the generated doc blocks). `ci/` is not a package and ships in no
image; it is run as `python -m ci._<name>`.

## Test infrastructure

Shared fixtures and fakes live in three modules, split by what they need to import
(see [Which tests CI runs](ci.md#which-tests-ci-runs) for why the split matters):

- `testing/helpers.py` — pure helpers and fakes. Imports `discord_core` and discord.py
  only, because the root `conftest.py` imports it and so does every package's test run.
- `testing/db_helpers.py` — `fake_engine`, `fake_stores`, `fake_markov_store` and
  `async_mock_session`. Needs `discord_db`; import it only from tests that use a real engine.
- `testing/fakes/in_process_stack.py` — `attach_in_process_broker`, `_download` and `_search`,
  `queue_in_broker`, `play_through_in_broker`. Needs the broker, downloader, search and db fakes.

| Name | Module | Kind | What it provides |
|------|--------|------|------------------|
| `fake_context` | `testing.helpers` | fixture | dict with `bot/guild/author/channel/context` |
| `fake_engine` | `testing.db_helpers` | fixture | SQLite `AsyncEngine` built by `setup_db` over a fresh temp file, schema from `create_all` |
| `async_mock_session` | `testing.db_helpers` | async ctx mgr | `AsyncSession` bound to `fake_engine` |
| `fake_bot_yielder` | `testing.helpers` | factory | `fake_bot_yielder(channels=[...])() → FakeBot` |
| `generate_fake_context` | `testing.helpers` | non-fixture | inline equivalent of `fake_context` |
| `fake_source_dict` | `testing.helpers` | helper | constructs a `MediaRequest` for music tests |
| `fake_media_download` | `testing.helpers` | ctx mgr | yields a `MediaDownload` with a temp audio file |
| `random_id`, `random_string` | `testing.helpers` | helpers | test data generators |
| `FakeBot`, `FakeGuild`, `FakeAuthor`, `FakeChannel`, `FakeMessage`, `FakeVoiceClient`, `FakeContext` | `testing.helpers` | fakes | drop-in substitutes for discord.py objects |

`FakeChannel.send()` records every message in `channel.messages`, so tests
assert against the list directly.

Cog tests construct `CogHelperBase` subclasses with a fake or mocked
dispatcher passed in directly (there is no `self.bot.get_cog()`-based lookup
or fallback any more — the dispatcher is a required constructor argument).

### Typical async test

```python
import pytest

@pytest.mark.asyncio
async def test_something(fake_context):  # pylint: disable=redefined-outer-name
    guild_id = fake_context['guild'].id
    channel = fake_context['channel']
    ...
```

### Synchronising with `MessageDispatcher`

This only applies to `discord_dispatcher`'s own worker tests (`discord_dispatcher/tests/cogs/test_message_dispatcher.py`).
Cog tests in `discord_gateway` use a fake or mocked `HttpDispatchClient` and have nothing to drain. The dispatcher is
Redis-backed (a `WorkQueue`/`BundleStore` pair), so synchronising means polling its work queue empty; copy
`drain_dispatcher` from that test file rather than a sentinel through a priority order.

### `bot.loop` in tests

`FakeBot.loop = None`. Any code that runs during the test body (not inside
`cog_load`) must use `asyncio.get_running_loop()` rather than
`self.bot.loop`. See [AGENTS.md](AGENTS.md#botloop-is-none-in-tests) for
why.
