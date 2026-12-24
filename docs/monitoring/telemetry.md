# Telemetry contract

Each pod that has a `telemetry.yaml` next to its `pyproject.toml` documents every span, metric and log it emits,
and its tests fail when they emit something the file does not describe. The checking is done by the
[otel-contract](https://github.com/tnoff/otel-contract) pytest plugin; the pages below are generated from the
manifests.

| pod | page |
|---|---|
| broker | [Broker telemetry](telemetry/broker.md) |
| commands | [Commands telemetry](telemetry/commands.md) |
| db | [Db telemetry](telemetry/db.md) |
| dispatcher | [Dispatcher telemetry](telemetry/dispatcher.md) |
| downloader | [Downloader telemetry](telemetry/downloader.md) |
| gateway | [Gateway telemetry](telemetry/gateway.md) |
| search | [Search telemetry](telemetry/search.md) |

The manifests list what the tests saw each pod emit, with each span's kind, what every attribute and label may hold,
and a reason for any that is open ended. [Trace linking](trace_linking.md) still has a generated list of the span
call sites named at run time, which a manifest cannot express.

Every pod is enrolled except `discord_core`, which is not a pod: its own tests run against the checkout in a second
pass and it has no manifest of its own yet.

The manifests describe what the tests emit. Two kinds of span are named at run time and so are only listed when a test
happens to produce one: the gateway's per-command spans (named after the Discord command) and the HTTP route spans
(`SPAN_PREFIX.<route>`); `trace_linking.md` lists those under its exempt call sites. A span in production that no test
produces is therefore not in a manifest until a test covers it.

Metrics have one more gap. Observable gauges are read after every test body (the plugin's
`--telemetry-collect-each-test`, which `ci/_run_tests.py` passes), so a loop's `heartbeat` and a pod's
`pod_lifecycle_*` are seen if a test creates them for real. One is not: `seam_contract_breach` has no pod test that
creates it, so it is described by hand in the [Metrics reference](metrics_reference.md#seam_contract_breach). Do not
add an entry to a manifest by hand: `--telemetry-update` drops anything the run did not observe.

## Span status

Every span a pod emits ends OK or ERROR, never UNSET. Instrumentation libraries leave a successful span UNSET (the
SQLAlchemy `SELECT`/`INSERT`/`connect` spans, a client library's own), which a dashboard counting OK and ERROR reads
as a third bucket nobody owns. `discord_core.utils.span_status.FillSpanStatus` is registered on every pod's tracer
provider (`setup_otlp`) and marks a span OK as it ends when nothing set its status. A cancelled span is the one it
cannot fill truthfully, since a cancellation is not an exception: the span wrappers and the server request spans
mark it ERROR with the description `cancelled` themselves, so a pod that stops with work in hand shows that work as
cut off rather than as succeeded. A library's span cut short the same way is filled OK.

## How a pod is checked

The plugin checks one manifest per pytest run, so a pod with a manifest is run on its own, and a bare `pytest`
over the repo has the plugin switched off (`-p no:otel_contract` in `pyproject.toml`). `python -m ci._run_tests`
does the right thing for each pod. To run one by hand:

```bash
pytest discord_search/tests -o addopts=--import-mode=append --telemetry-manifest=discord_search/telemetry.yaml
```

Two checks beyond the plugin's own run in CI:

- **A whole signal documented and never emitted fails the run.** The plugin only warns about it, and a warning is how
  a signal stops being checked: `--telemetry-update` drops anything a run did not see, so one dropped signal looks the
  same as one that was never there. The check (`testing/telemetry_strict.py`, hooked in `conftest.py`) fails a pod's
  run for a metric, span or logger the manifest names and no test emitted. A span attribute or log field with no value
  in the tests (`retry_count` on a request that never retried) still only warns. `KNOWN_UNOBSERVED` lists the gaps that
  are allowed for now, each a thing to close: delete the entry when a test emits it.
- **The page is the manifest rendered.** `tests/checks/test_telemetry_docs.py` renders each manifest and fails if the
  page beside it differs, so a hand edit to a page, or a manifest edit that never reached it, is caught.

## Changing what a pod emits

1. Run the pod's whole test tree with `--telemetry-update` added to the command above. A partial run drops
   everything it did not see from the manifest.
2. Read the diff. The tests see few values, so a label with 10 or fewer values is written as a closed list even if the
   real set is open: make those `unbounded: <reason>` (span attributes only; metric labels must be bounded) or
   `bounded_by` with `max_values`. Replace each `TODO` description.
3. Commit `telemetry.yaml` and the regenerated page under `docs/monitoring/telemetry/`.

## Adding a pod

Create `<pod>/telemetry.yaml` with the `doc:` path and an `ignore:` block (see an existing one), run the update
above, and finish it by hand. The pod is then picked up by `ci/_run_tests.py` automatically.
