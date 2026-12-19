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

This sits beside the static census in [Trace linking](trace_linking.md) and the
[Metrics reference](metrics_reference.md). Those list what the code can emit; the manifests list what the tests
saw it emit, with each span's kind, what every attribute and label may hold, and a reason for any that is open ended.

Every pod is enrolled except `discord_core`, which is not a pod: its own tests run against the checkout in a second
pass and it has no manifest of its own yet.

The manifests describe what the tests emit. Two kinds of span are named at run time and so are only listed when a test
happens to produce one: the gateway's per-command spans (named after the Discord command) and the HTTP route spans
(`SPAN_PREFIX.<route>`); `trace_linking.md` lists those under its exempt call sites. A span in production that no test
produces is therefore not in a manifest until a test covers it.

Metrics have one more gap. An observable gauge is read once, when the pytest session ends, so one whose state is gone
by then is never seen: a loop's `heartbeat` (it reads whether the loop is still registered), `pod_lifecycle_*` and
`seam_contract_breach`. Those are listed by the static census in [Metrics reference](metrics_reference.md), which finds
them in the code instead. Do not add them to a manifest by hand: `--telemetry-update` drops anything the run did not
observe.

## How a pod is checked

The plugin checks one manifest per pytest run, so a pod with a manifest is run on its own, and a bare `pytest`
over the repo has the plugin switched off (`-p no:otel_contract` in `pyproject.toml`). `python -m ci._run_tests`
does the right thing for each pod. To run one by hand:

```bash
pytest discord_search/tests -o addopts=--import-mode=append --telemetry-manifest=discord_search/telemetry.yaml
```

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
