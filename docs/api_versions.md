# API versions

Each pod that serves HTTP to another pod has one integer major, and its routes live under
`/v<major>/` (`discord_core/routes/versions.py`). The major is not a release number: it moves only
when the pod's contract breaks.

A pull request cannot break it by accident. On a PR, tox runs `python -m ci._openapi_compat`
after the tests: it builds the OpenAPI documents from the PR's source and from the base branch's and
fails on a change a client built against the base would trip over — an operation or response status
that disappears; a request field removed, retyped or newly required; a response field removed,
retyped or no longer always present. Adding an operation, an optional request field or a response
field is fine. The rules and their reasons are in `ci/_openapi_compat.py`. Run it locally with
`python -m ci._openapi_compat --base origin/main`.

A breaking change is made by serving the new shape under `/v<N+1>` beside the old one. Dropping the
old major later is a deliberate step, declared in `RETIRED_MAJORS` in `versions.py`.

## Making a breaking change

All of this is per serving pod; the six majors move independently, and a client's major is whatever
`discord_core` release it pins, so clients make no per-call choice.

1. **Serve both.** In `routes/versions.py` raise the pod's `API_MAJOR` to `N+1` and list `N` in
   `OLDER_MAJORS`. Every route of the pod is then also answered under `/vN/` through the same
   handler, so a route that did not change needs nothing more. A route whose shape did change keeps
   its old handler: declare it again as its own `Route` at `/vN/...` in the pod's registry and map it
   to that handler in `route_handlers()` (there is no helper for the old spelling yet; write the
   template out). An explicit older route wins over the alias for the same path.
   Add its spec to `tests/routes/specs/` too; an older spelling with no spec of its own is
   documented from the newest one's. The guard sees `/v<N+1>` as an addition, not a break.
2. **Roll out servers first, then clients.** Release core, bump the serving pod's pin, and let it
   roll out before any pod that calls it moves to the new core. Clients then move one pod at a time.
   A client still on the old core keeps working, because `/vN/` is still served.
3. **Watch the old major go quiet.** Every request is a span, and the collector's span metrics carry
   `api_version`: `sum by (job, api_version) (rate(traces_span_metrics_calls_total{span_kind="SPAN_KIND_SERVER"}[1h]))`
   counts what each pod served. The older-major spelling is counted under its own version, so it
   reaches zero only when no client calls it any more. The table in
   [Architecture](architecture.md#api-versions) shows which majors each pod serves.
4. **Retire it.** One PR lists `N` in `RETIRED_MAJORS`, removes it from `OLDER_MAJORS`, and deletes
   the old routes, handlers, registry entries and specs. The compat guard exempts paths under a
   retired major, so it allows exactly this removal; `tests/routes/test_api_versions.py` fails if a
   pod still serves a major it does not declare, or declares one it does not serve.

`discord_core/tests/routes/test_versions.py` shows the mechanism on a toy pod serving two majors.
