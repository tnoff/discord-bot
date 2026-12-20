# Metrics Reference

Complete reference for all OpenTelemetry metrics exported by the Discord bot.

## Overview

The bot exports metrics in OpenTelemetry format when OTLP is enabled. All metrics are observable gauges unless otherwise noted.

## Per-pod metrics

Every metric a pod emits (type, unit, labels and what each label may hold) is on that pod's generated page under
[Telemetry contract](telemetry.md): [broker](telemetry/broker.md), [commands](telemetry/commands.md),
[db](telemetry/db.md), [dispatcher](telemetry/dispatcher.md), [downloader](telemetry/downloader.md),
[gateway](telemetry/gateway.md) and [search](telemetry/search.md). They are checked against what each pod's tests
emit, so a new or changed metric fails the build until its `telemetry.yaml` says so. This page keeps what a table
cannot: how to read the metrics.

### `seam_contract_breach`

Emitted by the pods that call a peer through a seam contract (broker, commands, gateway) and not covered by a pod
test, so it is described here rather than in a manifest. An observable gauge, `1` when a peer has been missing a route
this pod calls for longer than the grace window, `0` while the peer answers correctly. Labels: `seam` and
`seam_prefix` (which peer and route prefix), and `seam_contract_reason` (`ok`, `routes_missing` or
`no_contract_endpoint`). It emits nothing before the first definite answer, and nothing while the peer is unreachable,
so a missing series means "not known", never "healthy".

## Queue depth

`queue_depth{queue, state}` is the count of items in a queue, for every queue a pod holds work in. `state` is `waiting`
(stored, nothing has taken it) or `held` (taken, not finished); a queue reports the states it has. A sustained climb in
`waiting` means whatever consumes the queue has stopped, and the queue name says which. `queue_oldest_wait_seconds{queue}`
is the age of the longest-waiting item, for the queues that can say, and is the sharper signal when the depth is small
but nothing is moving.

Both are single instruments per process whose callbacks walk the queues registered through
`discord_core.utils.queue_depth.publish_queue_depth`; a queue that is not registered in a process leaves no series, so
absence means "not held here". The per-queue gauges that predate them (`queue_worker_depth`, `result_queue_depth`,
`history_event_queue_depth`, `command_queue_depth`, `command_queue_held`, `search_expansion_queue_depth`) are emitted
beside them until their consumers have moved.

## Broker result queue

`result_queue_depth{result_type="download"}` is the number of completed download results sitting on the broker's
result list, waiting for its own download-result worker. A sustained non-zero value means that worker
(`download_result_worker`) is falling behind or has stalled; under normal load it drains to zero after each download.

The bot pod used to publish this same metric with `background_job="process_download_results"`, reading a queue that
only ever existed in single-process mode, so under HA that series was a permanent, confident `0` next to the broker's
real one. It was removed with the broker dual-path collapse. **Scope any query for this metric to
`job="discord-broker"` or to `background_job="broker"`**, not to the bare metric name.

## Heartbeat Metrics

These metrics indicate that background loops are active and running.

### `heartbeat`

**Type**: Observable Gauge
**Unit**: dimensionless (1)
**Description**: Health of a background loop
**Labels**: `background_job`

`1` while the loop is completing iterations, `0` once it has gone its staleness
window (default 300 s) without a successful one. This is **loop health, not task
liveness** — a loop that keeps erroring stays alive so it can recover, and says
so through this gauge instead of by dying. See
[Background Loop Health](loop_health.md) for the model and its configuration.

The same bit backs the [health server's](health_server.md) `/health` and `/ready`
probes, so this metric and the pod's readiness can never disagree.

| `background_job` label | Emitted by | Description |
|------------------------|------------|-------------|
| `message_dispatcher` | dispatcher pod | Dispatcher worker pool |
| `markov_check` | bot | Markov producer loop (submits Discord fetch requests) |
| `markov_result` | bot | Markov dispatch-result consumer |
| `delete_message_check` | dispatcher pod | Message-deletion scan loop; ran in the commands pod (with a `delete_message_result` consumer and its result-queue-depth series) until #1351 |
| `db_backup` | db pod | SQLite backup worker (`backup.enabled`, [db_backup.md](../db_backup.md)): 0 once it has gone three intervals with no completed iteration. Its own report, not proof the object landed; see the doc |
| `cleanup_players` | bot | Inactive music player cleanup (Music) |
| `download_files` | downloader pod | Audio download loop — the bot no longer runs one, so the series only ever carries the pod's label set |
| `download_result_worker` | broker pod | Download result routing (Music); ran in the commands pod as `process_download_results` until #1396 |
| `process_gateway_intents` | bot | Gateway intent inbox consumer: acts on what other pods ask the gateway to do, e.g. join voice (Music) |
| `youtube_music_search` | search pod | YouTube Music search loop — the bot no longer runs one, so the series only ever carries the pod's label set |
| `history_worker` | broker pod | Records played tracks to the db pod (history playlist and analytics); replaced the bot's `post_play_processing` loop |
| `downloader_worker` | downloader pod | Download consumer driver |
| `broker` | broker pod | Broker HTTP server accepting requests* |
| `downloader` | downloader pod | Downloader HTTP server accepting requests* |

\* The two HTTP-server heartbeats report "the socket is serving", not loop
health — they are not backed by `LoopHealth` and do not gate the probes.

**Usage**: alert on `heartbeat{background_job="..."} == 0`, with a `for:` window.
No rule changes were needed when the underlying signal moved from liveness to
health — the metric name, label, and `1`/`0` meaning are unchanged.

**A loop that does not run in a given process emits no series at all**, rather
than a permanent `0`. Absence of a series means "not running here" (e.g.
`download_files` on an HA bot pod); a `0` always means "running here, and
wedged". Write alerts against the series that exist rather than asserting a
label set.

## Traces

Traces use the service name configured in `OTEL_SERVICE_NAME`. Each pod sets its own; the gateway pod uses `discord-gateway`.
Redis and `requests` calls are traced automatically by the instrumentors, and everything the bot code starts is on the
per-pod pages above. `egress.hostname` / `egress.ip` on `downloader.create_source` need `music.download.egress_probe`
(see the [music docs](../music.md#egress-exit-attribution)).

## Logs

When OTLP is enabled, logs are forwarded to the configured OTLP log exporter with structured attributes.

### Log Attributes

Logs include OpenTelemetry resource attributes:

- `service.name` - Service name (e.g. `discord-gateway`)
- `service.version` - Bot version (if configured)
- `deployment.environment` - Environment (production, staging, etc.)
- `host.name` - Container/pod hostname
- `process.pid` - Process ID
