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

## Queue depth

`queue_depth{queue, state}` is the count of items in a queue, for every queue a pod holds work in. `state` is `waiting`
(stored, nothing has taken it) or `held` (taken, not finished); a queue reports the states it has. A sustained climb in
`waiting` means whatever consumes the queue has stopped, and the queue name says which. `queue_oldest_wait_seconds{queue}`
is the age of the longest-waiting item, on every queue, and is the sharper signal when the depth is small but nothing
is moving. A queue that stores each item's queue time (the dispatch queue, the search queues, the downloader's guild
queues) reports it exactly. A queue that stores none (a Redis list of JSON results or commands, an in-process
`asyncio.Queue`) reports how long its poller has watched the same item at the head (`queue_depth.HeadAges`): exact for a
consumer that has stopped, which is what the metric is for, and short by at most what the head had already waited when
the pod started, since a restart forgets it.

Both are single instruments per process whose callbacks walk the queues registered through
`discord_core.utils.queue_depth.publish_queue_depth`; a queue that is not registered in a process leaves no series, so
absence means "not held here".

### More than one replica

The dispatcher's `dispatch` and `delete_schedule` queues live in Redis and are read whole by every dispatcher pod: each
replica polls the same keys and reports the same numbers. Any queue gauge polled from shared Redis behaves the same. At N replicas a `sum` over `job` reads N times the depth, and `held` and `queue_oldest_wait_seconds` are
repeated the same way. Aggregate these with `max`, never `sum`:

```promql
max by (queue, state) (queue_depth{job="discord-dispatcher", queue="dispatch"})
max by (queue)        (queue_oldest_wait_seconds{job="discord-dispatcher"})
```

One replica makes `max` and `sum` agree, so a panel or alert written with `max` keeps working when a pod is scaled up
(#1431). Nothing queries the dispatcher's depth yet. Some panels on the downloader, broker and search queues use `sum`
(the search alerts already use `max`); check each before scaling its pod.

## Broker result queue

`queue_depth{queue="download_result"}` is the number of completed download results sitting on the broker's result list,
waiting for its own download-result worker. A sustained non-zero value means that worker (`download_result_worker`) is
falling behind or has stalled; under normal load it drains to zero after each download. The broker's history events
are `queue="history_event"`. The old `result_queue_depth{result_type="download"}` series no longer exists.

## Worker and Server Health Metrics

These metrics show that background loops are active and that HTTP servers are accepting requests. They replaced
`heartbeat{background_job}`, which reported both under one name.

### `worker_healthy`

**Type**: Observable Gauge
**Unit**: dimensionless (1)
**Description**: Whether a background worker is completing iterations
**Labels**: `worker`

`1` while the worker is completing iterations, `0` once it has gone its staleness
window (default 300 s) without a successful one. This is **loop health, not task
liveness** — a loop that keeps erroring stays alive so it can recover, and says
so through this gauge instead of by dying. See
[Background Loop Health](loop_health.md) for the model and its configuration.

The same bit backs the [health server's](health_server.md) `/health` and `/ready`
probes, so this metric and the pod's readiness can never disagree. Every worker registered with
`LOOP_HEALTH` is reported by one gauge per process, which the pod runner publishes as it starts a worker; there is nothing to add per worker.

| `worker` label | Emitted by | Description |
|----------------|------------|-------------|
| `message_dispatcher` | dispatcher pod | Dispatcher worker pool |
| `markov_check` | db pod | Markov producer loop (submits Discord fetch requests) |
| `markov_result` | db pod | Markov dispatch-result consumer |
| `delete_message_check` | dispatcher pod | Message-deletion scan loop; ran in the commands pod (with a `delete_message_result` consumer and its result-queue-depth series) until #1351 |
| `db_backup` | db pod | SQLite backup worker (`backup.enabled`, [db_backup.md](../pods/db_backup.md)): 0 once it has gone three intervals with no completed iteration. Its own report, not proof the object landed; see the doc |
| `cleanup_players` | gateway | Inactive music player cleanup (Music) |
| `download_result_worker` | broker pod | Download result routing (Music); ran in the commands pod as `process_download_results` until #1396 |
| `process_gateway_intents` | gateway | Gateway intent inbox consumer: acts on what other pods ask the gateway to do, e.g. join voice (Music) |
| `youtube_music_search` | search pod | YouTube Music search loop |
| `history_worker` | broker pod | Records played tracks to the db pod (history playlist and analytics); replaced the bot's `post_play_processing` loop |
| `downloader_worker` | downloader pod | Download consumer driver |
| `command_executor` | commands pod | The executor's maintenance pass: lease refresh, guild sweep, reaping |
| `bot` | gateway | The Discord connection: healthy while the bot is connected and ready, and a reconnect that drags on goes stale instead of reading as healthy |
| `search_input_worker` | search pod | The `!play` input worker: expands a search input (a link, a playlist, a search string) into the tracks to queue. Its own entry, so a long expansion does not hide a dead track worker |
| `search_track_worker` | search pod | The `!play` track worker: routes the tracks the input worker has stored. Its own entry, so one dead worker does not read healthy beside a working one |
| `broker_metrics` | broker pod | Poller behind the broker's `queue_depth` (`download_result`, `history_event`) and its entry and bundle gauges |
| `command_metrics` | commands pod | Poller behind `queue_depth{queue="commands"}` |
| `dispatch_metrics` | dispatcher pod | Poller behind `queue_depth` and `queue_oldest_wait_seconds` for `dispatch` and `delete_schedule` |
| `download_metrics` | downloader pod | Poller behind `queue_depth{queue="download"}` |
| `search_metrics` | search pod | Poller behind `queue_depth{queue="search"}` |
| `expansion_metrics` | search pod | Poller behind `queue_depth` for `search_input` and `search_track` |

The `*_metrics` workers are the pollers that refresh the cached gauge values from Redis. They are watched because a
poller that stops refreshing leaves its `queue_depth` frozen at the last value it read, which reads as a healthy,
steady queue.

**Usage**: alert on `worker_healthy{worker="..."} == 0`, with a `for:` window.

**A loop that does not run in a given process emits no series at all**, rather
than a permanent `0`. Absence of a series means "not running here"; a `0` always
means "running here, and wedged". Write alerts against the series that exist
rather than asserting a label set.

### `event_loop_lag_seconds`

**Type**: Observable Gauge
**Unit**: seconds
**Labels**: none

Every pod reports it. A small task sleeps half a second and measures how late the event loop wakes it
(`discord_core/utils/loop_lag.py`, started by `run_loop`). The gauge is the **maximum** lag seen since the last export,
and reading it resets the maximum, so a stall of a few hundred milliseconds shows even though an average would hide it.
`worker_healthy` only notices a loop that has gone a whole staleness window without finishing; this notices sync I/O,
a long CPU burst or a thread holding the GIL.

### `server_up`

**Type**: Observable Gauge
**Unit**: dimensionless (1)
**Labels**: `server`

`1` while the pod's HTTP server is accepting requests, `0` before it serves and once it is draining or stopped. It
is published by every `AiohttpServerBase` with a `SERVER_NAME`, and it is not backed by `LoopHealth`, so it never
gates a probe. A draining server reads `0` by design; it is not an unhealthy worker.

| `server` label | Emitted by |
|----------------|------------|
| `broker_server` | broker pod |
| `commands_server` | commands pod |
| `db_server` | db pod |
| `dispatcher_server` | dispatcher pod |
| `downloader_server` | downloader pod |
| `search_server` | search pod |

## Traces

Traces use the service name configured in `OTEL_SERVICE_NAME`. Each pod sets its own; the gateway pod uses `discord-gateway`.

### Span kinds, and the passes of a loop

| Kind | What it is | Counted by the error-rate alerts |
|------|------------|----------------------------------|
| SERVER | A request arriving at a pod's HTTP server | yes |
| CONSUMER | One item taken off a queue (`queue` says which) | yes |
| CLIENT | A call to another pod or to the object store | no |
| INTERNAL | Everything else | no |

A timer-driven pass of a background loop has no request and no queue item, so it is INTERNAL. It carries
`worker`, the loop's own name as `worker_healthy` reports it, so a dashboard or an alert can tell a pass from the
helper spans around it (the db's store-method spans, say) and line a loop's health up with the passes that failed. A
span with a `worker` attribute is a pass; the spans under it are not marked. The passes today:

| Span | `worker` | Pod |
|------|----------|-----|
| `db.backup.run` | `db_backup` | db |
| `markov.scan` | `markov_check` | db |
| `delete_messages.check` | `delete_message_check` | dispatcher |

`worker` is not yet a span-metrics dimension, so it is on the traces and not on `traces_span_metrics_*` until the
collector's list is extended (docker-apps `monitoring/collector/config.yaml`).
Redis and `requests` calls are traced automatically by the instrumentors, and everything the bot code starts is on the
per-pod pages above. `egress.hostname` / `egress.ip` on `downloader.create_source` need `music.download.egress_probe`
(see the [music docs](../cogs/music.md#egress-exit-attribution)).

## Logs

When OTLP is enabled, logs are forwarded to the configured OTLP log exporter with structured attributes.

### Log Attributes

Logs include OpenTelemetry resource attributes:

- `service.name` - Service name (e.g. `discord-gateway`)
- `service.version` - Bot version (if configured)
- `deployment.environment` - Environment (production, staging, etc.)
- `host.name` - Container/pod hostname
- `process.pid` - Process ID
