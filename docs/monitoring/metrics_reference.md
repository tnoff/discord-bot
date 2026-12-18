# Metrics Reference

Complete reference for all OpenTelemetry metrics exported by the Discord bot.

## Overview

The bot exports metrics in OpenTelemetry format when OTLP is enabled. All metrics are observable gauges unless otherwise noted.

## Measured Metric Census

Every `create_observable_gauge(...)` call site in the tree, resolved
statically rather than re-typed by hand — this is what re-verifies claims
like `message_dispatcher_queue_depth` being unemitted and which pods emit
`heartbeat`, by measurement instead of a one-off grep. See
`ci/_metric_census.py`. The per-metric sections below this one are
still hand-written for the narrative (`Usage`, historical notes); this table
is the cross-check that they haven't drifted on the facts a measurement can
see — name, description, unit, and which pod.

<!-- BEGIN GENERATED(metric-census) by tests/checks/test_metric_census.py. Do not edit this block by hand.
     Regenerate with: UPDATE_METRIC_CENSUS=1 pytest tests/checks/test_metric_census.py -->

| Name | Description | Unit | Pod | Source |
|---|---|---|---|---|
| `broker_bundles` | Active multi-request bundles tracked by the broker | `1` | broker | `discord_broker/workers/broker_metrics.py:76` |
| `broker_entries` | Broker registry entries by zone | `1` | broker | `discord_broker/workers/broker_metrics.py:73` |
| `cache_filesystem_max_bytes` | Max size of cache filesystem | `bytes` | gateway | `discord_gateway/cogs/music.py:238` |
| `cache_filesystem_used_bytes` | Used size of cache filesystem | `bytes` | gateway | `discord_gateway/cogs/music.py:239` |
| `command_queue_depth` | Commands accepted and not yet claimed, over every guild | `1` | commands | `discord_commands/workers/command_metrics.py:86` |
| `command_queue_held` | Commands this pod has claimed and not yet acked | `1` | commands | `discord_commands/workers/command_metrics.py:88` |
| `download_results_processing` | Download results this broker pod holds mid hand-off | `1` | broker | `discord_broker/workers/download_result_worker.py:103` |
| `event_loop_lag_seconds` | Max event-loop wake-up lag since the last export | `s` | core (shared) | `discord_core/utils/loop_lag.py:49` |
| `heartbeat` | Broker HTTP server heartbeat | `1` | broker | `discord_broker/servers/broker_server.py:88` |
| `heartbeat` | Broker download-result worker heartbeat | `1` | broker | `discord_broker/workers/download_result_worker.py:100` |
| `heartbeat` | Broker history worker heartbeat | `1` | broker | `discord_broker/workers/history_worker.py:78` |
| `heartbeat` | Database backup loop heartbeat | `1` | db | `discord_db/workers/backup_loop.py:75` |
| `heartbeat` | Delete message loop heartbeat | `1` | dispatcher | `discord_dispatcher/workers/delete_messages.py:100` |
| `heartbeat` | Download HTTP server heartbeat | `1` | downloader | `discord_core/servers/queue_worker_server.py:76` |
| `heartbeat` | Message dispatcher worker pool heartbeat | `1` | dispatcher | `discord_dispatcher/workers/message_dispatcher.py:347` |
| `heartbeat` | Youtube music search HTTP server heartbeat | `1` | search | `discord_core/servers/queue_worker_server.py:76` |
| `history_event_queue_depth` | Play records waiting for the broker history worker | `1` | broker | `discord_broker/workers/history_worker.py:81` |
| `pod_lifecycle_drain_seconds` | Seconds spent draining, until stopped | `s` | core (shared) | `discord_core/utils/pod_lifecycle.py:112` |
| `pod_lifecycle_phase` | Lifecycle phase: 0 starting, 1 running, 2 draining, 3 closing, 4 stopped | `1` | core (shared) | `discord_core/utils/pod_lifecycle.py:110` |
| `queue_worker_backoff_seconds` | Seconds remaining on the shared YouTube backoff window | `s` | downloader | `discord_core/workers/queue_metrics.py:52` |
| `queue_worker_backoff_seconds` | Seconds remaining on the shared search backoff window | `s` | search | `discord_core/workers/queue_metrics.py:52` |
| `queue_worker_depth` | Pending downloads across all guild queues | `1` | downloader | `discord_core/workers/queue_metrics.py:49` |
| `queue_worker_depth` | Pending searches across all guild queues | `1` | search | `discord_core/workers/queue_metrics.py:49` |
| `queue_worker_failures` | Failures in the shared YouTube failure queue | `1` | downloader | `discord_core/workers/queue_metrics.py:55` |
| `queue_worker_failures` | Failures in the shared search failure queue | `1` | search | `discord_core/workers/queue_metrics.py:55` |
| `result_queue_depth` | Pending results on the broker result queue, by result type | `1` | broker | `discord_broker/workers/broker_metrics.py:70` |
| `seam_contract_breach` | 1 when a peer has been missing a called route longer than the grace window | `1` | core (shared) | `discord_core/clients/seam_contract.py:307` |
| `search_expansion_oldest_waiting_seconds` | Seconds the longest-waiting !play input or track has waited | `s` | search | `discord_search/workers/expansion_metrics.py:45` |
| `search_expansion_queue_depth` | !play inputs and tracks waiting or held by a worker | `1` | search | `discord_search/workers/expansion_metrics.py:43` |
| `voice_sessions` | Voice sessions, by what counted them | `1` | gateway | `discord_gateway/cogs/music.py:234` |

<!-- END GENERATED(metric-census) -->

### Not statically determinable

<!-- BEGIN GENERATED(metric-exempt-appendix) by tests/checks/test_metric_census.py. Do not edit this block by hand.
     Regenerate with: UPDATE_METRIC_CENSUS=1 pytest tests/checks/test_metric_census.py -->

Every `create_observable_gauge(...)` call site this census can't
reduce every argument of to a literal, repo-wide. Each one is a
genuine runtime value (a pod label interpolated into a description,
a for-loop binding `description` across four literal strings), not a
gap in the resolver: see `ci/_otel_resolve.py`.

| Source | Why | Expression |
|---|---|---|
| `discord_core/cli/_lib/worker_pod.py:138` | description not statically determinable | `f'{pod_label} consumer loop heartbeat'` |
| `discord_db/workers/dispatch_loops.py:125` | description not statically determinable | `description` |
| `discord_db/workers/dispatch_loops.py:127` | description not statically determinable | `f'{self.description} dispatch result queue depth'` |
| `discord_gateway/cogs/music.py:250` | description not statically determinable | `description` |

<!-- END GENERATED(metric-exempt-appendix) -->

## Music Player Metrics

> **Status note.** The census above caught these sections describing
> **pre-rename** metric names and shapes — `MetricNaming`'s docstring dates
> the real rename 2026-09-17 and these were never updated to match. The real
> names today: `music.active_players` is `voice_sessions` (one gauge, a
> `tracked_by` label of `player`/`voice_client` distinguishes the two
> counting methods described below, not a per-guild `guild_id` label alone);
> `music.multirequest_bundles` is `broker_bundles`, now emitted by the
> **broker** pod, not the bot; `music.cache_filesystem_max`/`_used` are
> `cache_filesystem_max_bytes`/`cache_filesystem_used_bytes`;
> `music.download_result_queue_depth` is `result_queue_depth` with
> `result_type="download"` (the search-result series is gone). The **mechanism** described in each section below (why the zero
> matters, the `tracked_by` disagreement signal, the scoping caveats) is
> still accurate — only the names and the one-name-per-concept shape are
> stale. Not reconciled in this pass; flagged rather than rewritten so the
> mechanism notes don't get silently altered along with the names.

These metrics are exported by the Music cog when enabled.

### `music.active_players`

**Type**: Observable Gauge
**Unit**: players
**Description**: Number of active music players (one per guild)
**Labels**:
- `guild_id` (string) - Discord guild ID

**Usage**: Monitor active voice connections and player usage across guilds.

### `music.multirequest_bundles`

**Type**: Observable Gauge
**Unit**: bundles
**Description**: Number of active multi-request bundles (batch playlist/album downloads)
**Labels**:
- `guild_id` (string) - Discord guild ID

**Usage**: Track ongoing batch operations for playlists/albums.

### `music.cache_filesystem_max`

**Type**: Observable Gauge
**Unit**: bytes
**Description**: Total size of the cache filesystem
**Labels**: None

**Usage**: Monitor available storage for cache.

### `music.cache_filesystem_used`

**Type**: Observable Gauge
**Unit**: bytes
**Description**: Used size of the cache filesystem
**Labels**: None

**Usage**: Monitor cache disk usage.

### `music.download_result_queue_depth`

**Type**: Observable Gauge
**Unit**: dimensionless (1)
**Description**: Completed download results sitting on the broker's result list,
waiting for the broker's own download-result worker to claim them (`result_queue_depth{result_type="download"}`)
**Emitted by**: the broker pod (`cli/broker.py` → `BrokerMetrics`), from a
background poller — the queue lives in Redis and an observable-gauge callback is
synchronous, so it reads a cached value refreshed every 15s
**Labels**:
- `background_job` = `broker`

**Usage**: A sustained non-zero value means the broker's download-result worker
(`download_result_worker`) is falling behind or has stalled. Under normal load this drains
to zero quickly after each download completes. The `result_type="search"` series is gone: the search
pod routes its own resolved searches, and the search-result queue left with API v1 (#1396).

The bot pod used to publish this same metric with
`background_job="process_download_results"`, reading a queue that only ever
existed in single-process mode — under HA that series was a permanent, confident
`0` sitting next to the broker's real one. It was removed with the broker
dual-path collapse (projects/discord-bot-ha-only); **scope any query for this
metric to `job="discord-broker"` or to `background_job="broker"`**, not to the
bare metric name.

## MessageDispatcher Metrics

### `message_dispatcher_queue_depth`

**Status**: Planned — **not currently emitted**. The work queue is a single
priority queue (a Redis sorted set), not a set
of per-guild queues, so there is no per-guild breakdown to label, and an
observable-gauge callback (synchronous) cannot read the Redis depth without an
async poller. Tracked for a follow-up that adds a `depth()` to the `WorkQueue`
interface plus a background poller; until then, dispatcher backlog is inferred
from the worker `heartbeat` signal.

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

## Configuration-Dependent Metrics

Some metrics are only exported when certain features are enabled:

| Metric | Required Config | Required Feature |
|--------|----------------|------------------|
| `music.*` | `include.music: true` | Music cog enabled |
| `heartbeat` | N/A | Cog-specific (varies) |
| `music.cache_filesystem_*` | Music cog + filesystem cache | Download directory configured |

## Metric Cardinality

Be aware of metrics with potentially high cardinality:

| Metric | Label | Cardinality | Notes |
|--------|-------|-------------|-------|
| `music.active_players` | `guild_id` | # of guilds bot is in | Can be 100s-1000s |
| `music.multirequest_bundles` | `guild_id` | # of guilds bot is in | Can be 100s-1000s |

High cardinality can impact metrics backend performance. Consider:

- Aggregating `guild_id` metrics in queries rather than storing all values
- Using recording rules in Prometheus to pre-aggregate high-cardinality metrics
- Filtering to specific guilds of interest

## Traces

The bot also exports distributed traces for:

- **Discord Commands** - Command execution with duration and status
- **Database Queries** - SQLAlchemy queries with SQL comments
- **HTTP Requests** - Outbound requests (YouTube, Spotify APIs, etc.)
- **Background Jobs** - Async task execution

Traces use the service name configured in `OTEL_SERVICE_NAME`. Each pod sets its own; the gateway pod uses `discord-gateway`.

### Trace Attributes

Common trace attributes:

- `retry_count` - Number of retries for the operation
- `background_job` - Boolean indicating if operation is a background task
- `guild_id` - Discord guild context
- `user_id` - Discord user context
- `channel_id` - Discord channel context
- `egress.hostname` / `egress.ip` - Live VPN/proxy exit a download left from, on `downloader.create_source` spans (or `unknown`); requires `music.download.egress_probe` (see [music docs](../music.md#egress-exit-attribution))

## Logs

When OTLP is enabled, logs are forwarded to the configured OTLP log exporter with structured attributes.

### Log Attributes

Logs include OpenTelemetry resource attributes:

- `service.name` - Service name (e.g. `discord-gateway`)
- `service.version` - Bot version (if configured)
- `deployment.environment` - Environment (production, staging, etc.)
- `host.name` - Container/pod hostname
- `process.pid` - Process ID
