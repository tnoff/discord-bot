# Changelog

## [3.6.47] - 2027-01-02

### Changed

- Stop answering `/v3/database/playlist/...`: the `_legacy_guild` wrapper and the `_read_body` override that read a missing `guild_id` as guild 0 are removed. A row-id playlist route needs `guild_id` at `/v4`, the only spelling left (#1431).

## [3.6.46] - 2027-01-02

### Changed

- Bumped tnoff/dappertable to v1.1.19

## [3.6.45] - 2027-01-02

### Changed

- Pin discord_core to core-v3.112.0: the dispatch client posts one guild's sends and deletes one after another, and the dispatch queue no longer ties within a millisecond, so a command's messages keep their order (#1431).

## [3.6.44] - 2027-01-01

### Changed

- Pin discord_core to core-v3.111.0: the db answers `/v4` (`guild_id` required on the ten row-id playlist routes) beside `/v3`; every other pod calls `/v4` (#1431).

## [3.6.43] - 2027-01-01

### Changed

- Answers the ten playlist routes keyed by a row id at `/v3` as routes of their own, where `guild_id` stays optional, beside `/v4`, where it is required (core 3.111.0, #1431). A `/v3` request that names no guild is served as for a row that is not there. Tolerates the core it is still pinned to, which has no `/v3` group.

## [3.6.42] - 2027-01-01

### Changed

- The playlist calls keyed by a row id (`get_playlist`, `delete_playlist`, `rename_playlist`, `mark_queued`, `get_playlist_size`, `list_items`, `add_items`, `delete_item`, `delete_item_by_index`, `record_history_item`) now require `guild_id`: the store treats a row of another guild as not there, and a call that names no guild is no longer served (#1431).

## [3.6.41] - 2027-01-01

### Changed

- Pin core 3.110.0. general.database_shard_id and database_shard_count make the pod one shard of a sharded db: it answers a request for another shard's guild with a typed wrong-shard error, refuses to start on a database that holds another shard's guilds, and prefixes its backup keys with its shard. Unchanged at the default of one shard.

## [3.6.40] - 2027-01-01

### Changed

- Run `apt-get upgrade` in the image so Debian security fixes published after the base tag was built are included.

## [3.6.39] - 2027-01-01

### Changed

- Pin core 3.109.0. main() calls load_pod_config instead of repeating enable_request_spans and parse_and_validate_config.

## [3.6.38] - 2027-01-01

### Changed

- Pin core 3.108.0. The health-server check and the bind address come from the shared helpers.

## [3.6.37] - 2027-01-01

### Changed

- Point the docstrings and comments at the cog docs under docs/cogs/ (the per-cog pages moved there); no behaviour change.

## [3.6.36] - 2026-12-31

### Changed

- Pin discord_core to core-v3.107.0. The playlist routes keyed by a row id take an optional `guild_id`: a row of another guild is treated as not there (None, False, 0, or nothing), and nothing is read or written; a call without one is as before. `delete_playlist` now looks the playlist up before it clears its items (#1431).

## [3.6.35] - 2026-12-31

### Changed

- Pin discord_core to core-v3.106.0 (shard support for the dispatcher work queue, off until configured; take_payload removed).

## [3.6.34] - 2026-12-30

### Changed

- Pin discord_core to core-v3.104.0 (claims: a request that keeps killing its pod is dropped and reported, pops claim before they remove).

## [3.6.33] - 2026-12-29

### Changed

- Pin discord_core to core-v3.103.1 (a dispatcher take refuses a guild a worker already holds).

## [3.6.32] - 2026-12-29

### Changed

- The pod disposes its database engine in CLOSING, on the event loop that owns its pooled connections, instead of after the loop has returned, so a pod roll closes them cleanly rather than relying on the post-exit release (#1254).

## [3.6.31] - 2026-12-29

### Changed

- Creating a playlist whose name is taken answers 409 with a plain sentence instead of a 200 envelope carrying the raw SQLAlchemy error. A 409 is the caller's answer, so it is not an error span and not retried; any other store failure is unchanged (#1254).

## [3.6.30] - 2026-12-29

### Changed

- The pass spans of the db's loops (`db.backup.run`, `markov.scan`) carry `worker`, the loop's own name as `worker_healthy` reports it, so a dashboard or alert can tell a loop pass from a helper span and line it up with the loop's health (#1254).

## [3.6.29] - 2026-12-29

### Changed

- Pins discord_core 3.103.0 (adds ClaimedPops, RedisClaimMixin and the search worker's holding/reap_claims hooks, #1609).

## [3.6.28] - 2026-12-29

### Changed

- The manifest declares `s3_client.upload_file_async` and `s3_client.head_object_async` (the SQLite backup and its read-back), observed by a test over the real client, and no longer ignores the `s3_client` scope (#1254).

## [3.6.27] - 2026-12-29

### Changed

- Pins discord_core 3.101.0, which keeps the dispatch worker's taken item in flight so a hard kill repeats it instead of losing it (#1609).

## [3.6.26] - 2026-12-29

### Changed

- Pins `discord_core` 3.100.0, which retires the broker's `/v2` and drops the `seam_response_invalid` counter (#1254).

## [3.6.25] - 2026-12-28

### Changed

- Moves to core 3.99.0, which fences the dispatch queue's lane holds and bundle locks (#1431).

## [3.6.24] - 2026-12-28

### Changed

- Pins `discord_core` 3.97.0, which moves the broker's API to `/v3` beside `/v2` (#1254).

## [3.6.23] - 2026-12-28

### Changed

- Bumped tnoff/dappertable to v1.1.18

## [3.6.22] - 2026-12-28

### Changed

- Every SQLite backup is now read back after the upload: a HEAD of the key must find an object of the size uploaded, otherwise the run fails with an ERROR `db.backup.run` span. An upload the store accepted but did not keep is no longer reported as a good backup, which is what the external freshness CronJob was there to catch.

## [3.6.21] - 2026-12-28

### Changed

- Moves to core 3.96.0, which retires the db API's `/v2` and the `video_cache` catalog routes (#1571).

## [3.6.20] - 2026-12-28

### Changed

- Drop the `video_cache` and `video_cache_guild` tables, their ORM models and the helpers behind them (migration `d4a8c1e6b937`, a contract step): the broker finds a cached song by its manifest and the db keeps only `video_cache_link` (#1571). Roll the release that retired `/v2` first, and run this one under the Recreate strategy.

## [3.6.19] - 2026-12-28

### Changed

- Stop serving the six `video_cache` catalog routes at `/v2`, and drop the catalog methods of `VideoCacheClient`: nothing calls them since the broker moved to manifests (#1571). The tables and their ORM models go in a later release.

## [3.6.18] - 2026-12-27

### Changed

- Moves to core 3.95.0: serves the link routes at `/v3` and the six `video_cache` catalog routes at `/v2` only, until `/v2` is retired (#1571).

## [3.6.17] - 2026-12-27

### Changed

- Pinned s3-client 0.6.2, which ends the span of a read of a missing object OK with `found` false instead of ERROR, so a cache miss no longer counts as a failed S3 call.

## [3.6.16] - 2026-12-27

### Changed

- Serve the `video_cache` catalog routes at `/v2` beside the link routes at `/v3`, as core now defines them (#1571). No change against the core this pod is pinned to.

## [3.6.15] - 2026-12-27

### Changed

- Pinned `discord_core` 3.94.0, which adds the database API's cache link routes (#1571).

## [3.6.14] - 2026-12-27

### Changed

- The db server has handlers for the cache link routes (`touch_link`, `evict_links`, `links_exist`, `remove_links`), served once the pinned core declares them (#1571). The store methods behind them follow in the pin-bump release; until then the routes are not served.

## [3.6.13] - 2026-12-27

### Changed

- Pins `discord_core` 3.92.0, which moves the search pod's API to `/v4` beside `/v3` (#1254).

## [3.6.12] - 2026-12-27

### Changed

- Pins `discord_core` 3.90.0, which moves the search pod's API to `/v3` beside `/v2` (#1254).

## [3.6.11] - 2026-12-26

### Changed

- Pin discord_core 3.88.0, which drops the `queue_worker_*` gauges from the shared queue poller (#1254).

## [3.6.10] - 2026-12-25

### Changed

- The manifest names the queue and workers prod emits: `markov_result` for the result queue and `markov_check`/`markov_result` for the worker loops, in place of the `cog_*` names the tests had used. The markov result consumer spans carry the same queue name. `GET unmatched` is documented (#1254).

## [3.6.9] - 2026-12-25

### Changed

- Pins `discord_core` 3.87.0: the `http.client.*` metrics no longer carry the peer's host label (#1254).

## [3.6.8] - 2026-12-24

### Changed

- Pins `discord_core` 3.86.0, which no longer has the peer route check or `GET /_contract/routes` (#1254). The manifest and telemetry page document `event_loop_lag_seconds`, which a test of the pod's own `run_loop` now exports.

## [3.6.7] - 2026-12-24

### Changed

- No longer starts the peer route check or serves `GET /_contract/routes`, and passes no `seam_contract` to its clients (#1254). The `seam_contract_breach` metric is no longer emitted.

## [3.6.6] - 2026-12-24

### Changed

- Pins `s3-client` 0.6.1: every `s3_client` span ends OK, or ERROR `cancelled` when the call is cancelled, instead of UNSET (#1254).

## [3.6.5] - 2026-12-24

### Changed

- A held loop lease is refused without an insert (#1254). The backup loop asks for its lease every tick and the claim stands for the whole interval, so each tick after the first updated nothing and then inserted into a row that already existed; the primary key refused it, which was an ERROR `INSERT` span and an ERROR `sql_retry.retry_db_command` span, around 720 a week. The lease now looks for the row first and answers False when it is there; the insert remains for two replicas racing on a missing row. The manifest documents the dispatch client's `dispatch_client.fetch_history` and `dispatch_client.fetch_emojis` spans and the `/v1/dispatch` client spans this pod emits, which a new test exercises against a stand-in dispatcher.

## [3.6.4] - 2026-12-24

### Changed

- Pins `discord_core` 3.85.0: a cancelled span ends ERROR with the description `cancelled` instead of UNSET (#1254).

## [3.6.3] - 2026-12-23

### Changed

- Reports `queue_oldest_wait_seconds` for the result queue, from how long its head has been watched (#1254).

## [3.6.2] - 2026-12-23

### Changed

- The SQLite backup no longer takes the database out of service when it stalls (#1254). `db_backup` registers as a non-gating loop (core 3.82.0): a backup that has missed three intervals still reads `stalled` on `worker_healthy` and in the probe payload, so it can alert, but it no longer fails `/health` or `/ready`, which used to 503 the pod out of its Service and restart it (after 18 h of failed backups). The markov loops stay gating, as a core service; their docstring, which said they never gate, is corrected.

## [3.6.1] - 2026-12-23

### Changed

- Pins discord-core 3.81.0 (the dispatch queue's depth reporting, which this pod does not use) so every pod runs one core (#1254).

## [3.6.0] - 2026-12-23

### Changed

- Writes take turns, and a guild has one row (#1254). Every write method of the playlist, markov, guild-analytics and video-cache stores now holds one pod-wide `WriteGate` from its first read to its commit, so a read-check-write is a unit. A probe that ran twenty at once had stored 19 items in a playlist capped at 5, 15 history playlists for one guild, 15 `guild` rows for one guild id (its play totals then split across them) and 19 raw constraint errors for a duplicate add; those now come out as the cap, one playlist, one row, and DUPLICATE outcomes. Migration `a7c4e9d21b86` adds unique indexes on `guild.server_id` and `server_video_analytics.guild_id` (the live database has no duplicates), and a first touch that loses a race to another request uses the row that won.

## [3.5.16] - 2026-12-23

### Changed

- Bump discord_core to 3.80.0 (the dispatch queue is one queue per guild); nothing in this pod changes (#1254).

## [3.5.15] - 2026-12-23

### Changed

- Pinned to core 3.79.0, which adds `consumer_span(parent=)` and `MediaRequest.trace_parent` (#1254).

## [3.5.14] - 2026-12-22

### Changed

- A markov scan is one span, `markov.scan`, with every channel check and the prune under it. The channel checks and the prune were spans with nothing joining them. A scan another replica holds the lease for opens none (#1254).

## [3.5.13] - 2026-12-22

### Changed

- A store failure marks the request's span ERROR. The response is still the 200 with an error envelope callers parse, so before this the server error rate never saw a failing store. The markov result handlers are opened through `consumer_span` and say their queue (#1254).
- Pins discord-core 3.78.0.

## [3.5.12] - 2026-12-22

### Changed

- The telemetry manifest and docs list the `{METHOD} unmatched` server span that core 3.78.0 opens for a request that matched no route (#1254).

## [3.5.11] - 2026-12-22

### Changed

- Pin discord-core to 3.77.0 (#1254).

## [3.5.10] - 2026-12-22

### Changed

- The telemetry manifest and docs now list all 29 routes the database server serves (it listed two): every route is sent once in `tests/servers/test_database_server_routes.py` (#1254).

## [3.5.9] - 2026-12-22

### Changed

- Pin discord-core to 3.76.0, which drops the unused `worker_pod_main_loop` (#1254).

## [3.5.8] - 2026-12-22

### Changed

- Pins core 3.75.0, and the pod names itself on the lifecycle before it migrates the database, so the migrations read as STARTING instead of as no pod at all (#1254).

## [3.5.7] - 2026-12-22

### Changed

- Documents the pod runner's ERROR log (a server or worker that dies ends the pod), which the new core logs and a test of this pod exercises (#1254).

## [3.5.6] - 2026-12-22

### Changed

- Pin discord-core to 3.74.0: liveness pings Redis, `/ready` waits for tracked servers, `pod_ready_check` carries a `probe` label.

## [3.5.5] - 2026-12-22

### Changed

- Pinned `discord_core` to 3.72.0 (#1254).

## [3.5.4] - 2026-12-21

### Changed

- Pins core 3.71.0 (#1254).

## [3.5.3] - 2026-12-21

### Changed

- Pins core 3.70.0: the `api_requests` counter and `pod_lifecycle_drain_seconds` are gone from this pod's metrics (request counts come from the span metrics, `traces_span_metrics_calls`; a drain's length from `pod_lifecycle_phase`). See #1254.

## [3.5.2] - 2026-12-21

### Changed

- Pins core 3.69.0. Calls to a peer have one CLIENT span, named by route like the peer's request span and its parent (`enable_request_spans()` at startup). The HTTP server's requests each get one SERVER span from the base, named `{METHOD} {route}` with `http.route` and `api_version`; handlers no longer open their own SERVER spans (the `broker.checkout`-style names are gone). See #1254.

## [3.5.1] - 2026-12-20

### Changed

- Drops the gauges the shared families replaced: the `heartbeat` calls and descriptions go (`worker_healthy`/`server_up` stay), and the pod's per-queue depth gauges go where `queue_depth` already reports them. Pins core 3.65.0. See #1254.

## [3.5.0] - 2026-12-20

### Changed

- Reports its queue depth on the shared `queue_depth{queue, state}` family (and its oldest wait on `queue_oldest_wait_seconds` where it has one), beside the gauge it emits today. Pins core 3.64.0. See #1254.

## [3.4.36] - 2026-12-20

### Changed

- Declared the service name this pod's telemetry is emitted under (`service:`) in telemetry.yaml; no runtime change

## [3.4.35] - 2026-12-20

### Changed

- Pins discord-core to core-v3.63.0, which fixes `worker_healthy` reporting only the first worker registered in a process. See #1254.

## [3.4.34] - 2026-12-20

### Changed

- Pins discord-core to core-v3.62.0. The loops publish `worker_healthy` next to `heartbeat`, and `DatabaseHttpServer` publishes `server_up`. `heartbeat` keeps emitting until the dashboards and alerts have moved. See #1254.

## [3.4.33] - 2026-12-20

### Changed

- The db pod now starts, drains and closes through core's `run_pod`. On SIGTERM the HTTP server refuses new requests and the markov and backup loops stop taking work in one step, and the pod waits for each loop to stop (within its drain budget) before it closes the dispatcher client; before, the loops stopped first and the server drained after them. The loops still register their own loop health and heartbeat, and neither gates a probe. `DatabaseHttpServer` now publishes the server-up gauge (`heartbeat{background_job="db_server"}`), which this pod did not have. The pod's `pod` label on `pod_lifecycle_phase`, `pod_lifecycle_drain_seconds` and the readiness probe is now `db` (it was `database`) so it matches the `job` label, `discord-db`. See #1254.

## [3.4.32] - 2026-12-20

### Changed

- Pin discord-core to core-v3.61.0 (`Worker.watched` and `Worker.stop` in `run_pod`). See #1254.

## [3.4.31] - 2026-12-20

### Changed

- Pin discord-core to core-v3.60.0 (`run_pod`, `Worker`, the server-up gauge in `AiohttpServerBase`, `PodName`). See #1254.

## [3.4.30] - 2026-12-19

### Changed

- Documented the heartbeat and pod lifecycle gauges in telemetry.yaml now that the plugin reads gauges after every test; no runtime change

## [3.4.29] - 2026-12-19

### Changed

- Added telemetry.yaml, the manifest the pod's tests are checked against (otel-contract); no runtime change

## [3.4.28] - 2026-12-19

### Changed

- Installed s3-client with its otel extra (s3_client.<call> CLIENT spans) and moved the discord-core pin to core-v3.59.2, which pins the opentelemetry-sdk 1.46.2 the extra needs

## [3.4.27] - 2026-12-19

### Changed

- Bumped tnoff/s3-client to v0.6.0

## [3.4.26] - 2026-12-19

### Changed

- Bumped tnoff/discord-bot to v3.59.1

## [3.4.25] - 2026-12-18

### Changed

- `db.video_cache.ready_remove` spans now say what a pass did: `db.video_cache.guilds`, `guilds_over_limit`, `links_dropped`, `rows_flagged` and `legacy_rows_flagged`, so one busy guild shows up as one guild dropping many links. `db.guild_analytics_store.record_play` spans carry `cache_hit`; add `cache_hit` to the collector's spanmetrics dimensions to get a cache hit rate from `traces_span_metrics_calls`.

## [3.4.24] - 2026-12-18

### Changed

- The video cache now evicts per guild (#1470). A new `video_cache_guild` table links each guild to the shared cached videos it has used, and `max_cache_files` and `max_cache_size_mb` apply to each guild's own links, so a busy guild no longer pushes other guilds' entries out. A video is flagged for deletion once no guild links to it. Rows cataloged before the table existed have no link: a guild adopts one the next time it uses it, and the rest age out under the old limits across all of them. Run the migration (`f3a9d2c4b681`) before the new pod; it only adds a table.

## [3.4.23] - 2026-12-18

### Changed

- Pin discord-core to core-v3.59.0 (the pod exports `pod_lifecycle_drain_seconds`). No behaviour change here. See #1349.

## [3.4.22] - 2026-12-18

### Changed

- Pin discord-core to core-v3.58.0 (`bot_lifecycle` can drive the pod lifecycle). No behaviour change here. See #1349.

## [3.4.21] - 2026-12-17

### Changed

- Put the db pod on the pod lifecycle: it begins as `database` (the name its health server files `pod_ready_check` under), is `RUNNING` once its loops and servers are up, `DRAINING` from the first step of shutdown while the loops and the backup worker stop and the HTTP server drains (the order is unchanged: loops first, so no write is half done when the server drains), `CLOSING` while the dispatcher client closes, and `STOPPED` at the end. The phase is exported as `pod_lifecycle_phase{pod="database"}`. The markov loops and the backup worker no longer mark themselves stopped; the pod's drain does, for the probe and the heartbeat gauge alike. See #1349.

## [3.4.20] - 2026-12-17

### Changed

- Pinned core-v3.57.0, in which a draining pod's loops read as stopped for the probe and the heartbeat alike. No change in this pod yet. See #1349.

## [3.4.19] - 2026-12-17

### Changed

- Pinned core-v3.56.0, which adds the pod lifecycle (`POD_LIFECYCLE`). No change in this pod yet. See #1349.

## [3.4.18] - 2026-12-17

### Changed

- Pinned core-v3.55.0, which adds the public `drain_tasks` helper. No change in this pod. See #1349.

## [3.4.17] - 2026-12-17

### Changed

- Added the optional `backup.key` to the SQLite backup worker: set, every backup overwrites that one object (the bucket's object versioning keeps the history) instead of writing a new `<UTC timestamp>.sqlite.gz` each time. Unset, nothing changes. The staged copy is now named independently of the key.

## [3.4.16] - 2026-12-17

### Changed

- Added an in-pod SQLite backup worker (`backup.enabled`, #1321): every `backup.interval_seconds` (default 6 hours) it takes a consistent online copy, integrity-checks and gzips it, and uploads `<UTC timestamp>.sqlite.gz` to `backup.bucket` through s3-client, one replica per interval under a `loop_lease` row. It replaces the nightly CronJob that had to share the pod's volume, never affects the probes, and reports through `heartbeat{background_job="db_backup"}`. Adds the s3-client dependency.

## [3.4.15] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.54.0, which adds the `event_loop_lag_seconds` gauge: the max asyncio event-loop wake-up lag per export window.

## [3.4.14] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.1, which keeps wake-signal waits under the Redis socket timeout.

## [3.4.13] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.0.

## [3.4.12] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.52.0.

## [3.4.11] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.51.0.

## [3.4.10] - 2026-12-15

### Changed

- Bumped tnoff/discord-bot to v3.50.1

## [3.4.9] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.50.0 (the `/v1` APIs of the broker, downloader and search pods are retired).

## [3.4.8] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.49.0 (broker, downloader and search APIs are on `/v2`; clients call `/v2`, and the broker, downloader and search pods answer `/v1` and `/v2`).

## [3.4.7] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.48.0 (drops the broker client's `next_result`; nothing reads download results back any more).

## [3.4.6] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.47.1 (drops the 1Hz status poller and the broker client's search-result calls).

## [3.4.5] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.46.0 (database API /v1 retired).

## [3.4.4] - 2026-12-13

### Changed

- Stop serving the four markov routes the loop used to call (`list_channels`, `reset_channel`, `save_messages`, `prune_relations_before`), and with them `/v1`; the loop writes through the local client (#1358).

## [3.4.3] - 2026-12-13

### Changed

- Pinned discord-core to core-v3.45.0 (database API v2). Logs through the 'main' logger so the server's lines reach Loki.

## [3.4.2] - 2026-12-13

### Changed

- The database server answers the four markov routes `/v2` dropped (`list_channels`, `reset_channel`, `save_messages`, `prune_relations_before`) at `/v1` as their own routes, and binds only the routes the registry still lists for the group. It holds on either side of the core pin that moves them (#1358).

## [3.4.1] - 2026-12-13

### Changed

- Logs the entrypoint, and the markov loop it hands the logger to, through the `main` logger. The OTLP log handler hangs off `main`, so the module-named logger the pod used never reached Loki: the "Main ::" lines and every loop log line, including fetch errors, were missing from Grafana (#1358).

## [3.4.0] - 2026-12-13

### Changed

- Runs the markov history loop in the db pod (#1358). It asks the dispatcher for guild emojis and channel history and writes the messages through the pod's own `MarkovClient`, with no HTTP hop to itself. Off unless `general.include.markov` is set; `general.dispatch_http_url` is required only then. A `loop_lease` table (new migration `e2b7c9a15f30`) lets one replica run each scan, since the pod has no Redis. The loop reports a heartbeat but never gates the pod's probes. Roll out with the loop off here, remove it from the commands pod, then turn it on here: two loops would count the same words twice.

## [3.3.30] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.4

## [3.3.29] - 2026-12-12

### Changed

- Bumped tnoff/dappertable to v1.1.16

## [3.3.28] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.3

## [3.3.27] - 2026-12-11

### Changed

- Pins core-v3.44.0 (#1356).

## [3.3.26] - 2026-12-10

### Changed

- Bumped discord_core to core-v3.43.0

## [3.3.25] - 2026-12-10

### Changed

- Bumped tnoff/discord-bot to v3.42.0

## [3.3.24] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.41.0

## [3.3.23] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.40.3

## [3.3.22] - 2026-12-07

### Changed

- Bumped sqlalchemy to v2.1.10

## [3.3.21] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.40.0

## [3.3.20] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.39.0

## [3.3.19] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.38.0

## [3.3.18] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.37.0

## [3.3.17] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.36.0

## [3.3.16] - 2026-11-30

### Changed

- Bumped tnoff/discord-bot to v3.35.0

## [3.3.15] - 2026-11-29

### Changed

- Bumped tnoff/discord-bot to v3.34.0

## [3.3.14] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.1

## [3.3.13] - 2026-11-28

### Changed

- Bumped tnoff/dappertable to v1.1.15

## [3.3.10] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.0

## [3.3.9] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.32.0

## [3.3.8] - 2026-11-27

### Changed

- Bumped tnoff/discord-bot to v3.31.0

## [3.3.7] - 2026-11-26

### Changed

- Bumped tnoff/dappertable to v1.1.14

## [3.3.6] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.30.0

## [3.3.5] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.29.0

## [3.3.4] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.28.0

## [3.3.3] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.27.0

## [3.3.2] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.26.0

## [3.3.1] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.25.0

## [3.3.0] - 2026-11-25

### Changed

- Spans are now named after this pod: `music.video_cache.*`, `music.playlist_store.*`, `music.guild_analytics_store.*` and `markov.store.*` became `db.video_cache.*`, `db.playlist_store.*`, `db.guild_analytics_store.*` and `db.markov_store.*`. `sql_retry.*` is unchanged: it is the span between a route's SERVER span and the SQLAlchemy spans below it, and a collector filter dropping it once severed every trace this pod produced.

## [3.2.7] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.24.1

## [3.2.6] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.24.0

## [3.2.5] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.23.8

## [3.2.4] - 2026-11-24

### Changed

- Bumped sqlalchemy to v2.1.9

## [3.2.3] - 2026-11-20

### Changed

- Added tests for setup_db with no DSN and both dispose_db_engine branches

## [3.2.2] - 2026-11-10

### Changed

- Bumped tnoff/discord-bot to v3.23.3

## [3.2.1] - 2026-11-09

### Changed

- Bumped sqlalchemy to v2.1.8

## [3.2.0] - 2026-11-06

### Changed

- Bumped the discord_core pin to core-v3.23.0. `remove_video_cache` also drops catalog rows by object key (`base_paths`), for the broker evicting a cached object whose bytes fail their digest. Deploy this before the broker that sends it.

## [3.1.26] - 2026-11-05

### Changed

- Bumped the discord_core pin to core-v3.22.4: a lost-fragment yt-dlp failure counts as a known transient, and the VideoCacheStore protocol declares `ready_remove(evict_all)`.

## [3.1.25] - 2026-11-04

### Changed

- Moved the test code that several test modules each carried a copy of into shared helpers, so the tests no longer need the `duplicate-code` pylint suppression.

## [3.1.24] - 2026-11-03

### Changed

- Removed pylint suppressions that suppress nothing (`--enable=useless-suppression` is clean) or repeat what `.pylintrc` already disables, and hoisted the local imports into the module headers.

## [3.1.23] - 2026-11-03

### Changed

- Bumped the discord_core pin to core-v3.22.0, which lets an object key carry a content digest that `get_file` and `upload_file` verify.

## [3.1.22] - 2026-11-03

### Changed

- Bumped tnoff/discord-bot to v3.21.3

## [3.1.21] - 2026-11-03

### Changed

- Bumped tnoff/dappertable to v1.1.13

## [3.1.20] - 2026-11-01

### Changed

- `ready_remove` accepts `evict_all`, which flags every video-cache row for deletion regardless of the count and size limits. It is the db side of `discord-broker --flush-cache`.

## [3.1.19] - 2026-11-01

### Changed

- Bump the `discord_core` pin to core-v3.18.0: the dispatch seam's route check now includes the guild-roles routes, so this pod expects the dispatcher to serve them (it has since #1166). The pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.1.18] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.17.0, which adds the guild-roles contract (#1030). Nothing in this pod uses it yet; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.1.17] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.15.0: no behavior change for this pod. The release only adds the guild-teardown route to the commands seam; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.1.16] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.1: no behavior change for this pod. The release changes the Redis pods' health endpoint, which this pod does not use; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.1.15] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.0 (#1030): the guild-teardown contract (`HttpCommandsClient.teardown_guild`) is available to the commands pod and the gateway.

## [3.1.14] - 2026-10-28

### Changed

- Instrument SQLAlchemy with `skip_dep_check=True`: the OpenTelemetry instrumentor caps SQLAlchemy at < 2.1.0, so on 2.1.x it instrumented nothing and the db pod emitted no SQL spans. A test now runs a query and asserts a span is exported. Drop the flag once an instrumentor release lifts the cap.

## [3.1.13] - 2026-10-28

### Changed

- Bump the `discord_core` pin to core-v3.13.0 (#1030): `playlist.queue` carries its shuffle and count arguments (`PlaylistQueueArgs`).

## [3.1.12] - 2026-10-28

### Changed

- Add a CI guard that fails a new Alembic revision which drops, renames or alters schema unless it declares `CONTRACT_STEP`, so a rolling update never runs the old pod against a schema it cannot read.

## [3.1.11] - 2026-10-27

### Changed

- Bump the `discord_core` pin to core-v3.12.0 (#1030): the shared music clients, `TrackQueuer` and the `PlayerGateway` Protocol are available to the commands pod.

## [3.1.10] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.11.0 (#1030): the playlist store and `playlist_public_view` are available to the commands pod.

## [3.1.9] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.10.0 (#1030): the markov store and `markov.on` arguments are available to the commands pod.

## [3.1.8] - 2026-10-25

### Changed

- Bumped alembic to v1.20.1

## [3.1.7] - 2026-10-25

### Changed

- Bumped sqlalchemy to v2.1.6

## [3.1.6] - 2026-10-25

### Changed

- Bumped tnoff/dappertable to v1.1.12

## [3.1.5] - 2026-10-23

### Changed

- Bump the `discord_core` pin to core-v3.9.0 (#1030): loops can treat a peer outage as non-fatal to liveness.

## [3.1.4] - 2026-10-22

### Changed

- Bump the `discord_core` pin to core-v3.8.0 (#1030, Phase 2): the commands route is part of the peer route check.

## [3.1.3] - 2026-10-21

### Changed

- Bump the discord_core pin to 3.7.0, which adds the commands contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.1.2] - 2026-10-21

### Changed

- Bumped tnoff/dappertable to v1.1.11

## [3.1.1] - 2026-10-21

### Changed

- Bumped sqlalchemy to v2.1.5

## [3.1.0] - 2026-10-20

### Changed

- Changed the supported Python floor to 3.13 (3.11 and 3.12 dropped): tox now runs py313-py315 with pylint and bandit on 3.15, and requires-python is >=3.13 (tox and Dockerfiles are repo-wide)

## [3.0.14] - 2026-10-20

### Changed

- Bump the discord_core pin to 3.5.1 (#1030)

## [3.0.13] - 2026-10-19

### Changed

- Bump the discord_core pin from core-v3.4.3 to core-v3.5.0, which adds the gateway-intent contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.0.12] - 2026-10-14

### Changed

- Bumped sqlalchemy to v2.1.4

## [3.0.11] - 2026-10-13

### Changed

- Bumped the `discord-core` pin to 3.4.3. The db pod's routes, stores and tests are now typed against `DbPlaylistStore` / `DbGuildAnalyticsStore`, the shapes it actually serves.

## [3.0.10] - 2026-10-12

### Changed

- Bumped alembic to v1.20.0

## [3.0.9] - 2026-10-12

### Changed

- Bumped asyncpg to v0.32.0

## [3.0.8] - 2026-10-12

### Changed

- Bumped tnoff/dappertable to v1.1.10

## [3.0.7] - 2026-10-09

### Changed

- Bump the discord-core pin to core-v3.2.0.

## [3.0.6] - 2026-10-09

### Changed

- Bump the discord-core pin to core-v3.1.0.

## [3.0.5] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.5.

## [3.0.4] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.4.

## [3.0.3] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.3.

## [3.0.2] - 2026-10-06

### Changed

- Bumped tnoff/dappertable to v1.1.9

