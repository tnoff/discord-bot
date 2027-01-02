# Changelog

## [3.17.125] - 2027-01-02

### Changed

- Pin discord_core to core-v3.112.0: the dispatch client posts one guild's sends and deletes one after another, and the dispatch queue no longer ties within a millisecond, so a command's messages keep their order (#1431).

## [3.17.124] - 2027-01-02

### Changed

- Bumped davey to v0.2.3

## [3.17.123] - 2027-01-01

### Changed

- Pin discord_core to core-v3.111.0 (#1431).

## [3.17.122] - 2027-01-01

### Changed

- Pin core 3.110.0.

## [3.17.121] - 2027-01-01

### Changed

- Pin core 3.109.0. main() calls load_pod_config instead of repeating enable_request_spans and parse_and_validate_config.

## [3.17.120] - 2027-01-01

### Changed

- Pin core 3.108.0. The health server, its bind check and the music defaults come from the shared helpers; the run wrapper is run_gateway.

## [3.17.119] - 2027-01-01

### Changed

- Point the docstrings and comments at the cog docs under docs/cogs/ (the per-cog pages moved there); no behaviour change.

## [3.17.118] - 2026-12-31

### Changed

- Pin discord_core to core-v3.107.0 (the playlist routes keyed by a row id take an optional guild_id).

## [3.17.117] - 2026-12-31

### Changed

- Pin discord_core to core-v3.106.0 (shard support for the dispatcher work queue, off until configured; take_payload removed).

## [3.17.116] - 2026-12-30

### Changed

- Pin discord_core to core-v3.104.0 (claims: a request that keeps killing its pod is dropped and reported, pops claim before they remove).

## [3.17.115] - 2026-12-29

### Changed

- Pin discord_core to core-v3.103.1 (a dispatcher take refuses a guild a worker already holds).

## [3.17.114] - 2026-12-29

### Changed

- Removed `CogHelperBase.dispatch_fetch`, which called a `fetch_object` no dispatcher implements, so it raised `AttributeError` from any real cog and was only ever exercised against a fake (#1254).

## [3.17.113] - 2026-12-29

### Changed

- Pins discord_core 3.103.0 (adds ClaimedPops, RedisClaimMixin and the search worker's holding/reap_claims hooks, #1609).

## [3.17.112] - 2026-12-29

### Changed

- Pins discord_core 3.101.0, which keeps the dispatch worker's taken item in flight so a hard kill repeats it instead of losing it (#1609).

## [3.17.111] - 2026-12-29

### Changed

- `voice_sessions` no longer carries a guild label: it is one count per `tracked_by` (`player`, `voice_client`), 0 when idle, so a stranded socket is still `voice_client > player` and the guild is on the reap's span. The manifest now declares `POST /v1/dispatch/send` and the `s3_client.get_file_async` span, each observed by a test over the real client (#1254).

## [3.17.110] - 2026-12-29

### Changed

- Pins `discord_core` 3.100.0, which retires the broker's `/v2` and drops the `seam_response_invalid` counter (#1254).

## [3.17.109] - 2026-12-29

### Changed

- Drops the `cache_filesystem_max_bytes` and `cache_filesystem_used_bytes` gauges (#1254). They were only registered when the gateway had no storage bucket and a dedicated mount, which is the old local mode; under object storage they never existed, and the cache is S3 objects now, so a mount's disk usage says nothing about it.

## [3.17.108] - 2026-12-28

### Changed

- Moves to core 3.99.0, which fences the dispatch queue's lane holds and bundle locks (#1431).

## [3.17.107] - 2026-12-28

### Changed

- Pins `discord_core` 3.97.0, which moves the broker's API to `/v3` beside `/v2` (#1254).

## [3.17.106] - 2026-12-28

### Changed

- Moves to core 3.96.0, which retires the db API's `/v2` and the `video_cache` catalog routes (#1571).

## [3.17.105] - 2026-12-27

### Changed

- Moves to core 3.95.0 (db API `/v3`) (#1571).

## [3.17.104] - 2026-12-27

### Changed

- Pinned s3-client 0.6.2, which ends the span of a read of a missing object OK with `found` false instead of ERROR, so a cache miss no longer counts as a failed S3 call.

## [3.17.103] - 2026-12-27

### Changed

- Pinned `discord_core` 3.94.0, which adds the database API's cache link routes (#1571).

## [3.17.102] - 2026-12-27

### Changed

- Pins `discord_core` 3.92.0, which moves the search pod's API to `/v4` beside `/v3` (#1254).

## [3.17.101] - 2026-12-27

### Changed

- Pins `discord_core` 3.90.0, which moves the search pod's API to `/v3` beside `/v2` (#1254).

## [3.17.100] - 2026-12-26

### Changed

- Pin discord_core 3.88.0, which drops the `queue_worker_*` gauges from the shared queue poller (#1254).

## [3.17.99] - 2026-12-26

### Changed

- The manifest documents the CLIENT spans the pod makes to the broker (claim, heartbeat, queue state, finish, intents, sessions, open and close) and the session resume span, recorded from flow tests that run its intents loop, player and music cog over the real broker client (#1254).

## [3.17.98] - 2026-12-25

### Changed

- Pins `discord_core` 3.87.0: the `http.client.*` metrics no longer carry the peer's host label (#1254).

## [3.17.97] - 2026-12-24

### Changed

- Pins `discord_core` 3.86.0, which no longer has the peer route check or `GET /_contract/routes` (#1254).

## [3.17.96] - 2026-12-24

### Changed

- No longer starts the peer route check or serves `GET /_contract/routes`, and passes no `seam_contract` to its clients (#1254). The `seam_contract_breach` metric is no longer emitted.

## [3.17.95] - 2026-12-24

### Changed

- Pins `s3-client` 0.6.1: every `s3_client` span ends OK, or ERROR `cancelled` when the call is cancelled, instead of UNSET (#1254).

## [3.17.94] - 2026-12-24

### Changed

- Pins `discord_core` 3.85.0: a cancelled span ends ERROR with the description `cancelled` instead of UNSET (#1254).

## [3.17.93] - 2026-12-23

### Changed

- Pins the core that no longer has `pod_ready_check`; the metric is gone from the manifest (#1254).

## [3.17.92] - 2026-12-23

### Changed

- Pins discord-core 3.82.0 (loops can register as non-gating, which this pod does not use) so every pod runs one core (#1254).

## [3.17.91] - 2026-12-23

### Changed

- Pins discord-core 3.81.0 (the dispatch queue's depth reporting, which this pod does not use) so every pod runs one core (#1254).

## [3.17.90] - 2026-12-23

### Changed

- Bump discord_core to 3.80.0 (the dispatch queue is one queue per guild); nothing in this pod changes (#1254).

## [3.17.89] - 2026-12-23

### Changed

- `music.play_track` links the track's root as well as the command. It stays a link, not a child, because a queued track can wait for hours (#1254).
- Pinned to core 3.79.0, which adds `consumer_span(parent=)` and `MediaRequest.trace_parent` (#1254).

## [3.17.88] - 2026-12-23

### Changed

- A guild's intent worker starts with an empty trace context, whatever called `poll`. Nothing called it inside a span, but if something did, every intent's span would have hung under it for as long as the worker ran (#1254).

## [3.17.87] - 2026-12-23

### Changed

- A guild's player loop is started with an empty trace context. It was created inside whatever span started the player (a command, an intent, a resumed session) and lives as long as the player does, so every span it opened for hours was a child of that span, long since ended: one trace stretched across the player's whole life, with a root that finished in milliseconds (#1254).

## [3.17.86] - 2026-12-22

### Changed

- The player's start of a claimed track (`music.play_track`) is a CONSUMER span of the guild queue (`queue=guild_queue`), so a track that cannot be started counts with every other queue's failures. It was INTERNAL, which the consumer error-rate rule never saw.
- Reaping an orphaned voice client opens a span (`music.reap_orphaned_voice_client`, ERROR if the disconnect fails). The sweep runs every second and mostly finds nothing, so a span is opened only when it reaps one (#1254).

## [3.17.85] - 2026-12-22

### Changed

- A Discord user's command span is tagged `origin=external`, and every command now appears in the telemetry manifest and docs under its cog and command name (a test runs each registered command through the wrapper and fails on one that is not wrapped). The span stays a SERVER span (#1254).
- The span for a gateway intent is a CONSUMER span on the `gateway_intent` queue that links back to the span that submitted the intent (#1254).
- Pins discord-core 3.78.0.

## [3.17.84] - 2026-12-22

### Changed

- Pin discord-core to 3.77.0 (#1254).

## [3.17.83] - 2026-12-22

### Changed

- Pin discord-core to 3.76.0, which drops the unused `worker_pod_main_loop` (#1254).

## [3.17.82] - 2026-12-22

### Changed

- Pins core 3.75.0. The Discord connection is a watched worker (`worker_healthy{worker="bot"}`) that reports healthy while the bot is ready, and a connection that ends ends the pod through the runner's supervision, which exits non-zero, instead of by raising SIGTERM at itself. Resuming player sessions at startup is non-essential: a failure there is logged and no longer ends the pod (#1254).

## [3.17.81] - 2026-12-22

### Changed

- Pin discord-core to 3.74.0: liveness pings Redis, `/ready` waits for tracked servers, `pod_ready_check` carries a `probe` label.

## [3.17.80] - 2026-12-22

### Changed

- The pod now closes the HTTP clients its cogs built (the commands client every cog forwards through, and the music cog's broker client) after the cogs unload, as it already did the dispatch client. Their sessions were left open, which warned about an unclosed client session at exit and made a gateway test fail at random when the garbage collector ran inside it (#1254).

## [3.17.79] - 2026-12-22

### Changed

- `pod_ready_check` is documented with its new `probe` label (liveness or readiness) from `discord_core` 3.73 (#1254).

## [3.17.78] - 2026-12-22

### Changed

- Pinned `discord_core` to 3.72.0 (#1254).

## [3.17.77] - 2026-12-22

### Changed

- `MusicPlayer.check_playback`, called every second from the cleanup loop, reports a track the player believes is playing while the voice client has been neither playing nor paused for 15s as an ERROR `music.player_stalled` span (once per track). The loop learns a track ended only from the voice client's `after` callback and the heartbeat is a separate task, so if the audio stopped without that callback nothing noticed. Observation only: it does not end the track, so the span shows whether this ever happens before anything acts on it (#1254).

## [3.17.76] - 2026-12-22

### Changed

- Removed the startup peer gate: the music loops no longer wait up to 120s for a TCP connection to the broker before they start (`discord_gateway/utils/peer_probe.py`, the cog's peer task and `_after_peers_ready` are gone). It was the one place a pod waited on another pod. A loop that starts before the broker is up retries behind the client's breaker and reports an unreachable peer as a warning that does not fail liveness; resume keeps its own wait for the broker. The cost is a few connection-error warnings at the start of a namespace-wide rollout (#1254).

## [3.17.75] - 2026-12-22

### Changed

- The music cog's loops (cleanup, gateway intents, resume) are jobs of the pod runner (`Music.pod_workers`) instead of tasks the cog created and cancelled. DRAINING stops them first, with the connection up: each finishes the run it is on, and an intent already claimed is carried out (`GatewayIntentsLoop.wait_idle`) rather than cut off and handed out again. Only then are the cogs unloaded and the bot closed, so nothing new is claimed into a guild whose player is being torn down (#1254).
- `music.gateway_intent` is a CONSUMER span, not INTERNAL: it carries out a claimed item, so it counts under the consumer error-rate rule.
- Removed `CogHelperBase.gate_tasks_on_db_restore`, which nothing called (the `DatabaseBackup` cog it waited on is not in the gateway).

## [3.17.74] - 2026-12-21

### Changed

- The pod runs on the shared pod runner: the bot is its one worker, unloaded and closed in the drain, with the dispatch client closed after it. A connection that ends on its own now drains the pod and exits non-zero instead of exiting quietly. Pins core 3.71.0 (#1254).

## [3.17.73] - 2026-12-21

### Changed

- Pins core 3.70.0: the `api_requests` counter and `pod_lifecycle_drain_seconds` are gone from this pod's metrics (request counts come from the span metrics, `traces_span_metrics_calls`; a drain's length from `pod_lifecycle_phase`). See #1254.
- The playback pollers (heartbeat, queue watch, claim polls) are traced again, their idle ticks dropped by the collector; `monitoring.tracing.trace_playback_loops` is no longer read.

## [3.17.72] - 2026-12-21

### Changed

- Pins core 3.69.0. Calls to a peer have one CLIENT span, named by route like the peer's request span and its parent (`enable_request_spans()` at startup). See #1254.

## [3.17.70] - 2026-12-20

### Changed

- Drops the gauges the shared families replaced: the `heartbeat` calls and descriptions go (`worker_healthy`/`server_up` stay), and the pod's per-queue depth gauges go where `queue_depth` already reports them. Pins core 3.65.0. See #1254.

## [3.17.69] - 2026-12-20

### Changed

- Pins core 3.64.0, which adds the shared `queue_depth` gauge family. See #1254.

## [3.17.68] - 2026-12-20

### Changed

- Declared the service name this pod's telemetry is emitted under (`service:`) in telemetry.yaml; no runtime change

## [3.17.67] - 2026-12-20

### Changed

- Pins discord-core to core-v3.63.0, which fixes `worker_healthy` reporting only the first worker registered in a process. See #1254.

## [3.17.66] - 2026-12-20

### Changed

- Pins discord-core to core-v3.62.0. The cleanup-players and gateway-intents loops publish `worker_healthy` next to `heartbeat`. `heartbeat` keeps emitting until the dashboards and alerts have moved. See #1254.

## [3.17.65] - 2026-12-20

### Changed

- The gateway's pod label is now `gateway` (it was `bot`) on `pod_lifecycle_phase`, `pod_lifecycle_drain_seconds` and the readiness probe, so it matches the job label `discord-gateway` and core's `PodName`. Dashboards and alerts that filter `pod="bot"` need the new value. See #1254.

## [3.17.64] - 2026-12-20

### Changed

- Pin discord-core to core-v3.61.0 (`Worker.watched` and `Worker.stop` in `run_pod`). See #1254.

## [3.17.63] - 2026-12-20

### Changed

- Pin discord-core to core-v3.60.0 (`run_pod`, `Worker`, the server-up gauge in `AiohttpServerBase`, `PodName`). See #1254.

## [3.17.62] - 2026-12-19

### Changed

- Documented the heartbeat and pod lifecycle gauges in telemetry.yaml now that the plugin reads gauges after every test; no runtime change

## [3.17.61] - 2026-12-19

### Changed

- Test and document the cache filesystem gauges in telemetry.yaml; no runtime change

## [3.17.60] - 2026-12-19

### Changed

- Added telemetry.yaml, the manifest the pod's tests are checked against (otel-contract), and made the cog_load tests close the coroutines their stand-in create_task is given, which the plugin showed were left never awaited; no runtime change

## [3.17.59] - 2026-12-19

### Changed

- Installed s3-client with its otel extra (s3_client.<call> CLIENT spans) and moved the discord-core pin to core-v3.59.2, which pins the opentelemetry-sdk 1.46.2 the extra needs

## [3.17.58] - 2026-12-19

### Changed

- Bumped tnoff/s3-client to v0.6.0

## [3.17.57] - 2026-12-19

### Changed

- Bumped tnoff/discord-bot to v3.59.1

## [3.17.56] - 2026-12-18

### Changed

- Pin discord-core to core-v3.59.0 (the pod exports `pod_lifecycle_drain_seconds`). No behaviour change here. See #1349.

## [3.17.55] - 2026-12-18

### Changed

- Put the gateway pod on the pod lifecycle (pins core-v3.58.0), under the name `bot` that its health server already uses for `pod_ready_check`: `STARTING` until the gateway's first `on_ready`, then `RUNNING` (which is what lets `/ready`, the kubelet's readiness probe, go green), `DRAINING` from the moment SIGTERM lands, and `STOPPED` at the end. `on_ready` fires again on every reconnect and never moves a draining pod back. The music cog no longer marks its loops stopped on unload; the pod's drain does. The phase is exported as `pod_lifecycle_phase{pod="bot"}`. See #1349.

## [3.17.54] - 2026-12-17

### Changed

- Pinned core-v3.57.0, in which a draining pod's loops read as stopped for the probe and the heartbeat alike. No change in this pod yet. See #1349.

## [3.17.53] - 2026-12-17

### Changed

- Pinned core-v3.56.0, which adds the pod lifecycle (`POD_LIFECYCLE`). No change in this pod yet. See #1349.

## [3.17.52] - 2026-12-17

### Changed

- Pinned core-v3.55.0, which adds the public `drain_tasks` helper. No change in this pod. See #1349.

## [3.17.51] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.54.0, which adds the `event_loop_lag_seconds` gauge: the max asyncio event-loop wake-up lag per export window.

## [3.17.50] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.1, which keeps wake-signal waits under the Redis socket timeout.

## [3.17.49] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.0.

## [3.17.48] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.52.0.

## [3.17.47] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.51.0.

## [3.17.46] - 2026-12-15

### Changed

- Bumped tnoff/discord-bot to v3.50.1

## [3.17.45] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.50.0 (the `/v1` APIs of the broker, downloader and search pods are retired).

## [3.17.44] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.49.0 (broker, downloader and search APIs are on `/v2`; clients call `/v2`, and the broker, downloader and search pods answer `/v1` and `/v2`).

## [3.17.43] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.48.0 (drops the broker client's `next_result`; nothing reads download results back any more).

## [3.17.42] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.47.1 (drops the 1Hz status poller and the broker client's search-result calls).

## [3.17.41] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.46.0 (database API /v1 retired).

## [3.17.40] - 2026-12-13

### Changed

- Pinned discord-core to core-v3.45.0 (database API v2).

## [3.17.39] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.4

## [3.17.38] - 2026-12-12

### Changed

- Points the config reference at the dispatcher for `delete_messages` (#1351).

## [3.17.37] - 2026-12-12

### Changed

- Satisfy pylint 4.2.0 inconsistent-return-statements in the command error handler.

## [3.17.36] - 2026-12-12

### Changed

- Bumped davey to v0.2.1

## [3.17.35] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.3

## [3.17.34] - 2026-12-11

### Changed

- Pins core-v3.44.0 (#1356).

## [3.17.33] - 2026-12-10

### Changed

- Bumped discord_core to core-v3.43.0

## [3.17.32] - 2026-12-10

### Changed

- Bumped tnoff/discord-bot to v3.42.0

## [3.17.31] - 2026-12-10

### Changed

- Bumped s3-client to v0.5.1 and installed it with the `oci` extra, so the gateway can reach Oracle Object Storage's native API directly (`S3_BACKEND=oci`, with the pod's resource principal) instead of through an rclone sidecar. Nothing changes until the environment sets `S3_BACKEND`: without it the pod still signs S3 requests exactly as before.

## [3.17.30] - 2026-12-08

### Changed

- Removed the unused `redis_manager` argument from `CogHelperBase`, every gateway cog and `load_cogs`. The gateway holds no Redis connection: `bot.py` never passed one, nothing read `self.redis_manager`, and keeping the parameter made the gateway look like it might talk to Redis. Pods communicate over HTTP only; Redis is per-tier state.

## [3.17.29] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.41.0

## [3.17.28] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.40.3

## [3.17.27] - 2026-12-06

### Changed

- The music player reads prefetched objects through the `s3-client` package (pinned to v0.3.0) instead of `discord_core.utils.integrations.s3`. Behaviour is the same apart from the additions in the package itself: the synchronous calls send with urllib3 rather than requests, and keys with a `.` or `..` segment are refused.

## [3.17.26] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.40.0

## [3.17.25] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.39.0

## [3.17.24] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.38.0

## [3.17.23] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.37.0

## [3.17.22] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.36.0

## [3.17.21] - 2026-11-30

### Changed

- Bumped tnoff/discord-bot to v3.35.0

## [3.17.20] - 2026-11-29

### Changed

- Bumped tnoff/discord-bot to v3.34.0

## [3.17.18] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.1

## [3.17.16] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.0

## [3.17.15] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.32.0

## [3.17.14] - 2026-11-27

### Changed

- Bumped tnoff/discord-bot to v3.31.0

## [3.17.13] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.30.0

## [3.17.12] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.29.0

## [3.17.11] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.28.0

## [3.17.10] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.27.0

## [3.17.9] - 2026-11-26

### Changed

- The per-track heartbeat and queue-watch poll are no longer traced by default, which stops one long listening session growing a single trace past Tempo's size limit (the "Tempo Discarding Spans" alert). Set `general.monitoring.tracing.trace_playback_loops: true` to get their spans back. Needs discord_core 3.26.0.

## [3.17.8] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.26.0

## [3.17.7] - 2026-11-25

### Changed

- Staging a queued song from object storage now uses discord_core's asyncio S3 client instead of running the blocking one in a worker thread, so superseding or discarding a track abandons its download request. Needs discord_core 3.25.0.

## [3.17.6] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.25.0

## [3.17.5] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.24.1

## [3.17.4] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.24.0

## [3.17.3] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.23.8

## [3.17.2] - 2026-11-20

### Changed

- Added a test for cog unload cancelling the music init task

## [3.17.1] - 2026-11-10

### Changed

- Bumped tnoff/discord-bot to v3.23.3

## [3.17.0] - 2026-11-06

### Changed

- Bumped the discord_core pin to core-v3.23.0. A track whose cached object fails its digest on fetch is no longer left to fail every replay: the gateway reports a `cache/` key to the broker, which verifies and evicts it, and skips the track. A `queue/` key that fails is skipped without a report. Deploy the broker first; a broker without the route answers the report with a 404, which is logged.

## [3.16.3] - 2026-11-05

### Changed

- Bumped the discord_core pin to core-v3.22.4: a lost-fragment yt-dlp failure counts as a known transient, and the VideoCacheStore protocol declares `ready_remove(evict_all)`.

## [3.16.2] - 2026-11-05

### Changed

- Slimmed the gateway's music config model to the keys the gateway reads (message_delete_after, the player limits, download_dir_path, storage and the broker url). The yt-dlp, retry, failure-tracking, cache and queue-priority keys belong to the other pods and are still accepted and ignored here. enable_cache_files without storage no longer stops the gateway at startup; the broker pod already warns about it.

## [3.16.1] - 2026-11-04

### Changed

- Moved the test code that several test modules each carried a copy of into shared helpers, so the tests no longer need the `duplicate-code` pylint suppression.

## [3.16.0] - 2026-11-04

### Changed

- Read each song from the bucket its key lives in (#1188): with `music.download.storage.cache_bucket_name` set, `cache/` keys come from the cache bucket and the rest from the queue bucket. Without it nothing changes.

## [3.15.5] - 2026-11-03

### Changed

- Removed pylint suppressions that suppress nothing (`--enable=useless-suppression` is clean) or repeat what `.pylintrc` already disables, and hoisted the local imports into the module headers.

## [3.15.4] - 2026-11-03

### Changed

- Bumped the discord_core pin to core-v3.22.0, which lets an object key carry a content digest that `get_file` and `upload_file` verify.

## [3.15.3] - 2026-11-03

### Changed

- Fixed no audio since davey 0.2.0: discord.py 2.7.1 does not prepare or execute DAVE transitions the way davey 0.2 needs, so the voice session never got a key. `utils/dave_compat.py` bridges it (prepares the transition after a commit or welcome, executes it on opcode 22, and drops a frame instead of sending it in the clear while there is no key). It does nothing on davey 0.1 or on a discord.py that already supports 0.2, and can be deleted once a discord.py release does (Rapptz/discord.py#10548).

## [3.15.2] - 2026-11-03

### Changed

- Bumped tnoff/discord-bot to v3.21.3

## [3.15.1] - 2026-11-02

### Changed

- Bumped davey to v0.2.0

## [3.15.0] - 2026-11-01

### Changed

- `load_cogs` now lives in the gateway (`cli/_lib/cog_registry.py`) and the cogs no longer take a `stores` argument: the gateway holds no database client, so the always-`None` slot is gone, along with `CogHelperBase.stores`.

## [3.14.0] - 2026-11-01

### Changed

- The gateway holds no database client (#1030): the broker ensures a guild's history playlist when `open_guild` is called, so `HttpPlaylistStore`, `DatabaseStores` and `build_http_stores` are gone and `general.database_http_url` is no longer required (an old key left in the config is ignored). `discord_gateway/clients/` is removed. Deploy the broker image first.

## [3.13.0] - 2026-11-01

### Changed

- The markov and delete-messages loops left the gateway (#1030), so it holds no background loop for either. The `Markov` cog is a forwarding stub that no longer needs a markov store, the `DeleteMessages` cog is gone, and the gateway builds only the playlist store (`HttpMarkovStore` and `HttpGuildAnalyticsStore` are no longer constructed). The commands pod runs the loops, so its config needs `general.include` and the `markov` / `delete_messages` sections.

## [3.12.0] - 2026-11-01

### Changed

- The `role` commands forward to the commands pod (#1030), so every command group has moved. `RoleAssignment` is a stub: it no longer validates the `role` config, builds a guild gateway, or requires the `members` intent to load. `command_logic/role*.py` and `cogs/role_gateway.py` are gone.

## [3.11.2] - 2026-11-01

### Changed

- Bump the `discord_core` pin to core-v3.18.0: the dispatch seam's route check now includes the guild-roles routes, so this pod expects the dispatcher to serve them (it has since #1166). The pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.11.1] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.17.0, which adds the guild-roles contract (#1030). Nothing in this pod uses it yet; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.11.0] - 2026-10-30

### Changed

- The gateway no longer talks to the downloader or the search pod (#1030): the `HttpDownloadClient`, `HttpYoutubeMusicSearchClient` and `HttpMediaSearchClient` it built, their status pollers, the `download` and `search` entries of the startup peer wait, their seam checks, `enqueue_logic`, `add_source_to_player`, `get_player(check_voice_client_active=...)` and `CogPlayerGateway.status` / `has_live_player` / `add_cached` are gone. It talks to the broker, the dispatcher, the db pod and the commands pod. `music.download_client`, `music.youtube_music_search_client` and `music.media_search_client` are no longer read; keys left in the config are ignored, so docker-apps can drop them in either order. `GatewayIntentsLoop` takes a narrower `IntentPlayerGateway`. Deploy after the commands image from the teardown change (#1160): until then every teardown request fails.

## [3.10.1] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.15.0: the commands seam's route check now includes the guild-teardown route, so this pod expects the commands pod to serve it (it has since #1160). The pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.10.0] - 2026-10-29

### Changed

- `cleanup()` asks the commands pod to tear the guild down (`HttpCommandsClient.teardown_guild`, #1030) in place of clearing and blocking the downloader and search queues, discarding the dropped requests and deleting the guild's bundles itself. It is tried twice, one second apart; if the pod stays unreachable it logs a warning and carries on with the voice disconnect, the player's cleanup, the broker close and the player dir, leaving the guild's queued work to the result loop and its bundles to their 24h TTL. `BOT_SHUTDOWN` still skips it. Deploy the commands image first: until it serves the route, every teardown request fails and cleanup logs the warning.

## [3.9.4] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.1: no behavior change for this pod. The release changes the Redis pods' health endpoint, which this pod does not use; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.9.3] - 2026-10-29

### Changed

- A gateway stopped part-way through resuming its saved player sessions no longer loses them. The session used to be deleted before the resume started, so a rolling restart or node loss in that window (the wait for the previous gateway, then the voice join) left nothing to resume on the next start, and the guild's queue could resurface on a later `!play`. The session now stays until the resume has an outcome: it is dropped when there is nothing to resume or when the attempt fails, and a successful resume leaves the fresh session the voice join wrote. A resume cancelled by shutdown keeps it.

## [3.9.2] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.0 (#1030): the guild-teardown contract (`HttpCommandsClient.teardown_guild`) is available to the commands pod and the gateway.

## [3.9.1] - 2026-10-29

### Changed

- Startup resume of saved player sessions now waits for the broker instead of dying on the first failure. A broker that was still coming up after a node roll (image pull, reschedule) used to end the one-shot resume task for the life of the pod, so no guild rejoined voice; it now retries every 10 seconds while the broker is unreachable (connection errors, timeouts, 502/503/504), for up to 15 minutes, then logs an error and leaves the sessions stored. Any other error still fails immediately.

## [3.9.0] - 2026-10-28

### Changed

- The `process_search_results` and `process_download_results` loops, `MusicResultsLoop` and the cog's `results_logic` are gone (#1030): the commands pod runs them. The gateway still plays what the broker queues and is woken by the commands pod's wake intent. The two loops' heartbeat series (`process_search_results`, `process_download_results`) are no longer published by `discord-gateway`; they come from `discord-commands`. Deploy the commands image first: until it runs, finished downloads wait in the broker.

## [3.8.0] - 2026-10-28

### Changed

- The music commands (`join`, `play`, `skip`, `stop`, `clear`, `shuffle`, `remove`, `bump`, `history`, `move-messages`, `random-play`, `music-stats`, and `playlist item-add`, `playlist queue`, `playlist save-queue`, `playlist save-history`) are forwarding stubs now (#1030, Phase 2); their logic runs in the commands pod, which needs `music.broker_client`, `music.download_client`, `music.youtube_music_search_client` and `music.media_search_client` in its own config before this is deployed. `playlist queue` forwards the words after the index as `args`. The `wake` gateway intent now also starts the prefetch, as queueing a track in the gateway does. The cog no longer builds the guild analytics store, which only `music-stats` used.

## [3.7.3] - 2026-10-28

### Changed

- Bump the `discord_core` pin to core-v3.13.0 (#1030): `playlist.queue` carries its shuffle and count arguments (`PlaylistQueueArgs`).

## [3.7.2] - 2026-10-27

### Changed

- Bump the `discord_core` pin to core-v3.12.0 (#1030): the shared music clients, `TrackQueuer` and the `PlayerGateway` Protocol are available to the commands pod.

## [3.7.1] - 2026-10-27

### Changed

- The HTTP clients, `SearchClient`, the `PlayerGateway` Protocol, `PlaylistAddResult` and `MediaEnqueuer` are imported from `discord_core` instead of this package (#1030, Phase 2). `MusicResultsLoop` no longer takes `queue_max_size`, and its `enqueue_download` is now `MediaEnqueuer.enqueue_download`. **This image imports core 3.12.0 while pinned to 3.11.0, so it does not start: do not deploy the gateway bump from this merge, deploy the one from the pin bump that follows.**

## [3.7.0] - 2026-10-26

### Changed

- The `playlist create`, `list`, `show`, `delete`, `rename`, `item-remove` and `merge` commands no longer run here (#1030, Phase 2): their stubs forward to the `discord-commands` pod. Deploy the commands pod first: until it serves them the gateway sends a request the old pod answers with 501. The music cog now needs `general.commands_http_url` like the other forwarding cogs (the gateway already required it). `playlist item-add`, `queue`, `save-queue` and `save-history` still run here, as do their helpers.

## [3.6.2] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.11.0 (#1030): the playlist store and `playlist_public_view` are available to the commands pod.

## [3.6.1] - 2026-10-25

### Changed

- Import `HttpPlaylistStore` and `playlist_public_view` from `discord_core` (they moved there so the commands pod can use them too) and drop the gateway's copies. Needs `discord_core` 3.11.0, so this release should not be deployed before the pin bump that follows it.

## [3.6.0] - 2026-10-25

### Changed

- The `markov on`, `markov off`, `markov list-channels` and `markov speak` commands no longer run here (#1030, Phase 2): their stubs forward to the `discord-commands` pod, which needs `general.database_http_url`. `markov on` sends whether the channel is a text or voice channel instead of the pod fetching it. `markov.server_reject_list` is now read by the commands pod; the gateway's copy is only validated. The markov request and result loops still run here. The gateway's `HttpMarkovStore` copy is gone in favour of `discord_core`'s.

## [3.5.4] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.10.0 (#1030): the markov store and `markov.on` arguments are available to the commands pod.

## [3.5.3] - 2026-10-25

### Changed

- Bumped tnoff/dappertable to v1.1.12

## [3.5.2] - 2026-10-23

### Changed

- Music, delete_messages and markov loops treat an unreachable peer pod (broker, downloader, search, dispatcher) as non-fatal to liveness, so a peer restart or outage no longer restarts the gateway. Other errors still stall the loop and fail `/health`.

## [3.5.1] - 2026-10-23

### Changed

- Bump the `discord_core` pin to core-v3.9.0 (#1030): loops can treat a peer outage as non-fatal to liveness.

## [3.5.0] - 2026-10-22

### Changed

- `/ready` no longer probes the dispatcher, db, broker, downloader or search pods, so a peer restarting can no longer flip the gateway NotReady (the five sequential 1s probes could also outlast the kubelet's probe timeout on their own). `/ready` now answers exactly what `/health` does: the bot is ready and open and no background loop is stalled. The `peer_ready_check` metric is removed with it; a dashboard panel reading it will go empty. `HealthServer` and `setup_health_server` lose their `*_http_url` parameters.

## [3.4.0] - 2026-10-22

### Changed

- **Breaking config:** `general.commands_http_url` is now required (the gateway refuses to start without it). The `hello`, `roll`, `meta` and `urban` commands no longer run here: their stubs forward to the `discord-commands` pod through `HttpCommandsClient` and the pod replies through the dispatcher (#1030, Phase 2). If the pod cannot take a command the user is told "Commands are unavailable right now" and it is not retried. `CommandEnvelope` is now `discord_core`'s pydantic model, the gateway's dataclass copy is gone, and `beautifulsoup4` is dropped from the gateway's dependencies.

## [3.2.30] - 2026-10-22

### Changed

- Bump the `discord_core` pin to core-v3.8.0 (#1030, Phase 2): the commands route is part of the peer route check.

## [3.2.29] - 2026-10-21

### Changed

- Bump the discord_core pin to 3.7.0, which adds the commands contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.2.28] - 2026-10-21

### Changed

- Bumped tnoff/dappertable to v1.1.11

## [3.2.27] - 2026-10-20

### Changed

- Emit the `process_gateway_intents` heartbeat gauge: #1107 registered the loop with the health registry but left it out of the list of heartbeat gauges, so the loop was probed but its series never appeared (#1030)

## [3.3.0] - 2026-10-20

### Changed

- Changed the supported Python floor to 3.13 (3.11 and 3.12 dropped): tox now runs py313-py315 with pylint and bandit on 3.15, and requires-python is >=3.13 (tox and Dockerfiles are repo-wide); bumped davey to 0.1.7 for its Python 3.15 wheels (the gateway image stays on Python 3.14 until davey ships an aarch64 3.15 wheel)

## [3.2.26] - 2026-10-20

### Changed

- Bump the discord_core pin to 3.5.1 (#1030)
- Consume the gateway-intent inbox: a `process_gateway_intents` loop polls the broker every 0.25s and carries out `join`, `stop`, `move_messages` and `wake` for the commands pod through `PlayerGateway` (new `wake`), one task per guild so each guild's intents run in order (#1030)

## [3.2.25] - 2026-10-19

### Changed

- Bump the discord_core pin from core-v3.4.3 to core-v3.5.0, which adds the gateway-intent contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.2.24] - 2026-10-19

### Changed

- Tests only (#1030, Phase 1): the 39 playlist tests that exercise only store-backed playlist logic now call `PlaylistCommands` directly from `tests/command_logic/test_playlist.py`; the 58 that need the cog, the player or the download pipeline stay in `tests/cogs/music/test_playlist.py`, and a new parametrized test checks that the seven moved commands' stubs forward the envelope and arguments. No source change.

## [3.2.23] - 2026-10-19

### Changed

- The search-result and download-result handling now lives in `discord_gateway/loop_logic/music_results.py` (#1030, Phase 1), discord-free like the other loop logic; the cog keeps the loops, the broker pop and the idle sleep, and `add_source_to_player` keeps only waking the player. `PlayerGateway` gains `has_live_player` (a player exists and is not shutting down), which replaces the `get_player` / `shutdown_called` check on a finished download. The cog's duplicate `_push_state`, `create_bundle` and `delete_bundle` are gone (callers use the broker directly). Two small differences: the dead "download produced nothing" branch is removed (a `MediaDownload` is always built from a result), and a player that disappears between the liveness check and the enqueue now leaves the request as it was instead of DISCARDED.

## [3.2.22] - 2026-10-16

### Changed

- Queue edits (`!clear`, `!shuffle`, `!remove`, `!bump`) no longer call into the gateway to refresh the prefetch (#1030, Phase 1): `PlayerGateway.queue_changed` is removed. The player's per-track watcher (`MusicPlayer._watch_queue`, which also carries the skip poll) now re-aims the prefetch whenever `poll_guild_queue` shows the queue version moved, and the refresh drops the staged copies of tracks that left the queue. A download already in flight for a removed track is left to finish and is swept by the next refresh. The refresh happens within about a second of an edit, and works the same for an edit made by any pod. The watcher no longer takes a stop event: the player cancels it at the end of the track.

## [3.2.21] - 2026-10-15

### Changed

- `!skip` now goes through the broker's skip marker instead of stopping the player in-process (#1030, Phase 1). `MusicCommands.skip` reads the playing track from the broker and calls `skip_track`, a compare-and-set on its uuid, so a skip that arrives as a track ends cannot skip the next one. The player runs a per-track watcher (`MusicPlayer._watch_skip`) that polls `poll_guild_queue` once a second and, when a skip is pending for the playing track, marks it skipped and stops the voice client. `PlayerGateway.skip` is removed: skipping no longer needs a call into the gateway process. The skip takes effect on the next poll, up to about a second after the command, instead of immediately.

## [3.2.20] - 2026-10-15

### Changed

- The markov loops now run their per-iteration work through `discord_gateway.loop_logic` (#1030, Phase 1b): `MarkovLoop.request` (the producer), `process_emojis_result` and `process_history_result` (the consumer's handlers), with `clean_message` and `build_word_pairs` moving alongside. It reaches Discord only through the cog's `dispatch_guild_emojis` and `dispatch_channel_history`, and the store through `MarkovStore`; the emoji cache stays owned by the cog. The cog keeps the wiring (tasks, `LOOP_HEALTH`, gauges, the result-queue loop). No behaviour change.

## [3.2.19] - 2026-10-15

### Changed

- The delete-messages loops now run their per-iteration work through a new discord-free package, `discord_gateway.loop_logic` (#1030, Phase 1b): `DeleteMessagesLoop.request` (the producer) and `DeleteMessagesLoop.process_result` (the consumer). It reaches Discord only through the cog's `dispatch_channel_history` and `dispatch_delete`. The cog keeps the wiring (tasks, `LOOP_HEALTH`, heartbeat and queue-depth gauges). The import-boundary test now covers `loop_logic` as well as `command_logic`. No behaviour change.

## [3.2.18] - 2026-10-15

### Changed

- The `role` commands (`list`, `users`, `available`, `add`, `remove`) now run through `discord_gateway.command_logic` (#1030, Phase 1, last step): `RoleCommands`. Roles and members are reached only through the new `RoleGateway` Protocol (`CogRoleGateway` implements it over discord.py's guild cache) and plain `RoleInfo` / `MemberInfo` data, and `CommandEnvelope` gains `author_role_ids`. Roles and members are compared by id instead of by discord object. One extra `fetch_member` per user on `role add` / `role remove`, to get the member to edit. No other behaviour change.

## [3.2.17] - 2026-10-14

### Changed

- `play`, `playlist item-add`, `playlist queue` and `random-play` now run through `discord_gateway.command_logic` (#1030, Phase 1, step 4c, part 2): `MusicCommands.play/playlist_queue/random_play` and `PlaylistCommands.item_add/queue_items`. The search, cache-check and routing pipeline (`enqueue_media_requests`, the cache-hit path, `add_playlist_item`) moves into a discord-free `MediaEnqueuer`, which the search and download result loops on the cog also call, so there is one copy of it. The player is reached only through the new `PlayerGateway.add_cached`, which replaces passing a `MusicPlayer` into the pipeline. `SearchClient` moves from `cogs/music_helpers/` to `clients/` so command logic can import it. No behaviour change.

## [3.2.16] - 2026-10-14

### Changed

- `playlist save-queue` and `playlist save-history` now run through `discord_gateway.command_logic.playlist.PlaylistCommands.save` (#1030, Phase 1, step 4c, part 1). They read the broker's queue or history and ask the player only whether one exists (`PlayerGateway.status`), so `PlaylistCommands` now also takes the broker client and the player gateway. The cog keeps thin stubs. No behaviour change.

## [3.2.15] - 2026-10-14

### Changed

- `clear`, `shuffle`, `remove` and `bump` now run through `discord_gateway.command_logic.music.MusicCommands` (#1030, Phase 1, step 4b). The player-side follow-up (dropping staged copies of tracks that left the queue, refreshing the prefetch) is one new `PlayerGateway.queue_changed` call, implemented in-process by `CogPlayerGateway`. The cog keeps thin stubs. No behaviour change: `clear` still does not refresh the prefetch, the others still do.

## [3.2.14] - 2026-10-14

### Changed

- `music-stats`, `history`, `join`, `skip`, `stop` and `move-messages` now run through `discord_gateway.command_logic.music.MusicCommands` (#1030, Phase 1, step 4a). They reach the player only through a new `PlayerGateway` Protocol (`status`, `ensure`, `skip`, `stop`, `move_messages`) that the cog implements in-process as `CogPlayerGateway`, and the command envelope gains the author's voice-channel guild. The cog keeps thin stubs. No behaviour change.

## [3.2.13] - 2026-10-14

### Changed

- The `!markov` subcommands (`on`, `off`, `list-channels`, `speak`) now run through `discord_gateway.command_logic.markov.MarkovCommands` (#1030, Phase 1). The cog keeps thin stubs, the `markov` group's invalid-subcommand reply, and the Discord channel-type check that `markov on` asks for. No behaviour change.

## [3.2.12] - 2026-10-14

### Changed

- The store-only `!playlist` commands (`create`, `list`, `item-remove`, `show`, `delete`, `rename`, `merge`) now run through `discord_gateway.command_logic.playlist.PlaylistCommands`, and the lookups the player-bound playlist commands share with them (`get_playlist`, `create`, the public-index view, the database-enabled check) moved with them (#1030, Phase 1). The cog keeps thin stubs. No behaviour change.

## [3.2.11] - 2026-10-13

### Changed

- The `urban` and `general` commands now run through a discord-free `discord_gateway.command_logic` package (#1030, Phase 1). The cogs are thin stubs that build a `CommandEnvelope` from the discord.py `Context` and delegate; a test fails if anything under `command_logic` imports `discord` or `discord_gateway.cogs`. No behaviour change.

## [3.2.10] - 2026-10-13

### Changed

- Bumped the `discord-core` pin to 3.4.3. `HttpPlaylistStore` and `HttpGuildAnalyticsStore` drop `record_history_item`, `get_playlist_size` and `record_play`: nothing in the gateway calls them since the queue moved to the broker (#1048). The routes stay on the db pod; the broker's history worker is their only caller.

## [3.2.9] - 2026-10-12

### Changed

- A resumed session no longer loses its queue when the voice handshake is slow: the player waits for the voice client to be connected, not merely present, before playing. Previously `play()` hit "Not connected to voice", the player was torn down, and the broker queue was closed.

## [3.2.8] - 2026-10-12

### Changed

- The music loops wait up to 120s at startup for the broker, downloader and search pods to accept connections before they start, so a gateway that comes up first no longer opens with a burst of connection errors.

## [3.2.7] - 2026-10-12

### Changed

- Bumped tnoff/dappertable to v1.1.10

## [3.2.6] - 2026-10-11

### Changed

- `/ready` now also probes the broker, downloader and search pods the music cog calls on every loop tick (alongside the dispatcher and db), each reported under its own name and `peer_ready_check` target, so a gateway that starts before one of them reads as NotReady instead of logging connection errors from its loops.

## [3.2.5] - 2026-10-11

### Changed

- Tests only: a sweep that stops the player at every point on the broker path of a track boundary and checks the next gateway loses nothing, replays no finished track, and keeps the queue order (#1048).

## [3.2.4] - 2026-10-11

### Changed

- Tests only: stop building `PlayerSession` with the removed `queue` field (core 3.3.0, #1048).

## [3.2.3] - 2026-10-10

### Changed

- Save the player session before stopping the player loop on shutdown: stopping the loop clears the track it was playing, so the session was being written with was_playing=False mid-track. Resume decides by what is queued, so nothing broke, but the stored state was wrong. Also bring the music docs (flow, terminology, messaging, music) in line with the broker-owned queue: the player claims from the broker instead of keeping its own `_play_queue`, the broker renders the play-order message, and history is kept by the broker (#1048).

## [3.2.2] - 2026-10-10

### Changed

- Fix a graceful restart still losing the track it interrupted, and a duplicate cleanup. #1059 marked the player as shut down before disconnecting voice, but the loop runner re-enters the player loop as soon as it returns, so the player went on to claim another track; the broker keeps one now-playing marker per guild, so that hid the interrupted track and the resume recovered the wrong one. Marking the player shut down also made the cleanup_players loop start a second cleanup with the default queue_timeout reason, which closes the guild's queue. Cleanup now calls MusicPlayer.stop_loop() before the voice disconnect, which cancels the loop and waits for it, and a stopped player refuses to claim (#1048).

## [3.2.1] - 2026-10-10

### Changed

- Fix a graceful restart finishing the track it interrupted: shutting down disconnects voice, which fires the same callback a finished track does, so the player told the broker the track had played out. It was recorded in the guild's history and analytics and the next gateway had nothing to recover. Cleanup now marks the player as stopping before it disconnects voice, and a stopped player leaves its track with the broker, so the track is recovered at the head of the queue on resume (#1048).

## [3.2.0] - 2026-10-10

### Changed

- The gateway plays from the broker's guild queue instead of keeping its own: the player claims each track from the broker, heartbeats while it plays and reports how it ended, and the queue, history, now-playing record and play-order message are the broker's (#1048). A graceful restart now keeps the queue and picks it up again on the next start (waiting out the old gateway's heartbeat and recovering the track it was playing), instead of clearing it and replaying the saved session; a session is saved when the player joins voice so a crash can resume too, and a session that cannot be resumed closes the guild's queue. Plays are recorded by the broker's history worker, so the gateway's own recording loop and history-playlist types are removed; the history playlist is still created when a guild's player starts.

## [3.1.11] - 2026-10-09

### Changed

- Rename the InMemory*Client test fakes (broker, download, queue worker, YouTube Music search) to Asyncio*Client, matching the Asyncio* engines and workers; the app is HA-only and none of them is a runtime mode. Docs and docstrings follow.

## [3.1.10] - 2026-10-09

### Changed

- Bump the discord-core pin to core-v3.2.0.

## [3.1.9] - 2026-10-09

### Changed

- Bump the discord-core pin to core-v3.1.0.

## [3.1.8] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.5.

## [3.1.7] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.4.

## [3.1.6] - 2026-10-08

### Changed

- Prefetch is back: the player downloads the next queued tracks from S3 itself, reuses them at playback, and deletes staged files once played or removed from the queue (#1036).

## [3.1.5] - 2026-10-08

### Changed

- Finish the checkout cleanup: no guild_path on checkout, a miss answers {}, BrokerEntry drops guild_file_path, and InMemoryMediaSearchClient is now LocalMediaSearchClient (#1036).

## [3.1.4] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.3.

## [3.1.3] - 2026-10-08

### Changed

- Drop the TYPE_CHECKING import guards: Bot-facing helpers move to the gateway/dispatcher-only modules, and shared code types its injected objects with Protocols (#1036).

## [3.1.2] - 2026-10-08

### Changed

- Drop the single-process leftovers from the broker seam: checkout always answers with an s3_key, and stale comments are cleaned up (#1036).

## [3.1.1] - 2026-10-06

### Changed

- Bumped tnoff/dappertable to v1.1.9

