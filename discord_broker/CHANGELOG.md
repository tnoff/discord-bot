# Changelog

## [3.14.60] - 2027-01-02

### Changed

- Bumped tnoff/dappertable to v1.1.19

## [3.14.59] - 2027-01-02

### Changed

- Pin discord_core to core-v3.112.0: the dispatch client posts one guild's sends and deletes one after another, and the dispatch queue no longer ties within a millisecond, so a command's messages keep their order (#1431).

## [3.14.58] - 2027-01-01

### Changed

- Pin discord_core to core-v3.111.0 (#1431).

## [3.14.57] - 2027-01-01

### Changed

- The playlist and history store calls keyed by a row id now require `guild_id` and always send it (#1431).

## [3.14.56] - 2027-01-01

### Changed

- Pin core 3.110.0. general.database_http_urls names the pods of a sharded db in shard order (instead of database_http_url); the video-cache store asks every shard for the routes that name a cache key, not a guild.

## [3.14.55] - 2027-01-01

### Changed

- Run `apt-get upgrade` in the image so Debian security fixes published after the base tag was built are included.

## [3.14.54] - 2027-01-01

### Changed

- Pin core 3.109.0. main() calls load_pod_config instead of repeating enable_request_spans and parse_and_validate_config.

## [3.14.53] - 2027-01-01

### Changed

- Pin core 3.108.0. The health server is the shared RedisPingHealthServer (BrokerHealthServer, an empty subclass, is gone), the pod now fails at start with a clear message when Redis is not configured, and the music limits and bind address come from the shared helpers.

## [3.14.52] - 2027-01-01

### Changed

- Correct the history worker's docstring: play records are claimed, so delivery is at-least-once.

## [3.14.51] - 2026-12-31

### Changed

- Pin discord_core to core-v3.107.0. The playlist and history clients send the guild with the calls keyed by a playlist or item id, so a sharded db can route them (#1431).

## [3.14.50] - 2026-12-31

### Changed

- Pin discord_core to core-v3.106.0 (shard support for the dispatcher work queue, off until configured; take_payload removed).

## [3.14.49] - 2026-12-30

### Changed

- Pin discord_core to core-v3.104.0 (claims: a request that keeps killing its pod is dropped and reported, pops claim before they remove).

## [3.14.48] - 2026-12-29

### Changed

- History worker: a play record is claimed (`LMOVE` onto a processing list of the process's own, kept alive by a lease) instead of popped, and put back by another broker pod if its worker is killed, so a hard kill no longer loses the play (#1609).

## [3.14.47] - 2026-12-29

### Changed

- Pin discord_core to core-v3.103.1 (a dispatcher take refuses a guild a worker already holds).

## [3.14.46] - 2026-12-29

### Changed

- The telemetry manifest no longer declares `music.broker.checkout` and `music.broker.register_download`. Only the in-process test double emitted them; the real broker never has, so the generated reference listed two spans the pod does not produce (#1254).

## [3.14.45] - 2026-12-29

### Changed

- Pins discord_core 3.103.0 (adds ClaimedPops, RedisClaimMixin and the search worker's holding/reap_claims hooks, #1609).

## [3.14.44] - 2026-12-29

### Changed

- The manifest declares the `s3_client` spans the pod makes (`s3_client.get_file_async`, `put_bytes_async`, `upload_file_async`, `delete_file_async`, `get_bytes_async`, `list_objects_async`), each observed by a test that runs the real client against a stub object store, and no longer ignores the `s3_client` scope (#1254).

## [3.14.43] - 2026-12-29

### Changed

- The `server_up` label of the broker is now `broker_server`, matching the other pods' `<pod>_server` (#1254). Dashboards and rules that select `server="broker"` move with it.

## [3.14.42] - 2026-12-29

### Changed

- Pins discord_core 3.101.0, which keeps the dispatch worker's taken item in flight so a hard kill repeats it instead of losing it (#1609).

## [3.14.41] - 2026-12-29

### Changed

- Pins `discord_core` 3.100.0, which retires the broker's `/v2` and drops the `seam_response_invalid` counter (#1254).

## [3.14.40] - 2026-12-28

### Changed

- Moves to core 3.99.0, which fences the dispatch queue's lane holds and bundle locks (#1431).

## [3.14.39] - 2026-12-28

### Changed

- Stops serving the broker's `/v2` and the five routes that `/v3` dropped (#1254): request checkout, release and remove, and the cache cleanup and count routes. Nothing called them; the workers do the same work in process.

## [3.14.38] - 2026-12-28

### Changed

- Pins `discord_core` 3.97.0, which moves the broker's API to `/v3` beside `/v2` (#1254).

## [3.14.37] - 2026-12-28

### Changed

- The cache's logs now go through the `main` logger, so they reach Loki at INFO: a song cached, an eviction that dropped links, and a sweep that removed orphans each log one line (#1571).

## [3.14.36] - 2026-12-28

### Changed

- Bumped tnoff/dappertable to v1.1.18

## [3.14.35] - 2026-12-28

### Changed

- Shortens the in-progress bundle row to `Downloading: "name"` so a near-full bundle no longer spills its last row onto a second message that lands below later bot output.

## [3.14.34] - 2026-12-28

### Changed

- Moves to core 3.96.0, which retires the db API's `/v2` and the `video_cache` catalog routes (#1571).

## [3.14.33] - 2026-12-27

### Changed

- Moves to core 3.95.0 and drops the catalog methods of `HttpVideoCacheStore` (`iterate_file`, `get_webpage_url_item`, `remove_video_cache`, `ready_remove`, `get_deletable_entries`, `get_cache_count`): only the link calls are left, and the db calls are on `/v3` (#1571).

## [3.14.32] - 2026-12-27

### Changed

- Pinned s3-client 0.6.2, which ends the span of a read of a missing object OK with `found` false instead of ERROR, so a cache miss no longer counts as a failed S3 call.

## [3.14.31] - 2026-12-27

### Changed

- The video cache is found by the song's URL instead of through the db (#1571). A cached song is its audio under `cache/<hash of the URL>/` plus a `manifest.json` there; a hit is one read of the manifest, and the db keeps only each guild's links to the objects it uses. A played song is promoted by copying the audio, writing the manifest last (only if the URL has none, so a second promotion of the same song loses cleanly), then linking the guild. Eviction drops links on the db and deletes the objects nothing links or holds; a sweep, at most every ten minutes, removes audio with no manifest and entries no guild links. A corrupt object is removed manifest first, then the audio, then its links. The cache now needs `cache_bucket_name` (without it the broker runs with the cache off), and cached objects from before this release are no longer found: flush the cache before deploying.

## [3.14.30] - 2026-12-27

### Changed

- Pinned `discord_core` 3.94.0, which adds the database API's cache link routes (#1571).

## [3.14.29] - 2026-12-27

### Changed

- Removed the `download_results_processed` counter and `download_results_processing` gauge: the `queue_*` gauges and the `broker.process_download_result` consumer span carry the same signal, and a reaped, given-up or unreadable result is logged (#1254).

## [3.14.28] - 2026-12-27

### Changed

- Pins `discord_core` 3.92.0, which moves the search pod's API to `/v4` beside `/v3` (#1254).

## [3.14.27] - 2026-12-27

### Changed

- Pins `discord_core` 3.90.0, which moves the search pod's API to `/v3` beside `/v2` (#1254).

## [3.14.26] - 2026-12-26

### Changed

- Pin discord_core 3.88.0, which drops the `queue_worker_*` gauges from the shared queue poller (#1254).

## [3.14.25] - 2026-12-26

### Changed

- The manifest documents the CLIENT spans the pod makes to the db and dispatcher pods, recorded from flow tests that run its bundle rendering, cache eviction and history worker over the real clients (#1254).

## [3.14.24] - 2026-12-25

### Changed

- Pins `discord_core` 3.87.0: the `http.client.*` metrics no longer carry the peer's host label (#1254).

## [3.14.23] - 2026-12-24

### Changed

- Pins `discord_core` 3.86.0, which no longer has the peer route check or `GET /_contract/routes` (#1254). The manifest and telemetry page document `event_loop_lag_seconds`, which a test of the pod's own `run_loop` now exports.

## [3.14.22] - 2026-12-24

### Changed

- No longer starts the peer route check or serves `GET /_contract/routes`, and passes no `seam_contract` to its clients (#1254). The `seam_contract_breach` metric is no longer emitted.

## [3.14.21] - 2026-12-24

### Changed

- Pins `s3-client` 0.6.1: every `s3_client` span ends OK, or ERROR `cancelled` when the call is cancelled, instead of UNSET (#1254).

## [3.14.20] - 2026-12-24

### Changed

- Pins `discord_core` 3.85.0: a cancelled span ends ERROR with the description `cancelled` instead of UNSET (#1254).

## [3.14.19] - 2026-12-23

### Changed

- Reports `queue_oldest_wait_seconds` for `download_result` and `history_event`, from how long the poller has watched each list's head (#1254).

## [3.14.18] - 2026-12-23

### Changed

- Pins discord-core 3.82.0 (loops can register as non-gating, which this pod does not use) so every pod runs one core (#1254).

## [3.14.17] - 2026-12-23

### Changed

- Pins discord-core 3.81.0 (the dispatch queue's depth reporting, which this pod does not use) so every pod runs one core (#1254).

## [3.14.16] - 2026-12-23

### Changed

- Bump discord_core to 3.80.0 (the dispatch queue is one queue per guild); nothing in this pod changes (#1254).

## [3.14.15] - 2026-12-23

### Changed

- `broker.process_download_result` is a child of the track's root and still links the command and the download, so a track's result is in the same trace as its search and download (#1254).
- Pinned to core 3.79.0, which adds `consumer_span(parent=)` and `MediaRequest.trace_parent` (#1254).

## [3.14.14] - 2026-12-23

### Changed

- Retiring a finished song's queue-bucket object (promoting it to the cache, then deleting it) runs under a `broker.retire_download` span of its own, linked to the request that ended the entry and ERROR when the copy failed. The failure was only logged, and the work ran in a task that inherited the finished request's context (#1254).

## [3.14.13] - 2026-12-22

### Changed

- The wake intent the download-result worker submits carries that worker's span, so the gateway's span for it links back to the result that queued the track. `broker.process_download_result` is opened through `consumer_span` and says its queue (#1254).
- Pins discord-core 3.78.0.

## [3.14.12] - 2026-12-22

### Changed

- The telemetry manifest and docs list the `{METHOD} unmatched` server span that core 3.78.0 opens for a request that matched no route (#1254).

## [3.14.11] - 2026-12-22

### Changed

- Each history record is processed under a `broker.record_history_event` CONSUMER span carrying `queue=history_event`, so a failing record counts under the consumer error rate; a failed attempt, a give-up and a dropped record are ERROR. Pin discord-core to 3.77.0 (#1254).

## [3.14.10] - 2026-12-22

### Changed

- Pin discord-core to 3.76.0, which drops the unused `worker_pod_main_loop` (#1254).

## [3.14.9] - 2026-12-22

### Changed

- Pins core 3.75.0. The metrics poller is a watched worker (`worker_healthy{worker="broker_metrics"}`), so gauges frozen by a dead poller read as a stalled worker, and the pod names itself on the lifecycle from the top of its entrypoint (#1254).

## [3.14.8] - 2026-12-22

### Changed

- Pin discord-core to 3.74.0: liveness pings Redis, `/ready` waits for tracked servers, `pod_ready_check` carries a `probe` label.

## [3.14.7] - 2026-12-22

### Changed

- Tests: dropped the check that liveness ignores Redis; it asks Redis from `discord_core` 3.74, where the behaviour is tested (#1254).

## [3.14.6] - 2026-12-22

### Changed

- Pinned `discord_core` to 3.72.0 (#1254).

## [3.14.5] - 2026-12-21

### Changed

- The pod closes its dispatch client in CLOSING, after the drain, so the sends it has in flight land before the session goes. Pins core 3.71.0 (#1254).

## [3.14.4] - 2026-12-21

### Changed

- Pins core 3.70.0: the `api_requests` counter and `pod_lifecycle_drain_seconds` are gone from this pod's metrics (request counts come from the span metrics, `traces_span_metrics_calls`; a drain's length from `pod_lifecycle_phase`). See #1254.
- The heartbeat that finds the claim alive and the empty gateway-intent claim are marked idle, like the poll and claim miss, so the collector drops them before Tempo.

## [3.14.3] - 2026-12-21

### Changed

- The manifest documents `discord.idle_poll` and a 200 status on the claim and heartbeat request spans, which the polls now carry (#1254).

## [3.14.2] - 2026-12-21

### Changed

- Pins core 3.69.0. Calls to a peer have one CLIENT span, named by route like the peer's request span and its parent (`enable_request_spans()` at startup). The HTTP server's requests each get one SERVER span from the base, named `{METHOD} {route}` with `http.route` and `api_version`; handlers no longer open their own SERVER spans (the `broker.checkout`-style names are gone). See #1254. A guild-queue poll with no news and a claim with nothing to claim are marked `discord.idle_poll`.

## [3.14.1] - 2026-12-20

### Changed

- Drops the gauges the shared families replaced: the `heartbeat` calls and descriptions go (`worker_healthy`/`server_up` stay), and the pod's per-queue depth gauges go where `queue_depth` already reports them. Pins core 3.65.0. See #1254.

## [3.14.0] - 2026-12-20

### Changed

- Reports its queue depth on the shared `queue_depth{queue, state}` family (and its oldest wait on `queue_oldest_wait_seconds` where it has one), beside the gauge it emits today. Pins core 3.64.0. See #1254.

## [3.13.20] - 2026-12-20

### Changed

- Declared the service name this pod's telemetry is emitted under (`service:`) in telemetry.yaml; no runtime change

## [3.13.19] - 2026-12-20

### Changed

- Pins discord-core to core-v3.63.0, which fixes `worker_healthy` reporting only the first worker registered in a process. See #1254.

## [3.13.18] - 2026-12-20

### Changed

- Pins discord-core to core-v3.62.0. Its workers publish `worker_healthy` next to `heartbeat`, and its HTTP server publishes `server_up`. `heartbeat` keeps emitting until the dashboards and alerts have moved. See #1254.

## [3.13.17] - 2026-12-20

### Changed

- Pin discord-core to core-v3.61.0 (`Worker.watched` and `Worker.stop` in `run_pod`). The broker now starts, drains and closes through core's `run_pod`: on SIGTERM its HTTP server refuses new requests and its history and download-result workers stop taking items in one step, and the pod waits for the item each is on (within the drain budget) before it waits out queue-bucket clean-ups and closes its clients and Redis. The pod registers each worker's loop health and heartbeat gauge, so `HistoryWorker.run` and `DownloadResultWorker.run` now take the `LoopHealth` entry as an argument instead of registering one; the broker server's `heartbeat{background_job="broker"}` is published by core's `AiohttpServerBase` (`SERVER_NAME`). Same series and labels as before. See #1254.

## [3.13.16] - 2026-12-20

### Changed

- Pin discord-core to core-v3.60.0 (`run_pod`, `Worker`, the server-up gauge in `AiohttpServerBase`, `PodName`). See #1254.

## [3.13.15] - 2026-12-19

### Changed

- Documented the heartbeat and pod lifecycle gauges in telemetry.yaml now that the plugin reads gauges after every test; no runtime change

## [3.13.14] - 2026-12-19

### Changed

- Added telemetry.yaml, the manifest the pod's tests are checked against (otel-contract); no runtime change

## [3.13.13] - 2026-12-19

### Changed

- Installed s3-client with its otel extra (s3_client.<call> CLIENT spans) and moved the discord-core pin to core-v3.59.2, which pins the opentelemetry-sdk 1.46.2 the extra needs

## [3.13.12] - 2026-12-19

### Changed

- Bumped tnoff/s3-client to v0.6.0

## [3.13.11] - 2026-12-19

### Changed

- Bumped tnoff/discord-bot to v3.59.1

## [3.13.10] - 2026-12-18

### Changed

- Pin discord-core to core-v3.59.0 (the pod exports `pod_lifecycle_drain_seconds`). No behaviour change here. See #1349.

## [3.13.9] - 2026-12-18

### Changed

- Pin discord-core to core-v3.58.0 (`bot_lifecycle` can drive the pod lifecycle). No behaviour change here. See #1349.

## [3.13.8] - 2026-12-17

### Changed

- Pinned core-v3.57.0 and removed the history and download-result workers' own `mark_stopped`. The pod's drain now makes every loop read as stopped, so the probe and the `heartbeat` gauge agree through it. A worker that exits for any other reason (an unexpected error out of its loop) is no longer hidden as "stopped" and goes stalled instead. See #1349.

## [3.13.7] - 2026-12-17

### Changed

- Pinned core-v3.56.0 and put the broker on the pod lifecycle: it begins as `broker`, is `RUNNING` once its jobs are scheduled, `DRAINING` while the HTTP server and background jobs finish, `CLOSING` while the outbound clients and Redis close, and `STOPPED` at the end. The phase is exported as `pod_lifecycle_phase{pod="broker"}`, so a broker killed mid-drain shows in metrics. The history and result workers still mark their own loops stopped; those go once loop health reads the lifecycle itself. See #1349.

## [3.13.6] - 2026-12-17

### Changed

- Pinned core-v3.55.0 and dropped the broker's own copy of the shutdown drain for core's `drain_tasks`. The pod now takes its SIGTERM handling from `shutdown_event_signals` like the other no-bot pods, and closes its outbound clients (the video-cache catalog, the history and result workers' db and playlist clients) before Redis, the reverse of startup, as the commands pod already did. The drain's log lines now read `Main :: Broker :: ...`. See #1349.

## [3.13.5] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.54.0, which adds the `event_loop_lag_seconds` gauge: the max asyncio event-loop wake-up lag per export window.

## [3.13.4] - 2026-12-16

### Changed

- SCAN passes over the keyspace now ask for 500 keys per call instead of Redis's default of 10. The metrics refresh and the reapers scan every 15-30s, and with a growing keyspace they were the largest source of idle Redis commands (about 25 a second).

## [3.13.3] - 2026-12-16

### Changed

- The download-result and history workers log and back off when their idle wait fails, instead of ending silently. The wait sits outside the pass guard, so an error there used to stop the worker with nothing logged while its queue grew.

## [3.13.2] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.1, which keeps wake-signal waits under the Redis socket timeout.

## [3.13.1] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.0. The result and history wake tokens are written with `WakeSignal.notify_quietly`, replacing `BrokerWake`.

## [3.13.0] - 2026-12-16

### Changed

- Idle broker workers now block on a wake token instead of polling once a second: the download-result worker is woken by the `/downloads` handler adding a result (and by a result being put back or reaped from a dead worker), and the history worker by a play record being queued or put back. Both still look after 5s, and a token that cannot be written is logged and never fails the request (#1355).

## [3.12.4] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.52.0.

## [3.12.3] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.51.0.

## [3.12.2] - 2026-12-15

### Changed

- Bumped tnoff/discord-bot to v3.50.1

## [3.12.1] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.50.0 (the `/v1` APIs of the broker, downloader and search pods are retired).

## [3.12.0] - 2026-12-15

### Changed

- Stops answering the result-poll routes (`GET /results/next`, `POST /search-results`, `GET /search-results/next`) and drops the search-result queue, its `result_type="search"` depth series and the `result_fetch` counter; `result_queue_depth{result_type="download"}` stays as the download-result worker's backlog (#1396).

## [3.11.3] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.49.0 (broker, downloader and search APIs are on `/v2`; clients call `/v2`, and the broker, downloader and search pods answer `/v1` and `/v2`).

## [3.11.2] - 2026-12-14

### Changed

- The broker answers the three result-poll routes at `/v1` only, as their own routes, and the rest of its API under both `/v1` and `/v2` (#1396).

## [3.11.1] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.48.0 (drops the broker client's `next_result`; nothing reads download results back any more).

## [3.11.0] - 2026-12-14

### Changed

- The broker now hands finished downloads on itself: a download-result worker claims each result from the Redis list (`LMOVE` onto a per-worker processing list, acknowledged once handled, put back by any pod's reaper if its worker dies) and queues the track for the guild's player, adds the playlist item or fails the request, so a result is no longer lost between a pop and the hand-off (#1396). Adds `download_results_processed` and `download_results_processing` metrics and the `download_result_worker` heartbeat; reads `music.player.queue_max_size`. `GET /results/next` still works, so the commands pod's loop can be removed afterwards.

## [3.10.8] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.47.1 (drops the 1Hz status poller and the broker client's search-result calls).

## [3.10.7] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.46.0 (database API /v1 retired).

## [3.10.6] - 2026-12-13

### Changed

- Pinned discord-core to core-v3.45.0 (database API v2).

## [3.10.5] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.4

## [3.10.4] - 2026-12-12

### Changed

- Bumped tnoff/dappertable to v1.1.16

## [3.10.3] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.3

## [3.10.2] - 2026-12-11

### Changed

- Pins core-v3.44.0 (#1356).

## [3.10.1] - 2026-12-10

### Changed

- Bumped discord_core to core-v3.43.0

## [3.10.0] - 2026-12-10

### Changed

- A bundle can be created with a caller-chosen uuid, told how many requests it will get so it finalizes on the last one, stopped so later requests are discarded, and failed so the broker deletes it and messages the channel. This is the broker half of expanding `!play` in the search pod (#1356).
- Bumped tnoff/discord-bot to v3.42.0

## [3.9.3] - 2026-12-10

### Changed

- Bumped s3-client to v0.5.1 and installed it with the `oci` extra, so the pod can reach Oracle Object Storage's native API directly (`S3_BACKEND=oci`, with the pod's resource principal) instead of through an rclone sidecar. Nothing changes until the environment sets `S3_BACKEND`: without it the pod still signs S3 requests exactly as before.

## [3.9.2] - 2026-12-09

### Changed

- Attaching a request to a bundle is now safe to repeat: a request already on the bundle, or arriving after `finalize_bundle`, is left off instead of adding a second row and count (#1356).

## [3.9.1] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.41.0

## [3.9.0] - 2026-12-08

### Changed

- The broker now lets its background jobs finish before it exits, the same rule the queue-consumer pods got from `worker_pod_main_loop`. The history worker and the metrics poller were scheduled fire-and-forget, so on SIGTERM the pod closed Redis and the db clients while the history worker could be holding a play record it had already popped; the record (a play count and a history-playlist entry) was lost. The task handles are now kept, and after the shutdown event the pod waits up to `TASK_DRAIN_SECONDS` (20s) for them, side by side with the HTTP drain and before Redis and the clients close. A job still running after that is cancelled with a WARNING. A record the worker was still writing when the budget ran out is put back on the list (`requeue_history_event`) rather than dropped, and the parts already written are remembered, so the play is not counted twice.

## [3.8.31] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.40.3

## [3.8.30] - 2026-12-06

### Changed

- The broker uses the `s3-client` package (pinned to v0.3.0) instead of `discord_core.utils.integrations.s3`. Behaviour is the same apart from the additions in the package itself: the synchronous calls send with urllib3 rather than requests, and keys with a `.` or `..` segment are refused.

## [3.8.29] - 2026-12-05

### Changed

- The broker no longer takes `download_max_retries` / `search_max_retries` or reads `max_download_retries` / `max_youtube_music_search_retries` from its config; they only fed the retry note removed in 3.8.28.

## [3.8.28] - 2026-12-04

### Changed

- A retrying download no longer posts a "Retrying ... (attempt N/M)" note with the raw error. The request table keeps its "Failed, will retry" row, and the error reaches the channel only in the failure summary once retries are exhausted.

## [3.8.27] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.40.0

## [3.8.26] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.39.0

## [3.8.25] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.38.0

## [3.8.24] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.37.0

## [3.8.23] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.36.0

## [3.8.22] - 2026-11-30

### Changed

- Bumped tnoff/discord-bot to v3.35.0

## [3.8.21] - 2026-11-29

### Changed

- Bumped tnoff/discord-bot to v3.34.0

## [3.8.20] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.1

## [3.8.19] - 2026-11-28

### Changed

- Bumped tnoff/dappertable to v1.1.15

## [3.8.17] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.0

## [3.8.16] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.32.0

## [3.8.15] - 2026-11-27

### Changed

- Bumped tnoff/discord-bot to v3.31.0

## [3.8.14] - 2026-11-26

### Changed

- Bumped tnoff/dappertable to v1.1.14

## [3.8.13] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.30.0

## [3.8.12] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.29.0

## [3.8.11] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.28.0

## [3.8.10] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.27.0

## [3.8.9] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.26.0

## [3.8.8] - 2026-11-25

### Changed

- The broker's S3 calls (cache flush and eviction, discarding a queued song, the corrupt-object check) now use discord_core's asyncio S3 client instead of running the blocking one in a worker thread. Needs discord_core 3.25.0 (pinned by #1239).

## [3.8.7] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.25.0

## [3.8.6] - 2026-11-25

### Changed

- Retry lifecycle updates with `notify=False` no longer render a "Retrying..." note.

## [3.8.5] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.24.1

## [3.8.4] - 2026-11-25

### Changed

- Cache eviction (`evict_cache`) now deletes objects in a worker thread (`asyncio.to_thread`) instead of calling `delete_file` on the event loop, which blocked the broker for every object removed. Also dropped the stale boto3 comments, and the import-chain test now asserts boto3 is absent.

## [3.8.3] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.24.0

## [3.8.2] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.23.8

## [3.8.1] - 2026-11-10

### Changed

- Bumped tnoff/discord-bot to v3.23.3

## [3.8.0] - 2026-11-06

### Changed

- Bumped the discord_core pin to core-v3.23.0. `POST /cache/report-corrupt` takes a gateway's report that a cached object failed its digest, re-reads the object itself, and evicts it (catalog row first, then the object) only if its own read fails the digest check too. A healthy object, one the catalog does not hold for the request, a key with no digest, or an object that cannot be read at all is left alone. `HttpVideoCacheStore.remove_video_cache` takes `base_paths`.

## [3.7.3] - 2026-11-05

### Changed

- Bumped the discord_core pin to core-v3.22.4: a lost-fragment yt-dlp failure counts as a known transient, and the VideoCacheStore protocol declares `ready_remove(evict_all)`.

## [3.7.2] - 2026-11-05

### Changed

- A played song whose catalog entry fails, or whose video the catalog already holds under another key, no longer leaves an object in the cache bucket that nothing would evict. Shutdown now waits (up to 20 seconds) for queue-bucket clean-ups still running, so a song finishing as the pod rolls is promoted instead of being left to the queue bucket expiry.

## [3.7.1] - 2026-11-04

### Changed

- Moved the test code that several test modules each carried a copy of into shared helpers, so the tests no longer need the `duplicate-code` pylint suppression.

## [3.7.0] - 2026-11-04

### Changed

- Support separate queue and cache buckets (#1188). With `music.storage.cache_bucket_name` set, a fresh download is no longer cataloged when it finishes downloading; after a track plays to the end the broker copies it from the queue bucket to the cache bucket, catalogs it there and deletes the queue object (`RedisBroker.retire_download`). Skipped, cleared and closed tracks only lose their queue object. Checkout and cache eviction pick the bucket from the key prefix, and `--flush-cache` works on the cache bucket. Without `cache_bucket_name` nothing changes.

## [3.6.5] - 2026-11-03

### Changed

- Removed pylint suppressions that suppress nothing (`--enable=useless-suppression` is clean) or repeat what `.pylintrc` already disables, and hoisted the local imports into the module headers.

## [3.6.4] - 2026-11-03

### Changed

- Bumped the discord_core pin to core-v3.22.0, which lets an object key carry a content digest that `get_file` and `upload_file` verify.

## [3.6.3] - 2026-11-03

### Changed

- Bumped tnoff/discord-bot to v3.21.3

## [3.6.2] - 2026-11-03

### Changed

- Bumped tnoff/dappertable to v1.1.13

## [3.6.1] - 2026-11-01

### Changed

- Add `discord-broker CONFIG --flush-cache` (`--yes` skips the prompt), run inside the broker pod to delete every cached download no queue, bundle or player holds. `MediaBrokerBase.evict_cache(evict_all=...)` returns the number of entries removed and `cache_cleanup` is now a wrapper around it. `HttpVideoCacheStore.ready_remove` takes `evict_all`.

## [3.6.0] - 2026-11-01

### Changed

- Opening a guild's queue (`POST /guilds/{id}/open`) now ensures the guild's history playlist, so it exists, at playlist index 0, from the first command (#1030). It runs off the request and is best-effort: a failure is logged and never fails the open, and the first recorded play creates the playlist anyway. This was the gateway's one database call; it needs the broker's `general.database_http_url`, as the history worker already does. Deploy this before the gateway image that stops making the call.

## [3.5.18] - 2026-11-01

### Changed

- Docs only: the history-store module docstring no longer says the analytics client lives in `discord_core` (it moved to the commands pod, #1030).

## [3.5.17] - 2026-11-01

### Changed

- Bump the `discord_core` pin to core-v3.18.0: the dispatch seam's route check now includes the guild-roles routes, so this pod expects the dispatcher to serve them (it has since #1166). The pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.5.16] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.17.0, which adds the guild-roles contract (#1030). Nothing in this pod uses it yet; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.5.15] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.15.0: no behavior change for this pod. The release only adds the guild-teardown route to the commands seam; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.5.14] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.1: `/health` on this pod no longer pings Redis, so a Redis outage longer than roughly 60 to 90 seconds no longer fails three liveness probes in a row and restarts the pod for a fault a restart cannot fix. Liveness still fails for a stalled background loop (staleness window, 300 s by default), so a much longer outage can still restart it. The Redis `PING` moved to `/ready`, which nothing in Kubernetes probes today.

## [3.5.13] - 2026-10-29

### Changed

- Test-only: the `BrokerHealthServer` tests now pin liveness (`/health`) staying ok when Redis is away and readiness (`/ready`) reporting it, following the `discord_core` change that stopped the Redis ping from being a liveness check. No behavior change in this package until its `discord_core` pin is bumped to that release.

## [3.5.12] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.0 (#1030): the guild-teardown contract (`HttpCommandsClient.teardown_guild`) is available to the commands pod and the gateway.

## [3.5.11] - 2026-10-28

### Changed

- Bump the `discord_core` pin to core-v3.13.0 (#1030): `playlist.queue` carries its shuffle and count arguments (`PlaylistQueueArgs`).

## [3.5.10] - 2026-10-27

### Changed

- Bump the `discord_core` pin to core-v3.12.0 (#1030): the shared music clients, `TrackQueuer` and the `PlayerGateway` Protocol are available to the commands pod.

## [3.5.9] - 2026-10-27

### Changed

- Docstring only: `http_history_stores` points at the shared playlist and analytics stores in `discord_core`.

## [3.5.8] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.11.0 (#1030): the playlist store and `playlist_public_view` are available to the commands pod.

## [3.5.7] - 2026-10-25

### Changed

- Docstring only: point at where the playlist store client now lives.

## [3.5.6] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.10.0 (#1030): the markov store and `markov.on` arguments are available to the commands pod.

## [3.5.5] - 2026-10-25

### Changed

- Bumped tnoff/dappertable to v1.1.12

## [3.5.4] - 2026-10-23

### Changed

- Bump the `discord_core` pin to core-v3.9.0 (#1030): loops can treat a peer outage as non-fatal to liveness.

## [3.5.3] - 2026-10-22

### Changed

- Bump the `discord_core` pin to core-v3.8.0 (#1030, Phase 2): the commands route is part of the peer route check.

## [3.5.2] - 2026-10-21

### Changed

- Bump the discord_core pin to 3.7.0, which adds the commands contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.5.1] - 2026-10-21

### Changed

- Bumped tnoff/dappertable to v1.1.11

## [3.5.0] - 2026-10-20

### Changed

- Changed the supported Python floor to 3.13 (3.11 and 3.12 dropped): tox now runs py313-py315 with pylint and bandit on 3.15, and requires-python is >=3.13 (tox and Dockerfiles are repo-wide)

## [3.4.5] - 2026-10-20

### Changed

- Bump the discord_core pin to 3.5.1 (#1030)

## [3.4.4] - 2026-10-19

### Changed

- Serve the gateway-intent routes (#1030, Phase 2) and bump the discord_core pin from core-v3.4.3 to core-v3.5.0, which declares them. A gateway holds the voice connection, so another pod (the commands pod) cannot make it join, stop or wake a player; it writes an intent to the broker and the gateway claims it with a short poll. `workers/gateway_intents.py` is the Redis side: intents are ordered by a sequence number, a claim leases them to one gateway for 10s (so a slow join is not handed out twice and a gateway that dies mid-claim is covered), they expire unclaimed after 30s, and a second `wake` for a guild that has one pending is not stored. `servers/gateway_intent_handlers.py` is the mixin on `BrokerHttpServer`; the empty claim answers 204 and opens no span. The routes stay in core's `routes/gateway_intents.py` for now, so the broker seam tests expect the union of both registries; folding them into `routes/broker.py` is a later core release.

## [3.4.3] - 2026-10-13

### Changed

- Bumped the `discord-core` pin to 3.4.3.

## [3.4.2] - 2026-10-12

### Changed

- Bumped tnoff/dappertable to v1.1.10

## [3.4.1] - 2026-10-11

### Changed

- Tests only: stop building `PlayerSession` with the removed `queue` field (core 3.3.0, #1048).

## [3.4.0] - 2026-10-09

### Changed

- Add the broker history worker: when a track plays out (not skipped), finish queues a play record in Redis and a worker drains it into the db pod, counting the play in the guild's analytics and adding it to the guild's history playlist (skipping plays replayed from history). Records are retried when the db cannot answer, kept in play order, and dropped only if they can never succeed. Adds heartbeat and history_event_queue_depth metrics and music.playlist.server_playlist_max_size to the broker config. Needs general.database_http_url; without it nothing is recorded and a warning says so (#1048).

## [3.3.0] - 2026-10-09

### Changed

- Render the guild's play-order message from the broker (a port of MusicPlayer.get_queue_order_messages) on every queue change, in the text channel given to open; open now takes that channel, moves the message when it changes, and puts a track the previous gateway started and never finished back at the head of the queue. Keeps a durable current-track marker (gcurrent) for that recovery. Bump the discord-core pin to core-v3.2.0 (#1048).

## [3.2.0] - 2026-10-09

### Changed

- Serve the guild-queue routes (14 under /guilds/{guild_id}): queue, claim, heartbeat, skip, finish, history, close/open and a cheap /queue/state poll, over the GuildQueueBroker added in 3.1.0 (#1048). Bump the discord-core pin to core-v3.1.0.

## [3.1.0] - 2026-10-09

### Changed

- Add the per-guild player queue to the broker (GuildQueueRegistry and GuildQueueBroker): ordered queue, claim/confirm, now-playing record, skip marker, history and a change version, as Redis Lua operations. No routes yet; nothing calls it until the gateway cutover (#1048). Entries now store cache_hit.

## [3.0.7] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.5.

## [3.0.6] - 2026-10-08

### Changed

- Remove the unused broker prefetch (POST /prefetch, prefetch on the broker engine and client); prefetch is done by the player (#1036).

## [3.0.5] - 2026-10-08

### Changed

- Finish the checkout cleanup: no guild_path on checkout, a miss answers {}, BrokerEntry drops guild_file_path, and InMemoryMediaSearchClient is now LocalMediaSearchClient (#1036).

## [3.0.4] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.3.

## [3.0.3] - 2026-10-08

### Changed

- Drop the single-process leftovers from the broker seam: checkout always answers with an s3_key, and stale comments are cleaned up (#1036).

## [3.0.2] - 2026-10-06

### Changed

- Bumped tnoff/dappertable to v1.1.9

