# Changelog

## [3.20.52] - 2027-01-02

### Changed

- Pin discord_core to core-v3.112.0: the dispatch client posts one guild's sends and deletes one after another, and the dispatch queue no longer ties within a millisecond, so a command's messages keep their order (#1431).

## [3.20.51] - 2027-01-01

### Changed

- Pin discord_core to core-v3.111.0 (#1431).

## [3.20.50] - 2027-01-01

### Changed

- Pin core 3.110.0.

## [3.20.49] - 2027-01-01

### Changed

- Run `apt-get upgrade` in the image so Debian security fixes published after the base tag was built are included.

## [3.20.48] - 2027-01-01

### Changed

- Pin core 3.109.0. main() calls load_pod_config instead of repeating enable_request_spans and parse_and_validate_config.

## [3.20.47] - 2027-01-01

### Changed

- Pin core 3.108.0. The Redis check, health server and bind address come from the shared pod setup helpers.

## [3.20.46] - 2027-01-01

### Changed

- Correct the module docstring on scaling: a pool mode drives worker_count loops, and more pods help only with a different egress IP.

## [3.20.45] - 2026-12-31

### Changed

- Pin discord_core to core-v3.107.0 (the playlist routes keyed by a row id take an optional guild_id).

## [3.20.44] - 2026-12-31

### Changed

- Pin discord_core to core-v3.106.0 (shard support for the dispatcher work queue, off until configured; take_payload removed).

## [3.20.43] - 2026-12-30

### Changed

- Pin discord_core to core-v3.104.0. The round-robin pop now claims the head of a guild queue before removing it (no window with the request in neither place), and a request the reaper gives up on after repeated worker loss is reported to the broker as failed, so the user stops seeing it download until the record expires (#1609).

## [3.20.42] - 2026-12-30

### Changed

- `downloader.process_request` spans now carry `download.outcome` once a request is final: `ok` (first attempt), `ok_after_retry`, `rejected` (the video was declined) or `failed`. A retried attempt carries none and stays OK, so the error rate is unchanged; the point is that the share of finished tracks that needed retries, or failed, can now be read from span metrics once the collector keeps `download.outcome` as a dimension. Before this, a spell of YouTube blocking was invisible until a request used up all its retries.

## [3.20.41] - 2026-12-29

### Changed

- A video that still reports "Requested format is not available" after the last retry is now a failed download (`retry_limit_exceeded`) instead of a rejection. Every exit being flagged by YouTube is not a verdict on the video, so it no longer lands under "Rejected Requests" with "Video is not available in requested format"; it gets the same retry-limit message as the bot-flag and unrecognised-error cases.

## [3.20.40] - 2026-12-29

### Changed

- Pin discord_core to core-v3.103.1 (a dispatcher take refuses a guild a worker already holds).

## [3.20.39] - 2026-12-29

### Changed

- Pins discord_core 3.103.0 (adds ClaimedPops, RedisClaimMixin and the search worker's holding/reap_claims hooks, #1609).
- A popped download is kept under a claim (`ClaimedPops`) with a heartbeat while it runs, and a reaper queues it again when its pod is gone, so a pod killed mid-download costs a repeat instead of leaving the request `in_flight` for a day. A request taken three times without finishing is dropped and logged (#1609).

## [3.20.38] - 2026-12-29

### Changed

- The manifest declares `s3_client.upload_file_async` (a finished download going to the queue bucket), observed by a test over the real client, and no longer ignores the `s3_client` scope (#1254).

## [3.20.37] - 2026-12-29

### Changed

- Comment only: the `server_up` naming convention is `<pod>_server` (#1254).

## [3.20.36] - 2026-12-29

### Changed

- Pins discord_core 3.101.0, which keeps the dispatch worker's taken item in flight so a hard kill repeats it instead of losing it (#1609).

## [3.20.35] - 2026-12-29

### Changed

- Pins `discord_core` 3.100.0, which retires the broker's `/v2` and drops the `seam_response_invalid` counter (#1254).

## [3.20.34] - 2026-12-28

### Changed

- Moves to core 3.99.0, which fences the dispatch queue's lane holds and bundle locks (#1431).

## [3.20.33] - 2026-12-28

### Changed

- Pins `discord_core` 3.97.0, which moves the broker's API to `/v3` beside `/v2` (#1254).

## [3.20.32] - 2026-12-28

### Changed

- Moves to core 3.96.0, which retires the db API's `/v2` and the `video_cache` catalog routes (#1571).

## [3.20.31] - 2026-12-27

### Changed

- Moves to core 3.95.0 (db API `/v3`) (#1571).

## [3.20.30] - 2026-12-27

### Changed

- Pinned s3-client 0.6.2, which ends the span of a read of a missing object OK with `found` false instead of ERROR, so a cache miss no longer counts as a failed S3 call.

## [3.20.29] - 2026-12-27

### Changed

- Pinned `discord_core` 3.94.0, which adds the database API's cache link routes (#1571).

## [3.20.28] - 2026-12-27

### Changed

- Pins `discord_core` 3.92.0, which moves the search pod's API to `/v4` beside `/v3` (#1254).

## [3.20.27] - 2026-12-27

### Changed

- Pins `discord_core` 3.90.0, which moves the search pod's API to `/v3` beside `/v2` (#1254).

## [3.20.26] - 2026-12-27

### Changed

- The manifest documents the CLIENT spans the pod makes to the broker (`PUT /v2/requests/{uuid}/status`, and the result registration on `POST /v2/downloads`), recorded from a flow test that runs the worker over the real broker client (#1254).

## [3.20.25] - 2026-12-26

### Changed

- Pin discord_core 3.88.0, which drops the `queue_worker_*` gauges from the shared queue poller (#1254).
- Stop exporting the `queue_worker_*` gauges; the queue is on `queue_depth` and `queue_oldest_wait_seconds`, and the backoff window is logged (#1254).

## [3.20.24] - 2026-12-25

### Changed

- The manifest documents the `GET unmatched` span a request for a route the pod does not serve produces (#1254).

## [3.20.23] - 2026-12-25

### Changed

- Pins `discord_core` 3.87.0: the `http.client.*` metrics no longer carry the peer's host label, which was about 700 series on this pod (#1254).

## [3.20.22] - 2026-12-24

### Changed

- Pins `discord_core` 3.86.0, which no longer has the peer route check or `GET /_contract/routes` (#1254). The manifest and telemetry page document `event_loop_lag_seconds`, which a test of the pod's own `run_loop` now exports.

## [3.20.21] - 2026-12-24

### Changed

- No longer starts the peer route check or serves `GET /_contract/routes`, and passes no `seam_contract` to its clients (#1254). The `seam_contract_breach` metric is no longer emitted.

## [3.20.20] - 2026-12-24

### Changed

- Pins `s3-client` 0.6.1: every `s3_client` span ends OK, or ERROR `cancelled` when the call is cancelled, instead of UNSET (#1254).

## [3.20.19] - 2026-12-24

### Changed

- Pins `discord_core` 3.85.0: a cancelled span ends ERROR with the description `cancelled` instead of UNSET (#1254).

## [3.20.18] - 2026-12-23

### Changed

- Reports `queue_oldest_wait_seconds` for the download queue, read exactly from the queue time in each request's score (#1254).

## [3.20.17] - 2026-12-23

### Changed

- Pins discord-core 3.82.0 (loops can register as non-gating, which this pod does not use) so every pod runs one core (#1254).

## [3.20.16] - 2026-12-23

### Changed

- Pins discord-core 3.81.0 (the dispatch queue's depth reporting, which this pod does not use) so every pod runs one core (#1254).

## [3.20.15] - 2026-12-23

### Changed

- Bump discord_core to 3.80.0 (the dispatch queue is one queue per guild); nothing in this pod changes (#1254).

## [3.20.14] - 2026-12-23

### Changed

- `downloader.process_request` is a child of the track's root (`MediaRequest.trace_parent`) and still links the command, so the download, with `create_source` under it, is part of the track's trace instead of a trace of its own (#1254).
- Pinned to core 3.79.0, which adds `consumer_span(parent=)` and `MediaRequest.trace_parent` (#1254).

## [3.20.13] - 2026-12-22

### Changed

- The download and the audio post-processing run with `asyncio.to_thread`, so `downloader.create_source` and `audio.edit_file` are children of the `downloader.process_request` span for the item instead of roots of traces of their own. Before, the worker's real job, the download, was in a separate trace from the span that counted it (#1254).

## [3.20.12] - 2026-12-22

### Changed

- Pins discord-core 3.78.0 (#1254).

## [3.20.11] - 2026-12-22

### Changed

- Each claimed download request is processed under a `downloader.process_request` CONSUMER span carrying `queue=download`, linked to the span that queued it. A terminal failure is ERROR, a user-caused rejection stays OK, and a request put back because every exit was busy is marked an idle poll. Pin discord-core to 3.77.0 (#1254).

## [3.20.10] - 2026-12-22

### Changed

- Pin discord-core to 3.76.0, which drops the unused `worker_pod_main_loop` (#1254).

## [3.20.9] - 2026-12-22

### Changed

- Pins core 3.75.0. The pod builds its own `PodSpec` and calls `run_pod` like every other pod, instead of going through `worker_pod_main_loop`. The metrics poller is a watched worker (`download_metrics`); the egress probes stay unwatched, because an unreachable proxy must not restart a pod that is downloading fine (#1254).

## [3.20.8] - 2026-12-22

### Changed

- Documents the `discord_core.workers.poller` ERROR log: the queue metrics refresh loop moved there in core 3.75, and the old `queue_metrics` entry stays for the core this pod is pinned to (#1254).

## [3.20.7] - 2026-12-22

### Changed

- Pin discord-core to 3.74.0: liveness pings Redis, `/ready` waits for tracked servers, `pod_ready_check` carries a `probe` label.

## [3.20.6] - 2026-12-22

### Changed

- Pinned `discord_core` to 3.72.0 (#1254).

## [3.20.5] - 2026-12-21

### Changed

- Pins core 3.71.0 (#1254).

## [3.20.4] - 2026-12-21

### Changed

- Pins core 3.70.0: the `api_requests` counter and `pod_lifecycle_drain_seconds` are gone from this pod's metrics (request counts come from the span metrics, `traces_span_metrics_calls`; a drain's length from `pod_lifecycle_phase`). See #1254.

## [3.20.3] - 2026-12-21

### Changed

- Pins core 3.69.0. Calls to a peer have one CLIENT span, named by route like the peer's request span and its parent (`enable_request_spans()` at startup). The HTTP server's requests each get one SERVER span from the base, named `{METHOD} {route}` with `http.route` and `api_version`; handlers no longer open their own SERVER spans (the `broker.checkout`-style names are gone). See #1254.

## [3.20.2] - 2026-12-20

### Changed

- Drops the gauges the shared families replaced: the `heartbeat` calls and descriptions go (`worker_healthy`/`server_up` stay), and the pod's per-queue depth gauges go where `queue_depth` already reports them. Pins core 3.65.0. See #1254.

## [3.20.1] - 2026-12-20

### Changed

- Removed the daily egress report: the `--egress-report` flag, `music.download.egress_report`, and the per-exit outcome tracker that fed it (`music.download.storage.egress_stats_bucket_name`). The report was the only thing that rolled up and deleted the tracker's raw objects, so the tracker goes with it. A config that still sets either key is warned at startup and otherwise ignored.

## [3.20.0] - 2026-12-20

### Changed

- Reports its queue depth on the shared `queue_depth{queue, state}` family (and its oldest wait on `queue_oldest_wait_seconds` where it has one), beside the gauge it emits today. Pins core 3.64.0. See #1254.

## [3.19.26] - 2026-12-20

### Changed

- Declared the service name this pod's telemetry is emitted under (`service:`) in telemetry.yaml; no runtime change

## [3.19.25] - 2026-12-20

### Changed

- Pins discord-core to core-v3.63.0, which fixes `worker_healthy` reporting only the first worker registered in a process. See #1254.

## [3.19.24] - 2026-12-20

### Changed

- Pins discord-core to core-v3.62.0. Its workers publish `worker_healthy` next to `heartbeat`, and its HTTP server publishes `server_up`. `heartbeat` keeps emitting until the dashboards and alerts have moved. See #1254.

## [3.19.23] - 2026-12-20

### Changed

- Pin discord-core to core-v3.61.0 (`Worker.watched` and `Worker.stop` in `run_pod`). See #1254.

## [3.19.22] - 2026-12-20

### Changed

- Pin discord-core to core-v3.60.0 (`run_pod`, `Worker`, the server-up gauge in `AiohttpServerBase`, `PodName`). The pod now starts, drains and closes through core's `run_pod`: on SIGTERM the HTTP server refuses new requests and the consumer loops stop taking items in one step, and the pod waits for the run each loop is on (within the drain budget) before it closes its clients and Redis. Its health server is filed under `PodName`, the same `pod` label as before. See #1254.

## [3.19.21] - 2026-12-19

### Changed

- Documented the heartbeat and pod lifecycle gauges in telemetry.yaml now that the plugin reads gauges after every test; no runtime change

## [3.19.20] - 2026-12-19

### Changed

- Added telemetry.yaml, the manifest the pod's tests are checked against (otel-contract); no runtime change

## [3.19.19] - 2026-12-19

### Changed

- Installed s3-client with its otel extra (s3_client.<call> CLIENT spans) and moved the discord-core pin to core-v3.59.2, which pins the opentelemetry-sdk 1.46.2 the extra needs

## [3.19.18] - 2026-12-19

### Changed

- Bumped tnoff/s3-client to v0.6.0

## [3.19.17] - 2026-12-19

### Changed

- Bumped tnoff/discord-bot to v3.59.1

## [3.19.16] - 2026-12-18

### Changed

- Remove `music.download.download_pause_seconds` and `download_pause_drivers`, and the "Download attempt finished :: driver=... outcome=... pause=..." log line that went with them. The 2026-12-17 comparison (246 attempts: 38% failed on the paused driver, 34% on the unpaused one) showed no benefit, and prod stopped setting them in docker-apps#2215. A config that still sets them has them ignored.

## [3.19.15] - 2026-12-18

### Changed

- Remove automatic exit ejection: the `--egress-sweep` job, the `music.download.egress_ejection` config and the Redis lists and counters behind them. Its "dead" test counted old failed probes without regard to when they happened, so it mostly fired on exits YouTube had flagged, and parking (`youtube_failure_park_seconds`) already rests a failing exit. In its place, an exit whose background probes fail `music.download.probe_failure_limit` times in a row (default 3, counted in Redis) is held out of rotation until a probe passes again; `0` turns that off. A config that still has `egress_ejection` is warned about at startup. The daily egress report and its per-exit counts are unchanged.

## [3.19.14] - 2026-12-18

### Changed

- Replace `music.download.max_download_retries` and `retry_backoff_seconds_minimum` with `music.download.retry_cadence`, a list of the seconds to wait before each retry: `[0, 0, 0, 2, 4, 8, 16, 32, 64, 128]` is three instant retries, then waits that double, and 11 attempts in all (the list's length plus one). A 0 requeues at once, `[]` means no retries, and the default `[30, 60]` is the old 3 attempts with a 30 s minimum. The two old keys are ignored, and a config that still sets either is warned about at startup. Note that `max_download_retries: N` was always N attempts, not N retries, so the old key's last wait never ran.

## [3.19.13] - 2026-12-18

### Changed

- Pin discord-core to core-v3.59.0 (the pod exports `pod_lifecycle_drain_seconds`). No behaviour change here. See #1349.

## [3.19.12] - 2026-12-18

### Changed

- Pin discord-core to core-v3.58.0 (`bot_lifecycle` can drive the pod lifecycle). No behaviour change here. See #1349.

## [3.19.11] - 2026-12-17

### Changed

- Pinned core-v3.57.0, in which a draining pod's loops read as stopped for the probe and the heartbeat alike. No change in this pod yet. See #1349.

## [3.19.10] - 2026-12-17

### Changed

- Pinned core-v3.56.0, which adds the pod lifecycle (`POD_LIFECYCLE`). No change in this pod yet. See #1349.

## [3.19.9] - 2026-12-17

### Changed

- Pinned core-v3.55.0, which adds the public `drain_tasks` helper. No change in this pod. See #1349.

## [3.19.8] - 2026-12-17

### Changed

- Remove city-level exit ejection: the `cities` value of `egress_ejection.enforce`, the `city_min_attempts` / `city_min_rate` thresholds, the per-city recent-outcome lists in Redis and `would_eject_cities` in the sweep record. Exits are judged one by one (`dead`, `flagged`). City rotation of the exit pool and the city section of the egress report are unchanged. A config that still sets the removed keys now fails at startup.

## [3.19.7] - 2026-12-16

### Changed

- Add `music.download.youtube_failure_park_seconds`: a floor under how long an exit sits out after a failed download (default 0, unchanged). A flagged exit tends to fail every video for a stretch, then pass every video, so the exponential per-exit backoff alone brings it back too soon.

## [3.19.6] - 2026-12-16

### Changed

- Add `music.download.download_pause_seconds: [min, max]` and `download_pause_drivers`: a driver sits out a random time after each attempted download before taking the next item, and each attempt logs `Download attempt finished :: driver=N outcome=... pause=...`. Off by default. Meant for a same-window comparison of a paced driver against an unpaced one while investigating bursts of YouTube bot checks.

## [3.19.5] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.54.0, which adds the `event_loop_lag_seconds` gauge: the max asyncio event-loop wake-up lag per export window.

## [3.19.4] - 2026-12-16

### Changed

- Shuffle the egress exit rotation instead of walking cities in the listed order. The pool reshuffles which city comes next, and the exits within each city, at start and every time it wraps, so a request that fails on one bad city no longer falls through the same neighbouring bad cities on every pass. Retries on the failing exit's neighbours had been landing in runs of 4-5 failures in a row (2026-12-16 telemetry).

## [3.19.3] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.1, which keeps wake-signal waits under the Redis socket timeout.

## [3.19.2] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.0. The download wake tokens are written with `WakeSignal.notify_quietly`.

## [3.19.1] - 2026-12-16

### Changed

- Install the `bgutil-ytdlp-pot-provider` yt-dlp plugin (2.0.2) so yt-dlp can attach a YouTube PO token from a provider on `127.0.0.1:4416`. Nothing changes until the provider sidecar is added to the pod, and with no provider listening yt-dlp carries on without a token. This is the downloader half of the answer to the bot checks and 403s seen since 2026-12-10.

## [3.19.0] - 2026-12-16

### Changed

- Idle download drivers now block on a wake token left by every request that is queued, re-queued or promoted from its retry hold-off, instead of sleeping 1s and polling an empty queue; `backoff_wait` blocks on a DIRECT-only token instead of polling every 0.1s. The wait is cut to the next deferred retry or backoff window and is at most 5s, and a token that cannot be written never fails the enqueue (#1355).

## [3.18.19] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.52.0.

## [3.18.18] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.51.0.

## [3.18.17] - 2026-12-15

### Changed

- Bumped tnoff/discord-bot to v3.50.1

## [3.18.16] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.50.0 (the `/v1` APIs of the broker, downloader and search pods are retired).

## [3.18.15] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.49.0 (broker, downloader and search APIs are on `/v2`; clients call `/v2`, and the broker, downloader and search pods answer `/v1` and `/v2`).

## [3.18.14] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.48.0 (drops the broker client's `next_result`; nothing reads download results back any more).

## [3.18.13] - 2026-12-14

### Changed

- A finished result is offered to the broker again (5 tries, 15 s apart) when the broker is not answering, and the request is put back on the queue if it never takes it or the pod is stopped mid-report, instead of losing the download (#1396).

## [3.18.12] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.47.1 (drops the 1Hz status poller and the broker client's search-result calls).

## [3.18.11] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.46.0 (database API /v1 retired).

## [3.18.10] - 2026-12-13

### Changed

- Pinned discord-core to core-v3.45.0 (database API v2).

## [3.18.9] - 2026-12-13

### Changed

- Bumped yt-dlp to v2026.12.12

## [3.18.8] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.4

## [3.18.7] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.3

## [3.18.6] - 2026-12-11

### Changed

- Pins core-v3.44.0 (#1356).

## [3.18.5] - 2026-12-10

### Changed

- Bumped discord_core to core-v3.43.0

## [3.18.4] - 2026-12-10

### Changed

- A bare "Video unavailable. This video is not available" is now retried on another exit before it is rejected, on the usual retry limit. A blocked exit gets that message for a video that plays fine (one video downloaded at 18:02 and 19:30 on 2026-12-10, was refused at 20:57, and plays in a browser). A message with a specific reason after it (partner block, country, closed account) is still rejected at once, and a video that really is gone is rejected after the last attempt with the same message as before.

## [3.18.3] - 2026-12-10

### Changed

- A video yt-dlp reports as "Requested format is not available" is now retried on another exit before it is rejected. The format selector is already `bestaudio/best`, so there is no other format to fall back to: in prod the error means an exit was served storyboard images only ("Only images are available for download", after HTTP 403s on the player calls), the same exit-level flagging as the bot check, and a different exit gets formats for the same video. It retries silently until the retry limit, and only the last attempt is rejected as "Video is not available in requested format", as before.

## [3.18.2] - 2026-12-10

### Changed

- Bumped tnoff/discord-bot to v3.42.0

## [3.18.1] - 2026-12-10

### Changed

- Bumped s3-client to v0.5.1 and installed it with the `oci` extra, so the downloader can reach Oracle Object Storage's native API directly (`S3_BACKEND=oci`, with the pod's resource principal) instead of through an rclone sidecar. Nothing changes until the environment sets `S3_BACKEND`: without it the pod still signs S3 requests exactly as before.

## [3.18.0] - 2026-12-10

### Changed

- An exit ejection is now measured in downloads, not hours (#1038). An ejected exit sits out the next 100 download attempts counted pool-wide, then 300, then 1000 on repeat ejections (it was 1h, 6h, 24h), and a strike is forgotten after 2000 downloads instead of 7 days. The bot is used in bursts, so a clock means nothing to it: an idle night used to run out an ejection with no download spent on the exit, and a one-hour ejection ended in the middle of the same session. The count is a new Redis counter, `discord_bot:download:egress_recent:total` (no TTL), which `RecentOutcomes` bumps with every attempt (failed probes do not count). The wait key the downloaders honour now carries only a 7-day safety TTL; the sweep re-admits every pass (enforcing or not) by deleting the key once the downloads are served, leaving any longer backoff window alone, and records `readmitted` in the sweep record and log. A counter that goes backwards (Redis flushed) releases the exit. Ejection records written before this (time-based, only `until`) are still honoured. The sweep log line says `EJECTED <exit> for N downloads`, and ejected records carry `cooldown_downloads`, `counted_from` and `until_count` instead of `cooldown_seconds`.

## [3.17.0] - 2026-12-09

### Changed

- The exit-ejection sweep now judges by attempts, not by time (#1038). It reads the capped per-exit, per-city and pool-wide outcome lists the downloaders keep in Redis (`egress_recent`, #1363) instead of the last six hours of stats objects, so each exit is judged on its last `exit_attempts` (default 10) attempts, each city on its last `city_min_attempts` (10) and the pool on its last `pool_attempts` (100). A bot that is idle for days and busy for an afternoon no longer has its evidence age out or flip between sweeps, and the six-hour cap tied to the daily rollup is gone. `window_hours` is removed (setting it is now an unknown-key error); `exit_attempts` and `pool_attempts` are new. An ejection now clears the evidence it was based on (the exit's attempts and failed probes, and a city's pooled attempts), so an exit coming back from its cooldown is judged on new attempts instead of being re-flagged at once on the failures that put it out; on 2026-12-09 `us-chi-wg-310` went from strike 1 to a 6h strike 2 that way with zero attempts in between. The sweep always reads Redis now, so a dry run needs `general.redis_url` too (the CronJob already has it); the verdict is still written to the stats bucket, and the S3 stats and daily report are unchanged. `run_sweep` takes the Redis client as its third argument.

## [3.16.0] - 2026-12-09

### Changed

- Keep the most recent outcomes per egress exit, per city and pool-wide in Redis (`discord_bot:download:egress_recent:*`), so the exit-ejection sweep can judge by the last N attempts instead of the last N hours (#1038). A bot that sits idle for days and is busy for an afternoon has nothing useful in a six-hour window, and the window also tied the sweep to the daily rollup that deletes the raw stats. Every outcome the stats tracker counts is also buffered by `RecentOutcomes` and written every 5 seconds (and once more on shutdown) as `<epoch>:<outcome>` onto capped lists: 20 per exit, 20 per city, 200 pool-wide, with failed background probes kept apart (10 per exit) so they never count as attempts. Each list expires 14 days after its last write. The write is buffered and never blocks or fails a download. Nothing reads the lists yet; the sweep switches over in a follow-up, and the S3 stats and daily report are unchanged.

## [3.15.1] - 2026-12-09

### Changed

- Fix the egress sweep crashing as soon as `enforce` is set: `run_egress_sweep` built the `RedisManager` and read `.client` without calling `start()`, so the job died with `RuntimeError: RedisManager has not been started` (the pod's main loop starts its manager, this one-shot path did not). The tests used a mock manager whose `client` never raises, so they could not catch it; they now use a stand-in that raises until started, like the real class (#1038).

## [3.15.0] - 2026-12-08

### Changed

- New setting `music.download.shutdown_drain_seconds` (default 240): how long a download in flight at SIGTERM gets to finish before the pod exits. It is passed to the shared pod loop's `task_drain_seconds` (discord_core 3.41.0), whose own default of 30s suits a search, not a download. A download still running after the budget is cancelled and put back on the queue for the next pod, so it is started again rather than lost. The preStop sleep plus this budget has to fit inside the pod's `terminationGracePeriodSeconds`, or Kubernetes SIGKILLs the pod before the drain ends.

## [3.14.1] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.41.0

## [3.14.0] - 2026-12-08

### Changed

- A download cut off by the pod's shutdown is now put back on the queue instead of being lost. The pop removes a request from Redis (its queue entry and its payload), so a driver cancelled once the drain budget ran out left the request in no key, and the requester's message stayed on "Downloading" until it expired (#1038). `run()` now resubmits a request whose `create_source` was cancelled, keeping its place in the queue through its `queue_order`; it does so only before a result is reported, so a finished download is never queued twice. The resubmit goes through `submit`, so a guild torn down while the download ran is dropped, not re-queued.

## [3.13.0] - 2026-12-08

### Changed

- The egress sweep can now really eject exits, off by default. `music.download.egress_ejection.enforce` lists what to eject (`dead`, `flagged`, `cities`); empty keeps the dry run. An ejection writes the exit's existing per-exit YouTube window key in Redis with a long TTL, which every downloader pod already refuses to lease and the pool's free-exit gate already reads, so the downloaders need no change and re-admission is the TTL running out. Cooldowns escalate 1h, 6h, 24h on repeat ejections and are forgotten after 7 days; exits still ejected count against the 25% cap so repeated sweeps cannot drain the pool; `egress:ejected` in Redis records the reason and strikes. Enforcing needs `general.redis_url` and Redis access for the sweep job (#1038).

## [3.12.3] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.40.3

## [3.12.2] - 2026-12-08

### Changed

- Recognise yt-dlp 2026.12.6's reworded bot-flag error ("Sign in to confirm you're human. This helps protect our community from bots"). The matcher required "not a bot", so these fell through to the unrecognised-error fallback and were recorded as `other_error` instead of `bot_flagged`, which understated flagging in the egress stats. The markers now live in `BOT_FLAG_MARKERS` (#1038).

## [3.12.1] - 2026-12-07

### Changed

- Bumped yt-dlp to v2026.12.6

## [3.12.0] - 2026-12-07

### Changed

- The egress exit pool now rotates across cities: consecutive downloads leave through different cities instead of walking one city's exits in a row (the pool is listed city by city, and YouTube flags a city's exits together, e.g. a burst of ~8 us-nyc exits flagged within 30 seconds). `ExitPool` takes an optional `group` key; the downloader passes `city_of`. `city_of` moved from `egress_report` to `egress_pool` (#1038).

## [3.11.0] - 2026-12-07

### Changed

- The dry-run `--egress-sweep` also flags whole cities: a rotating pool of ~200 exits leaves each exit about one attempt, so exits are judged together with their city (`city_min_attempts` 10, `city_min_rate` 0.7, and at least `flagged_margin` worse than the pool). A flagged city's pool exits are listed as `would_eject_cities` in the sweep record, after dead exits and within the same cap; a city that does not fit in what is left is counted in `over_cap`, not split (#1038).

## [3.10.1] - 2026-12-07

### Changed

- The `EgressStatsTracker :: wrote N counts` line after each stats flush now reaches the logs: the tracker's logger comes from `get_logger` like the download client's, instead of a bare module logger that inherited the root's WARNING level and dropped it.

## [3.10.0] - 2026-12-06

### Changed

- `discord-downloader CONFIG --egress-sweep` runs a dry-run ejection sweep: from the last few hours of per-exit outcomes it decides which exits would be taken out of rotation (dead exits and exits far worse than the pool, capped at a quarter of the pool, and none while the whole pool is failing) and records the verdict under `sweeps/<date>/` in the stats bucket. Nothing is ejected yet; this is to tune the thresholds on real traffic before enforcing (#1038).

## [3.9.0] - 2026-12-06

### Changed

- The daily egress report also folds exits into cities (`reports/<date>-cities.csv`, a second attachment) and ranks cities as well as exits, so a large exit pool still has enough attempts per row to judge; the highest-rate lists skip rows under 5 attempts and exits with no attempts are reported as a count, not a list (#1038). Each flagged city also lists its worst three exits, so one bad server can be told apart from a bad city.

## [3.8.3] - 2026-12-06

### Changed

- Install `yt-dlp[default]` instead of a separate unpinned `yt-dlp-ejs`, so yt-dlp chooses the solver version it supports. An unpinned ejs floated to 0.9.0 against yt-dlp 2026.11.23 (supports 0.8.0), logging "n challenge solving failed" on every download. A test fails if the two ever disagree.

## [3.8.2] - 2026-12-06

### Changed

- The downloader uses the `s3-client` package (pinned to v0.3.0) instead of `discord_core.utils.integrations.s3`. Behaviour is the same apart from the additions in the package itself: the synchronous calls send with urllib3 rather than requests, and keys with a `.` or `..` segment are refused.

## [3.8.1] - 2026-12-06

### Changed

- Log one INFO line per successful egress-stats flush (counts, attempts, key) (#1327).

## [3.8.0] - 2026-12-06

### Changed

- Add `discord-downloader CONFIG --egress-report`: a daily job that rolls the per-exit stats bucket up into daily files, writes a 7/30/90-day failure-rate CSV, and posts a summary with the CSV to a Discord webhook (`EGRESS_REPORT_WEBHOOK_URL`; thresholds in `music.download.egress_report`) (#1327).

## [3.7.0] - 2026-12-05

### Changed

- Count each download attempt per egress exit and write the counts to a dedicated bucket every five minutes (`music.download.storage.egress_stats_bucket_name`; off when unset) (#1327).

## [3.6.21] - 2026-12-04

### Changed

- The downloader now uploads to S3 with `upload_file_async` instead of running the synchronous `upload_file` in an executor thread (#1323). The key digest is computed in a worker thread; `upload_file_async` hashes the file again, so it is still read twice.

## [3.6.20] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.40.0

## [3.6.19] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.39.0

## [3.6.18] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.38.0

## [3.6.17] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.37.0

## [3.6.16] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.36.0

## [3.6.15] - 2026-11-30

### Changed

- Bumped tnoff/discord-bot to v3.35.0

## [3.6.14] - 2026-11-29

### Changed

- Bumped tnoff/discord-bot to v3.34.0

## [3.6.13] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.1

## [3.6.11] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.0

## [3.6.10] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.32.0

## [3.6.9] - 2026-11-27

### Changed

- Bumped tnoff/discord-bot to v3.31.0

## [3.6.8] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.30.0

## [3.6.7] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.29.0

## [3.6.6] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.28.0

## [3.6.5] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.27.0

## [3.6.4] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.26.0

## [3.6.3] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.25.0

## [3.6.2] - 2026-11-25

### Changed

- YouTube downloads no longer fail with `Did not get any data blocks` when the only thing missing is the empty final fragment of an HLS stream (format 96, the fallback when YouTube's SABR experiment strips a client's https formats; yt-dlp#14997). `skip_unavailable_fragments` is back to yt-dlp's default (true), and the downloader reads yt-dlp's log to find out which fragment was skipped: the empty final one is accepted, any other skip discards the file and retries on another exit, as before. Every one of the failures traced in the 2026-11-24 episode was on the last fragment, and retries could not help because each attempt got the same manifest. `extra_ytdlp_options: {skip_unavailable_fragments: false}` still makes yt-dlp fail on any skip.

## [3.6.1] - 2026-11-25

### Changed

- Retry-limit failures now show the last error in a code block, whitespace-normalised and capped at 500 characters, so yt-dlp help links no longer unfurl and long errors are no longer cut mid-URL.

## [3.6.0] - 2026-11-25

### Changed

- Spans are now named after this pod: `music.download_client.create_source` and `music.download_client.upload_s3` became `downloader.create_source` and `downloader.upload_s3`, so a span name says which pod emitted it. Anything that selects on `span_name` must match the new names. In the Discord Health dashboard that is the Download Client Errors and Create Source Durations panels; the Download Client Errors and Discord Cache Upload Failing alerts select on it too (tnoff/docker-apps monitoring/grafana accepts both names during the rollout). The spans keep their kind (CLIENT), attributes and status handling, and the new test `test_create_source_span_name_and_kind_are_the_alerting_contract` pins the name.

## [3.5.10] - 2026-11-25

### Changed

- Bot-flag and known-transient download retries no longer post a "Retrying..." note (unrecognised errors still do), and an exhausted retry budget now reports the last error as the failure reason.

## [3.5.9] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.24.1

## [3.5.8] - 2026-11-25

### Changed

- Dropped stale boto3 comments (a protocol comment and the Dockerfile): S3 upload is discord_core's own client now.

## [3.5.7] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.24.0

## [3.5.6] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.23.8

## [3.5.5] - 2026-11-24

### Changed

- Bumped yt-dlp to v2026.11.23

## [3.5.4] - 2026-11-20

### Changed

- Added a test for a fixed-mode YouTube pop that finds only a stale guild entry

## [3.5.3] - 2026-11-10

### Changed

- Bumped tnoff/discord-bot to v3.23.3

## [3.5.2] - 2026-11-06

### Changed

- Bumped the discord_core pin to core-v3.23.0, which carries the corrupt-cache-object report contract.

## [3.5.1] - 2026-11-05

### Changed

- Bumped the discord_core pin to core-v3.22.4: a lost-fragment yt-dlp failure counts as a known transient, and the VideoCacheStore protocol declares `ready_remove(evict_all)`.

## [3.5.0] - 2026-11-05

### Changed

- The downloader now uploads each song under a key that carries a digest of its audio (`queue/<file>.sha256-<digest>.pcm`), so `get_file` and `upload_file` verify it on every later read: the gateway playing it and the broker copying it into the cache.

## [3.4.1] - 2026-11-04

### Changed

- Moved the test code that several test modules each carried a copy of into shared helpers, so the tests no longer need the `duplicate-code` pylint suppression.

## [3.4.0] - 2026-11-04

### Changed

- With `music.download.storage.cache_bucket_name` set (#1188) the downloader uploads to `queue/<file>` instead of `cache/<file>`. The cache bucket is never used by this pod. Without it nothing changes.

## [3.3.15] - 2026-11-03

### Changed

- Bumped the discord_core pin to core-v3.22.0, which lets an object key carry a content digest that `get_file` and `upload_file` verify.

## [3.3.14] - 2026-11-03

### Changed

- Bumped tnoff/discord-bot to v3.21.3

## [3.3.13] - 2026-11-02

### Changed

- Bumped yt-dlp to v2026.10.26

## [3.3.12] - 2026-11-01

### Changed

- Reject downloads that decode to well under the duration yt-dlp reported (shorter than the larger of 3 s and 5 %), so a truncated file that ffmpeg opens cleanly is retried instead of cached; the source file is removed so the retry re-downloads rather than reusing it. Set `skip_unavailable_fragments: False` by default so a fragmented (HLS/DASH) download that cannot fetch a fragment fails and retries instead of finishing with the fragment missing; `extra_ytdlp_options` can override it. Log the format `bestaudio/best` actually chose (`format_id`, `acodec`, `abr`, `ext`, `protocol`) as a log line and `download.format.*` span attributes. Remove the MD5 comparison against `requested_downloads[0]['md5']`: yt-dlp never sets that key, so it never ran (#1170).

## [3.3.11] - 2026-11-01

### Changed

- Bump the `discord_core` pin to core-v3.18.0: the dispatch seam's route check now includes the guild-roles routes, so this pod expects the dispatcher to serve them (it has since #1166). The pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.3.10] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.17.0, which adds the guild-roles contract (#1030). Nothing in this pod uses it yet; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.3.9] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.15.0: no behavior change for this pod. The release only adds the guild-teardown route to the commands seam; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.3.8] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.1: `/health` on this pod no longer pings Redis, so a Redis outage longer than roughly 60 to 90 seconds no longer fails three liveness probes in a row and restarts the pod for a fault a restart cannot fix. Liveness still fails for a stalled background loop (staleness window, 300 s by default), so a much longer outage can still restart it. The Redis `PING` moved to `/ready`, which nothing in Kubernetes probes today.

## [3.3.7] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.0 (#1030): the guild-teardown contract (`HttpCommandsClient.teardown_guild`) is available to the commands pod and the gateway.

## [3.3.6] - 2026-10-28

### Changed

- Bump the `discord_core` pin to core-v3.13.0 (#1030): `playlist.queue` carries its shuffle and count arguments (`PlaylistQueueArgs`).

## [3.3.5] - 2026-10-27

### Changed

- Bump the `discord_core` pin to core-v3.12.0 (#1030): the shared music clients, `TrackQueuer` and the `PlayerGateway` Protocol are available to the commands pod.

## [3.3.4] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.11.0 (#1030): the playlist store and `playlist_public_view` are available to the commands pod.

## [3.3.3] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.10.0 (#1030): the markov store and `markov.on` arguments are available to the commands pod.

## [3.3.2] - 2026-10-25

### Changed

- Bumped yt-dlp to v2026.10.21

## [3.3.1] - 2026-10-23

### Changed

- Bump the `discord_core` pin to core-v3.9.0 (#1030): loops can treat a peer outage as non-fatal to liveness.

## [3.2.1] - 2026-10-22

### Changed

- Bump the `discord_core` pin to core-v3.8.0 (#1030, Phase 2): the commands route is part of the peer route check.

## [3.1.1] - 2026-10-21

### Changed

- Bump the discord_core pin to 3.7.0, which adds the commands contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.1.0] - 2026-10-20

### Changed

- Changed the supported Python floor to 3.13 (3.11 and 3.12 dropped): tox now runs py313-py315 with pylint and bandit on 3.15, and requires-python is >=3.13 (tox and Dockerfiles are repo-wide)

## [3.0.9] - 2026-10-20

### Changed

- Bump the discord_core pin to 3.5.1 (#1030)

## [3.0.8] - 2026-10-19

### Changed

- Bump the discord_core pin from core-v3.4.3 to core-v3.5.0, which adds the gateway-intent contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.0.7] - 2026-10-13

### Changed

- Bumped the `discord-core` pin to 3.4.3.

## [3.0.6] - 2026-10-09

### Changed

- Bump the discord-core pin to core-v3.2.0.

## [3.0.5] - 2026-10-09

### Changed

- Bump the discord-core pin to core-v3.1.0.

## [3.0.4] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.5.

## [3.0.3] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.4.

## [3.0.2] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.3.

## [3.0.1] - 2026-10-08

### Changed

- Drop stale single-process wording from comments (#1036).

