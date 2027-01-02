# Changelog

## [3.7.53] - 2027-01-02

### Changed

- Pin discord_core to core-v3.112.0: the dispatch client posts one guild's sends and deletes one after another, and the dispatch queue no longer ties within a millisecond, so a command's messages keep their order (#1431).

## [3.7.52] - 2027-01-01

### Changed

- Pin discord_core to core-v3.111.0 (#1431).

## [3.7.51] - 2027-01-01

### Changed

- Pin core 3.110.0.

## [3.7.50] - 2027-01-01

### Changed

- Run `apt-get upgrade` in the image so Debian security fixes published after the base tag was built are included.

## [3.7.49] - 2027-01-01

### Changed

- Pin core 3.109.0. main() calls load_pod_config instead of repeating enable_request_spans and parse_and_validate_config.

## [3.7.48] - 2027-01-01

### Changed

- Pin core 3.108.0. The Redis check, health server, bind address and queue limit default come from the shared helpers.

## [3.7.47] - 2026-12-31

### Changed

- Pin discord_core to core-v3.107.0 (the playlist routes keyed by a row id take an optional guild_id).

## [3.7.46] - 2026-12-31

### Changed

- Pin discord_core to core-v3.106.0 (shard support for the dispatcher work queue, off until configured; take_payload removed).

## [3.7.45] - 2026-12-30

### Changed

- Pin discord_core to core-v3.104.0. The round-robin pop now claims the head of a guild queue before removing it (no window with the request in neither place), and a search the reaper gives up on after repeated worker loss is failed on the broker, so the user stops seeing it pending (#1609).

## [3.7.44] - 2026-12-29

### Changed

- Pin discord_core to core-v3.103.1 (a dispatcher take refuses a guild a worker already holds).

## [3.7.43] - 2026-12-29

### Changed

- Search: look for requests whose pod died before waiting out a 429 backoff window, so they are queued again during it rather than after it.

## [3.7.42] - 2026-12-29

### Changed

- Pins discord_core 3.103.0 (adds ClaimedPops, RedisClaimMixin and the search worker's holding/reap_claims hooks, #1609).
- A popped YouTube Music search is kept under a claim (`ClaimedPops`) with a heartbeat while it runs, and the driver's reaper queues it again when its pod is gone, so a pod killed mid-search loses nothing. A request taken three times without finishing is dropped and logged (#1609).

## [3.7.41] - 2026-12-29

### Changed

- The manifest no longer ignores the `s3_client` scope: this pod makes no object-store calls, so there is nothing of the library's to hide (#1254).

## [3.7.40] - 2026-12-29

### Changed

- The `server_up` label of the search pod is now `search_server`, not `youtube_music_search_server`, which named the pod for the one route it used to serve (#1254).

## [3.7.39] - 2026-12-29

### Changed

- Pins discord_core 3.101.0, which keeps the dispatch worker's taken item in flight so a hard kill repeats it instead of losing it (#1609).

## [3.7.38] - 2026-12-29

### Changed

- Pins `discord_core` 3.100.0, which retires the broker's `/v2` and drops the `seam_response_invalid` counter (#1254).

## [3.7.37] - 2026-12-28

### Changed

- Moves to core 3.99.0, which fences the dispatch queue's lane holds and bundle locks (#1431).

## [3.7.36] - 2026-12-28

### Changed

- Pins `discord_core` 3.97.0, which moves the broker's API to `/v3` beside `/v2` (#1254).

## [3.7.35] - 2026-12-28

### Changed

- Bumped spotipy to v2.26.1

## [3.7.34] - 2026-12-28

### Changed

- Bumped ytmusicapi to v1.12.5

## [3.7.33] - 2026-12-28

### Changed

- Moves to core 3.96.0, which retires the db API's `/v2` and the `video_cache` catalog routes (#1571).

## [3.7.32] - 2026-12-27

### Changed

- Moves to core 3.95.0 (db API `/v3`) (#1571).

## [3.7.31] - 2026-12-27

### Changed

- Pinned `discord_core` 3.94.0, which adds the database API's cache link routes (#1571).

## [3.7.30] - 2026-12-27

### Changed

- The search pod stops serving `POST /search/ytmusic`, which nothing called (#1254).

## [3.7.29] - 2026-12-27

### Changed

- Pins `discord_core` 3.92.0, which moves the search pod's API to `/v4` beside `/v3` (#1254).

## [3.7.28] - 2026-12-27

### Changed

- The search pod stops serving `POST /search/spotify` and `/search/youtube`, which nothing called, and the catalog type moves in from `discord_core` (#1254).

## [3.7.27] - 2026-12-27

### Changed

- Pins `discord_core` 3.90.0, which moves the search pod's API to `/v3` beside `/v2` (#1254).

## [3.7.26] - 2026-12-26

### Changed

- Pin discord_core 3.88.0, which drops the `queue_worker_*` gauges from the shared queue poller (#1254).
- Stop exporting the `queue_worker_*` gauges; the queue is on `queue_depth` and `queue_oldest_wait_seconds`, and the backoff window is logged (#1254).

## [3.7.25] - 2026-12-26

### Changed

- The manifest documents the CLIENT spans the pod makes to the broker and the downloader, recorded from flow tests that run its `!play` workers over the real clients (#1254).

## [3.7.24] - 2026-12-25

### Changed

- The manifest documents `search.add_source_to_player`, the span the pod's queuer opens when it hands a downloaded track to the broker (#1254).

## [3.7.23] - 2026-12-25

### Changed

- Pins `discord_core` 3.87.0: the `http.client.*` metrics no longer carry the peer's host label (#1254).

## [3.7.22] - 2026-12-24

### Changed

- Pins `discord_core` 3.86.0, which no longer has the peer route check or `GET /_contract/routes` (#1254). The manifest and telemetry page document `event_loop_lag_seconds`, which a test of the pod's own `run_loop` now exports.

## [3.7.21] - 2026-12-24

### Changed

- No longer starts the peer route check or serves `GET /_contract/routes`, and passes no `seam_contract` to its clients (#1254). The `seam_contract_breach` metric is no longer emitted.

## [3.7.20] - 2026-12-24

### Changed

- Pins `discord_core` 3.85.0: a cancelled span ends ERROR with the description `cancelled` instead of UNSET (#1254).

## [3.7.19] - 2026-12-23

### Changed

- Reports `queue_oldest_wait_seconds` for the search queue, read exactly from the queue time in each request's score (#1254).

## [3.7.18] - 2026-12-23

### Changed

- Pins discord-core 3.82.0 (loops can register as non-gating, which this pod does not use) so every pod runs one core (#1254).

## [3.7.17] - 2026-12-23

### Changed

- Pins discord-core 3.81.0 (the dispatch queue's depth reporting, which this pod does not use) so every pod runs one core (#1254).

## [3.7.16] - 2026-12-23

### Changed

- Bump discord_core to 3.80.0 (the dispatch queue is one queue per guild); nothing in this pod changes (#1254).

## [3.7.15] - 2026-12-23

### Changed

- A track's `search.enqueue_media_request` span is the root of that track's own trace: it stamps `MediaRequest.trace_parent` the first time a track is taken (a redelivery keeps it), and the YouTube Music search span is a child of it. The command stays a link, because one command fans out to many tracks (#1254).
- Pinned to core 3.79.0, which adds `consumer_span(parent=)` and `MediaRequest.trace_parent` (#1254).

## [3.7.14] - 2026-12-22

### Changed

- Spotify and YouTube provider calls run with `asyncio.to_thread`, so their `spotify.*` and `youtube.*` spans are children of the span that asked instead of roots of traces of their own (#1254).

## [3.7.13] - 2026-12-22

### Changed

- The composite server records request spans, so a request none of its route families serves is visible as an unmatched-request span (#1254).
- Pins discord-core 3.78.0.

## [3.7.12] - 2026-12-22

### Changed

- Each claimed `!play` input is processed under a `search.expand_input` CONSUMER span (`queue=search_input`), the track worker's `search.enqueue_media_request` and the YouTube Music driver's `music.search_youtube_music` are CONSUMER spans rather than INTERNAL and CLIENT (`queue=search_track` and `queue=search`), all linked to the span that sent the item. Pin discord-core to 3.77.0 (#1254).

## [3.7.11] - 2026-12-22

### Changed

- The telemetry manifest and docs now list `POST /v2/search/input`, which no test sent before (#1254).

## [3.7.10] - 2026-12-22

### Changed

- Pin discord-core to 3.76.0, which drops the unused `worker_pod_main_loop` (#1254).

## [3.7.9] - 2026-12-22

### Changed

- Pins core 3.75.0. The pod builds its own `PodSpec` and calls `run_pod` like every other pod. The search driver, the `!play` input worker and the track worker are each watched under their own name (`youtube_music_search`, `search_input_worker`, `search_track_worker`), where they shared one entry that read healthy while any of them worked. Both metrics pollers are watched too (#1254).

## [3.7.8] - 2026-12-22

### Changed

- Documents the `discord_core.workers.poller` ERROR log: the queue metrics refresh loop moved there in core 3.75, and the old `queue_metrics` entry stays for the core this pod is pinned to (#1254).

## [3.7.7] - 2026-12-22

### Changed

- Pin discord-core to 3.74.0: liveness pings Redis, `/ready` waits for tracked servers, `pod_ready_check` carries a `probe` label.

## [3.7.6] - 2026-12-22

### Changed

- Pinned `discord_core` to 3.72.0 (#1254).

## [3.7.5] - 2026-12-21

### Changed

- Pins core 3.71.0 (#1254).

## [3.7.4] - 2026-12-21

### Changed

- Pins core 3.70.0: the `api_requests` counter and `pod_lifecycle_drain_seconds` are gone from this pod's metrics (request counts come from the span metrics, `traces_span_metrics_calls`; a drain's length from `pod_lifecycle_phase`). See #1254.

## [3.7.3] - 2026-12-21

### Changed

- Pins core 3.69.0. Calls to a peer have one CLIENT span, named by route like the peer's request span and its parent (`enable_request_spans()` at startup). The HTTP server's requests each get one SERVER span from the base, named `{METHOD} {route}` with `http.route` and `api_version`; handlers no longer open their own SERVER spans (the `broker.checkout`-style names are gone). See #1254.

## [3.7.2] - 2026-12-20

### Changed

- Drops the gauges the shared families replaced: the `heartbeat` calls and descriptions go (`worker_healthy`/`server_up` stay), and the pod's per-queue depth gauges go where `queue_depth` already reports them. Pins core 3.65.0. See #1254.

## [3.7.1] - 2026-12-20

### Changed

- Test only: the pod's loop-health test no longer reads the retired `heartbeat` gauge. See #1254.

## [3.7.0] - 2026-12-20

### Changed

- Reports its queue depth on the shared `queue_depth{queue, state}` family (and its oldest wait on `queue_oldest_wait_seconds` where it has one), beside the gauge it emits today. Pins core 3.64.0. See #1254.

## [3.6.17] - 2026-12-20

### Changed

- Declared the service name this pod's telemetry is emitted under (`service:`) in telemetry.yaml; no runtime change

## [3.6.16] - 2026-12-20

### Changed

- Pins discord-core to core-v3.63.0, which fixes `worker_healthy` reporting only the first worker registered in a process. See #1254.

## [3.6.15] - 2026-12-20

### Changed

- Pins discord-core to core-v3.62.0. Its workers publish `worker_healthy` next to `heartbeat`, and its HTTP server publishes `server_up`. `heartbeat` keeps emitting until the dashboards and alerts have moved. See #1254.

## [3.6.14] - 2026-12-20

### Changed

- Pin discord-core to core-v3.61.0 (`Worker.watched` and `Worker.stop` in `run_pod`). See #1254.

## [3.6.13] - 2026-12-20

### Changed

- Pin discord-core to core-v3.60.0 (`run_pod`, `Worker`, the server-up gauge in `AiohttpServerBase`, `PodName`). The pod now starts, drains and closes through core's `run_pod`: on SIGTERM the HTTP server refuses new requests and the consumer loops stop taking items in one step, and the pod waits for the run each loop is on (within the drain budget) before it closes its clients and Redis. Its health server is filed under `PodName`, the same `pod` label as before. See #1254.

## [3.6.12] - 2026-12-19

### Changed

- Documented the heartbeat and pod lifecycle gauges in telemetry.yaml now that the plugin reads gauges after every test; no runtime change

## [3.6.11] - 2026-12-19

### Changed

- Added telemetry.yaml, the manifest the pod's tests are checked against (otel-contract); no runtime change

## [3.6.10] - 2026-12-19

### Changed

- Moved the discord-core pin to core-v3.59.2 (opentelemetry-sdk 1.46.2)

## [3.6.9] - 2026-12-19

### Changed

- Bumped tnoff/discord-bot to v3.59.1

## [3.6.8] - 2026-12-18

### Changed

- Pin discord-core to core-v3.59.0 (the pod exports `pod_lifecycle_drain_seconds`). No behaviour change here. See #1349.

## [3.6.7] - 2026-12-18

### Changed

- Pin discord-core to core-v3.58.0 (`bot_lifecycle` can drive the pod lifecycle). No behaviour change here. See #1349.

## [3.6.6] - 2026-12-17

### Changed

- Pinned core-v3.57.0, in which a draining pod's loops read as stopped for the probe and the heartbeat alike. No change in this pod yet. See #1349.

## [3.6.5] - 2026-12-17

### Changed

- Pinned core-v3.56.0, which adds the pod lifecycle (`POD_LIFECYCLE`). No change in this pod yet. See #1349.

## [3.6.4] - 2026-12-17

### Changed

- Pinned core-v3.55.0, which adds the public `drain_tasks` helper. No change in this pod. See #1349.

## [3.6.3] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.54.0, which adds the `event_loop_lag_seconds` gauge: the max asyncio event-loop wake-up lag per export window.

## [3.6.2] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.1, which keeps wake-signal waits under the Redis socket timeout.

## [3.6.1] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.0. The search workers call `WakeSignal.notify_quietly` directly, replacing the local `wake_hint` helper.

## [3.6.0] - 2026-12-16

### Changed

- Idle search workers now block on a wake token left by each submit instead of polling an empty queue: the YouTube Music search driver (was 0.25s) and the input and track lease workers (was 1s) wait up to 5s for a token, then look anyway. A token that cannot be written never fails a submit (#1355).

## [3.5.18] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.52.0.

## [3.5.17] - 2026-12-15

### Changed

- Replaced google-api-python-client with plain REST calls to the YouTube Data API (playlists.list, playlistItems.list). The API key now travels in a header rather than the URL, and a playlist that does not exist raises a MediaSearchError instead of an IndexError.

## [3.5.16] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.51.0.

## [3.5.15] - 2026-12-15

### Changed

- Bumped google-api-python-client to v2.204.0

## [3.5.14] - 2026-12-15

### Changed

- Bumped tnoff/discord-bot to v3.50.1

## [3.5.13] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.50.0 (the `/v1` APIs of the broker, downloader and search pods are retired).

## [3.5.12] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.49.0 (broker, downloader and search APIs are on `/v2`; clients call `/v2`, and the broker, downloader and search pods answer `/v1` and `/v2`).

## [3.5.11] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.48.0 (drops the broker client's `next_result`; nothing reads download results back any more).

## [3.5.10] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.47.1 (drops the 1Hz status poller and the broker client's search-result calls).

## [3.5.9] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.46.0 (database API /v1 retired).

## [3.5.8] - 2026-12-13

### Changed

- Pinned discord-core to core-v3.45.0 (database API v2).

## [3.5.7] - 2026-12-13

### Changed

- A `!play` text or Spotify search now routes its own result in the search pod, through the track queue, instead of handing it to the commands pod (#1396). The track worker keeps the guild's queue priority on the download submit, which youtube and direct tracks had dropped since #1356.

## [3.5.6] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.4

## [3.5.5] - 2026-12-12

### Changed

- Bumped google-api-python-client to v2.203.0

## [3.5.4] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.3

## [3.5.3] - 2026-12-11

### Changed

- Documents `music.download_client.url` and `music.player.queue_max_size` in the pod's config reference, and that the `!play` workers need the first (#1356).

## [3.5.2] - 2026-12-11

### Changed

- Adds `search_expansion_queue_depth` (waiting and leased, for the input and track queues) and `search_expansion_oldest_waiting_seconds`, so a pod that stops consuming `!play` inputs shows as a growing queue and a rising age. They are polled even when the workers are not running (#1356).

## [3.5.1] - 2026-12-11

### Changed

- The search pod's expansion code is now the only copy: the commands pod no longer holds one, so the temporary duplicate-code suppression is gone (#1356).

## [3.5.0] - 2026-12-11

### Changed

- Consumes `!play` inputs: a worker expands each stored input (searches, Spotify and YouTube playlists, `item-add`, or a ready track list) into tracks, and a second worker routes each track to the search queue, the player on a cache hit, or the downloader. Both claim by lease, so a pod cut off mid-playlist leaves the rest for the next one. Needs `music.download_client.url`; without it the pod leaves inputs waiting (#1356).

## [3.4.1] - 2026-12-11

### Changed

- Pins core-v3.44.0 (#1356).

## [3.4.0] - 2026-12-11

### Changed

- Stores `!play` inputs posted to `/search/input` in a Redis lease queue keyed by request id, so a retried POST is a duplicate and an input survives the pod that accepted it (#1356). Nothing claims them yet.

## [3.3.1] - 2026-12-10

### Changed

- Bumped discord_core to core-v3.43.0

## [3.3.0] - 2026-12-10

### Changed

- Bumped tnoff/discord-bot to v3.42.0
- `POST /search/input` accepts a `!play` input and hands it to an input queue; a pod with no queue wired answers 503. The queue and expand worker come in a later change (#1356).

## [3.2.1] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.41.0

## [3.2.0] - 2026-12-08

### Changed

- A search cut off by the pod's shutdown is now put back on the queue instead of being lost. The pop removes a request from Redis, so a driver cancelled once the drain budget ran out lost it. The driver now resubmits a request whose resolve was cancelled, the way a rate-limited search is retried (with the guild's queue priority); only before the resolution is reported, and a guild torn down meanwhile stays torn down.

## [3.1.45] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.40.3

## [3.1.44] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.40.0

## [3.1.43] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.39.0

## [3.1.42] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.38.0

## [3.1.41] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.37.0

## [3.1.40] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.36.0

## [3.1.39] - 2026-11-30

### Changed

- Bumped tnoff/discord-bot to v3.35.0

## [3.1.38] - 2026-11-29

### Changed

- Bumped tnoff/discord-bot to v3.34.0

## [3.1.37] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.1

## [3.1.35] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.0

## [3.1.34] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.32.0

## [3.1.32] - 2026-11-27

### Changed

- Bumped tnoff/discord-bot to v3.31.0

## [3.1.31] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.30.0

## [3.1.30] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.29.0

## [3.1.29] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.28.0

## [3.1.28] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.27.0

## [3.1.27] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.26.0

## [3.1.26] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.25.0

## [3.1.25] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.24.1

## [3.1.24] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.24.0

## [3.1.23] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.23.8

## [3.1.22] - 2026-11-24

### Changed

- fix(deps): update cloud sdks

## [3.1.21] - 2026-11-24

### Changed

- Bumped ytmusicapi to v1.12.4

## [3.1.20] - 2026-11-20

### Changed

- Added a test for YouTube playlist pagination across pages

## [3.1.19] - 2026-11-10

### Changed

- Bumped tnoff/discord-bot to v3.23.3

## [3.1.18] - 2026-11-06

### Changed

- Bumped the discord_core pin to core-v3.23.0, which carries the corrupt-cache-object report contract.

## [3.1.17] - 2026-11-05

### Changed

- Bumped the discord_core pin to core-v3.22.4: a lost-fragment yt-dlp failure counts as a known transient, and the VideoCacheStore protocol declares `ready_remove(evict_all)`.

## [3.1.16] - 2026-11-04

### Changed

- Moved the test code that several test modules each carried a copy of into shared helpers, so the tests no longer need the `duplicate-code` pylint suppression.

## [3.1.15] - 2026-11-03

### Changed

- Removed pylint suppressions that suppress nothing (`--enable=useless-suppression` is clean) or repeat what `.pylintrc` already disables, and hoisted the local imports into the module headers.

## [3.1.14] - 2026-11-03

### Changed

- Bumped the discord_core pin to core-v3.22.0, which lets an object key carry a content digest that `get_file` and `upload_file` verify.

## [3.1.13] - 2026-11-03

### Changed

- Bumped tnoff/discord-bot to v3.21.3

## [3.1.12] - 2026-11-01

### Changed

- Bump the `discord_core` pin to core-v3.18.0: the dispatch seam's route check now includes the guild-roles routes, so this pod expects the dispatcher to serve them (it has since #1166). The pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.1.11] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.17.0, which adds the guild-roles contract (#1030). Nothing in this pod uses it yet; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.1.10] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.15.0: no behavior change for this pod. The release only adds the guild-teardown route to the commands seam; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.1.9] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.1: `/health` on this pod no longer pings Redis, so a Redis outage longer than roughly 60 to 90 seconds no longer fails three liveness probes in a row and restarts the pod for a fault a restart cannot fix. Liveness still fails for a stalled background loop (staleness window, 300 s by default), so a much longer outage can still restart it. The Redis `PING` moved to `/ready`, which nothing in Kubernetes probes today.

## [3.1.8] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.0 (#1030): the guild-teardown contract (`HttpCommandsClient.teardown_guild`) is available to the commands pod and the gateway.

## [3.1.7] - 2026-10-28

### Changed

- Bump the `discord_core` pin to core-v3.13.0 (#1030): `playlist.queue` carries its shuffle and count arguments (`PlaylistQueueArgs`).

## [3.1.6] - 2026-10-27

### Changed

- Bump the `discord_core` pin to core-v3.12.0 (#1030): the shared music clients, `TrackQueuer` and the `PlayerGateway` Protocol are available to the commands pod.

## [3.1.5] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.11.0 (#1030): the playlist store and `playlist_public_view` are available to the commands pod.

## [3.1.4] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.10.0 (#1030): the markov store and `markov.on` arguments are available to the commands pod.

## [3.1.3] - 2026-10-23

### Changed

- Bump the `discord_core` pin to core-v3.9.0 (#1030): loops can treat a peer outage as non-fatal to liveness.

## [3.1.2] - 2026-10-22

### Changed

- Bump the `discord_core` pin to core-v3.8.0 (#1030, Phase 2): the commands route is part of the peer route check.

## [3.1.1] - 2026-10-21

### Changed

- Bump the discord_core pin to 3.7.0, which adds the commands contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.1.0] - 2026-10-20

### Changed

- Changed the supported Python floor to 3.13 (3.11 and 3.12 dropped): tox now runs py313-py315 with pylint and bandit on 3.15, and requires-python is >=3.13 (tox and Dockerfiles are repo-wide)

## [3.0.14] - 2026-10-20

### Changed

- Bump the discord_core pin to 3.5.1 (#1030)

## [3.0.13] - 2026-10-19

### Changed

- Bump the discord_core pin from core-v3.4.3 to core-v3.5.0, which adds the gateway-intent contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.0.12] - 2026-10-13

### Changed

- Bumped the `discord-core` pin to 3.4.3.

## [3.0.11] - 2026-10-12

### Changed

- fix(deps): update cloud sdks

## [3.0.10] - 2026-10-12

### Changed

- Bumped ytmusicapi to v1.12.3

## [3.0.9] - 2026-10-09

### Changed

- Rename the InMemory*Client test fakes (broker, download, queue worker, YouTube Music search) to Asyncio*Client, matching the Asyncio* engines and workers; the app is HA-only and none of them is a runtime mode. Docs and docstrings follow.

## [3.0.8] - 2026-10-09

### Changed

- Bump the discord-core pin to core-v3.2.0.

## [3.0.7] - 2026-10-09

### Changed

- Bump the discord-core pin to core-v3.1.0.

## [3.0.6] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.5.

## [3.0.5] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.4.

## [3.0.4] - 2026-10-08

### Changed

- Finish the checkout cleanup: no guild_path on checkout, a miss answers {}, BrokerEntry drops guild_file_path, and InMemoryMediaSearchClient is now LocalMediaSearchClient (#1036).

## [3.0.3] - 2026-10-08

### Changed

- Bump the discord-core pin to core-v3.0.3.

## [3.0.2] - 2026-10-08

### Changed

- Drop the TYPE_CHECKING import guards: Bot-facing helpers move to the gateway/dispatcher-only modules, and shared code types its injected objects with Protocols (#1036).

## [3.0.1] - 2026-10-08

### Changed

- Drop stale single-process wording from comments (#1036).

