# Changelog

## [3.5.33] - 2027-01-02

### Changed

- Pin discord_core to core-v3.112.0: the dispatch client posts one guild's sends and deletes one after another, and the dispatch queue no longer ties within a millisecond, so a command's messages keep their order (#1431).

## [3.5.32] - 2027-01-01

### Changed

- `/dispatch/send`, `delete`, `update_mutable`, `remove_mutable` and `update_mutable_channel` answer 202 only once the item is in the work queue, instead of handing the write to a detached task first. A caller that waits for the answer before its next call is now ordered behind it, and a Redis failure is a 5xx the client retries rather than an item dropped behind a 202 already sent. The `message_dispatcher.enqueue` span is a child of its request now, not a linked root. `MessageDispatcher.stop` no longer has enqueues to flush.

## [3.5.31] - 2027-01-01

### Changed

- Pin discord_core to core-v3.111.0 (#1431).

## [3.5.30] - 2027-01-01

### Changed

- Pin core 3.110.0.

## [3.5.29] - 2027-01-01

### Changed

- Run `apt-get upgrade` in the image so Debian security fixes published after the base tag was built are included.

## [3.5.28] - 2027-01-01

### Changed

- Pin core 3.109.0. main() calls load_pod_config instead of repeating enable_request_spans and parse_and_validate_config.

## [3.5.27] - 2027-01-01

### Changed

- Pin core 3.108.0. The health server is the shared RedisPingHealthServer (DispatchHealthServer, an empty subclass, is gone), and the Redis check and bind address come from the shared helpers; the run wrapper is run_dispatcher.

## [3.5.26] - 2027-01-01

### Changed

- Point the docstrings and comments at the delete-messages page under docs/cogs/ (it moved there); no behaviour change.

## [3.5.25] - 2026-12-31

### Changed

- Pin discord_core to core-v3.107.0 (the playlist routes keyed by a row id take an optional guild_id).

## [3.5.24] - 2026-12-31

### Changed

- Reads `general.dispatch_shard_count` (default 1) and gives its work queue the shard it serves and the shard count: an item goes on the queue of its guild's shard, and the pod serves only its own. Nothing changes at the default of one shard (#1431). Pin discord_core to core-v3.106.0 (shard support for the dispatcher work queue, off until configured; take_payload removed).

## [3.5.23] - 2026-12-30

### Changed

- Pin discord_core to core-v3.104.0 (claims: a request that keeps killing its pod is dropped and reported, pops claim before they remove).

## [3.5.22] - 2026-12-29

### Changed

- Pin discord_core to core-v3.103.1 (a dispatcher take refuses a guild a worker already holds).

## [3.5.21] - 2026-12-29

### Changed

- The `delete_messages.check` span carries `worker`, the loop's own name as `worker_healthy` reports it, so a dashboard or alert can tell a loop pass from a helper span and line it up with the loop's health (#1254).

## [3.5.20] - 2026-12-29

### Changed

- Pins discord_core 3.103.0 (adds ClaimedPops, RedisClaimMixin and the search worker's holding/reap_claims hooks, #1609).

## [3.5.19] - 2026-12-29

### Changed

- The manifest no longer ignores the `s3_client` scope: this pod makes no object-store calls, so there is nothing of the library's to hide (#1254).

## [3.5.18] - 2026-12-29

### Changed

- Pins discord_core 3.101.0, which keeps the dispatch worker's taken item in flight so a hard kill repeats it instead of losing it (#1609).

## [3.5.17] - 2026-12-29

### Changed

- Pins `discord_core` 3.100.0, which retires the broker's `/v2` and drops the `seam_response_invalid` counter (#1254).

## [3.5.16] - 2026-12-28

### Changed

- Moves to core 3.99.0 and shares bundle tombstones and the guild a bundle was last updated for through the work queue, so a removal or trailing update served by another pod sees them. Each pod still reads its own first (#1431).

## [3.5.15] - 2026-12-28

### Changed

- Pins `discord_core` 3.97.0, which moves the broker's API to `/v3` beside `/v2` (#1254).

## [3.5.14] - 2026-12-28

### Changed

- Moves to core 3.96.0, which retires the db API's `/v2` and the `video_cache` catalog routes (#1571).

## [3.5.13] - 2026-12-27

### Changed

- Moves to core 3.95.0 (db API `/v3`) (#1571).

## [3.5.12] - 2026-12-27

### Changed

- Pinned `discord_core` 3.94.0, which adds the database API's cache link routes (#1571).

## [3.5.11] - 2026-12-27

### Changed

- Pins `discord_core` 3.92.0, which moves the search pod's API to `/v4` beside `/v3` (#1254).

## [3.5.10] - 2026-12-27

### Changed

- Pins `discord_core` 3.90.0, which moves the search pod's API to `/v3` beside `/v2` (#1254).

## [3.5.9] - 2026-12-26

### Changed

- Pin discord_core 3.88.0, which drops the `queue_worker_*` gauges from the shared queue poller (#1254).

## [3.5.8] - 2026-12-25

### Changed

- The manifest documents `dispatch_metrics` as a `worker_healthy` worker, which prod has emitted since the depth poller became a watched worker (#1254).

## [3.5.7] - 2026-12-25

### Changed

- Pins `discord_core` 3.87.0: the `http.client.*` metrics no longer carry the peer's host label (#1254).

## [3.5.6] - 2026-12-24

### Changed

- Pins `discord_core` 3.86.0, which no longer has the peer route check or `GET /_contract/routes` (#1254). The manifest and telemetry page document `event_loop_lag_seconds`, which a test of the pod's own `run_loop` now exports.

## [3.5.5] - 2026-12-24

### Changed

- No longer starts the peer route check or serves `GET /_contract/routes`, and passes no `seam_contract` to its clients (#1254). The `seam_contract_breach` metric is no longer emitted.

## [3.5.4] - 2026-12-24

### Changed

- Pins `discord_core` 3.85.0: a cancelled span ends ERROR with the description `cancelled` instead of UNSET (#1254).

## [3.5.3] - 2026-12-23

### Changed

- A recoverable Discord 404 on a history or emoji fetch (the channel or message is gone, and the caller reads it from the stored result) is logged at INFO without a traceback, matching the span, which already leaves it out of the error count; other failures keep their ERROR and traceback. The dispatcher logs under `main`, like the other pods, instead of the `discord_bot.cogs.messagedispatcher` name left from the monolith (still exported at INFO). The manifest lists `pod_lifecycle_phase`, which the generated doc already did (#1254).

## [3.5.2] - 2026-12-23

### Changed

- Pins the core that no longer has `pod_ready_check`; the metric is gone from the manifest (#1254).

## [3.5.1] - 2026-12-23

### Changed

- Pins discord-core 3.82.0 (loops can register as non-gating, which this pod does not use) so every pod runs one core (#1254).

## [3.5.0] - 2026-12-23

### Changed

- The dispatcher reports its queues (#1254). `queue_depth{queue="dispatch", state=waiting|held}` and `queue_oldest_wait_seconds{queue="dispatch"}` come from the guild queues (items waiting, guilds a worker holds, how long the longest-waiting item has waited), and `queue_depth{queue="delete_schedule"}` with its oldest wait is the scheduled deletes past due and not yet claimed. Polled every 15 s by a watched worker `dispatch_metrics`, with no guild label. Pins discord-core 3.81.0. `docs/message_dispatcher.md` named a `message_dispatcher_queue_depth` that nothing emitted; it now lists these.

## [3.4.0] - 2026-12-23

### Changed

- One request at a time per guild (#1254). The dispatcher runs on core's per-guild queue: a worker takes a guild, runs one of its items (retries included) inside `serving`, and hands the guild back, so Discord sees one request in flight per guild however many workers run, and a slow guild holds up only itself. Every path to Discord is now a queued item: the delete sweeper queues the due deletes it claims, and the delete-messages scan queues its history fetch and waits for the result. A removal joins the queue of the guild its bundle belongs to. `recover()` runs at start and every 30s. `MessageDispatcher.fetch_object` is removed (nothing in the dispatcher pod called it, and a callable cannot be queued). The history, emoji and guild-role fetches and the plain message delete now retry on a 5xx, a timeout or a disconnect, as sends do, so a Discord 503 burst no longer fails them at once, and a work item's span is ERROR only after its last attempt. `dispatch_worker_count` now defaults to 2.

## [3.3.47] - 2026-12-23

### Changed

- Pinned to core 3.79.0, which adds `consumer_span(parent=)` and `MediaRequest.trace_parent` (#1254).

## [3.3.46] - 2026-12-23

### Changed

- The write of an accepted work item to the dispatch queue is a `message_dispatcher.enqueue` PRODUCER span of its own, linked to the request that asked for it, and ERROR when the write fails. The request has already answered 202 by then, so a dropped item left nothing but a log line, and the write ran in the finished request's context (#1254).

## [3.3.45] - 2026-12-23

### Changed

- The delete sweeper's work is under a span: each scheduled delete it claims is a `message_dispatcher.scheduled_delete` CONSUMER span (queue `delete_schedule`), ERROR for a failed attempt or a give-up and OK for a message that is already gone. It deleted messages with no span at all (#1254).

## [3.3.44] - 2026-12-22

### Changed

- Pins discord-core 3.78.0 (#1254).

## [3.3.43] - 2026-12-22

### Changed

- The message workers' per-item spans (`message_dispatcher.send`, `delete`, `fetch_history`, `fetch_emojis`, `guild_roles`, `process_mutable`, `remove_mutable`, `update_mutable_channel`) are CONSUMER spans carrying `queue=dispatch` rather than INTERNAL. A fetch or roles call that fails and is stored as the result marks its span ERROR, unless it was a Discord 404. Pin discord-core to 3.77.0 (#1254).

## [3.3.42] - 2026-12-22

### Changed

- Pin discord-core to 3.76.0, which drops the unused `worker_pod_main_loop` (#1254).

## [3.3.41] - 2026-12-22

### Changed

- A worker cancelled at shutdown (its 30s drain budget spent) puts the item it holds back on the work queue, at its original priority, instead of losing it: the queue pops destructively, so a send, delete, bundle update or fetch in hand was dropped. If its Discord call had already landed, the retry repeats it, so a rare duplicate replaces a lost item (#1254).

## [3.3.40] - 2026-12-22

### Changed

- Pins core 3.75.0, and the pod names itself on the lifecycle from the top of its entrypoint (#1254).

## [3.3.39] - 2026-12-22

### Changed

- Pin discord-core to 3.74.0: liveness pings Redis, `/ready` waits for tracked servers, `pod_ready_check` carries a `probe` label.

## [3.3.38] - 2026-12-22

### Changed

- Tests: dropped the check that liveness ignores Redis; it asks Redis from `discord_core` 3.74, where the behaviour is tested (#1254).

## [3.3.37] - 2026-12-22

### Changed

- `pod_ready_check` is documented with its new `probe` label (liveness or readiness) from `discord_core` 3.73 (#1254).

## [3.3.36] - 2026-12-22

### Changed

- Pinned `discord_core` to 3.72.0, which retires the `dispatch_request` counter; every dispatch call is a route-named CLIENT span (#1254).

## [3.3.35] - 2026-12-22

### Changed

- The dispatch client tests no longer assert the retired `dispatch_request` counter; they check what the client does (#1254). The manifest documents the `breaker_open` outcome those tests now produce on the pinned core, which still has the counter.

## [3.3.34] - 2026-12-21

### Changed

- The pod runs on the shared pod runner (`run_pod`): the dispatch server and the message dispatcher drain in the runner's order, the bot stays logged in through the drain and leaves before Redis closes (it used to be closed before the dispatcher stopped). Pins core 3.71.0 (#1254).

## [3.3.33] - 2026-12-21

### Changed

- Pins core 3.70.0: the `api_requests` counter and `pod_lifecycle_drain_seconds` are gone from this pod's metrics (request counts come from the span metrics, `traces_span_metrics_calls`; a drain's length from `pod_lifecycle_phase`). See #1254.

## [3.3.32] - 2026-12-21

### Changed

- Pins core 3.69.0. Calls to a peer have one CLIENT span, named by route like the peer's request span and its parent (`enable_request_spans()` at startup). The HTTP server's requests each get one SERVER span from the base, named `{METHOD} {route}` with `http.route` and `api_version`; handlers no longer open their own SERVER spans (the `broker.checkout`-style names are gone). See #1254.

## [3.3.31] - 2026-12-20

### Changed

- Drops the gauges the shared families replaced: the `heartbeat` calls and descriptions go (`worker_healthy`/`server_up` stay), and the pod's per-queue depth gauges go where `queue_depth` already reports them. Pins core 3.65.0. See #1254.

## [3.3.30] - 2026-12-20

### Changed

- Pins core 3.64.0, which adds the shared `queue_depth` gauge family. See #1254.

## [3.3.29] - 2026-12-20

### Changed

- Declared the service name this pod's telemetry is emitted under (`service:`) in telemetry.yaml; no runtime change

## [3.3.28] - 2026-12-20

### Changed

- Pins discord-core to core-v3.63.0, which fixes `worker_healthy` reporting only the first worker registered in a process. See #1254.

## [3.3.27] - 2026-12-20

### Changed

- Pins discord-core to core-v3.62.0. The message dispatcher and the delete-messages loop publish `worker_healthy` next to `heartbeat`, and `DispatchHttpServer` publishes `server_up`. `heartbeat` keeps emitting until the dashboards and alerts have moved. See #1254.

## [3.3.26] - 2026-12-20

### Changed

- On SIGTERM the dispatcher now stops taking new work in one step: the HTTP server refuses requests (`start_draining`) and the message-dispatcher workers, delete sweeper and delete-messages scan claim nothing further (`MessageDispatcher.start_draining`), before anything waits. The HTTP server then finishes its in-flight requests, and `stop` flushes what they enqueued, as before; items still on the work queue stay there for the next pod. Before, the workers kept dequeuing while the server drained. `DispatchHttpServer` publishes the server-up gauge (`heartbeat{background_job="dispatcher_server"}`). The pod name comes from core's `PodName`. See #1254.

## [3.3.25] - 2026-12-20

### Changed

- Pin discord-core to core-v3.61.0 (`Worker.watched` and `Worker.stop` in `run_pod`). See #1254.

## [3.3.24] - 2026-12-20

### Changed

- Pin discord-core to core-v3.60.0 (`run_pod`, `Worker`, the server-up gauge in `AiohttpServerBase`, `PodName`). See #1254.

## [3.3.23] - 2026-12-19

### Changed

- Documented the heartbeat and pod lifecycle gauges in telemetry.yaml now that the plugin reads gauges after every test; no runtime change

## [3.3.22] - 2026-12-19

### Changed

- Added telemetry.yaml, the manifest the pod's tests are checked against (otel-contract); no runtime change

## [3.3.21] - 2026-12-19

### Changed

- Moved the discord-core pin to core-v3.59.2 (opentelemetry-sdk 1.46.2)

## [3.3.20] - 2026-12-19

### Changed

- Bumped tnoff/discord-bot to v3.59.1

## [3.3.19] - 2026-12-18

### Changed

- Pin discord-core to core-v3.59.0 (the pod exports `pod_lifecycle_drain_seconds`). No behaviour change here. See #1349.

## [3.3.18] - 2026-12-18

### Changed

- Put the dispatcher on the pod lifecycle (pins core-v3.58.0): it begins as `dispatcher`, is `RUNNING` once logged in with its HTTP server and workers up, `DRAINING` from the moment SIGTERM lands (the HTTP server drains first, as before, then the workers stop), `CLOSING` for the Redis client, and `STOPPED` at the end. The phase is exported as `pod_lifecycle_phase{pod="dispatcher"}`. The message dispatcher and delete-messages loops no longer mark themselves stopped; the pod's drain does, for the probe and the heartbeat gauge alike. See #1349.

## [3.3.17] - 2026-12-17

### Changed

- Pinned core-v3.57.0, in which a draining pod's loops read as stopped for the probe and the heartbeat alike. No change in this pod yet. See #1349.

## [3.3.16] - 2026-12-17

### Changed

- Pinned core-v3.56.0, which adds the pod lifecycle (`POD_LIFECYCLE`). No change in this pod yet. See #1349.

## [3.3.15] - 2026-12-17

### Changed

- Pinned core-v3.55.0, which adds the public `drain_tasks` helper. No change in this pod. See #1349.

## [3.3.14] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.54.0, which adds the `event_loop_lag_seconds` gauge: the max asyncio event-loop wake-up lag per export window.

## [3.3.13] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.1, which keeps wake-signal waits under the Redis socket timeout.

## [3.3.12] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.0.

## [3.3.11] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.52.0.

## [3.3.10] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.51.0.

## [3.3.9] - 2026-12-15

### Changed

- Bumped tnoff/discord-bot to v3.50.1

## [3.3.8] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.50.0 (the `/v1` APIs of the broker, downloader and search pods are retired).

## [3.3.7] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.49.0 (broker, downloader and search APIs are on `/v2`; clients call `/v2`, and the broker, downloader and search pods answer `/v1` and `/v2`).

## [3.3.6] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.48.0 (drops the broker client's `next_result`; nothing reads download results back any more).

## [3.3.5] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.47.1 (drops the 1Hz status poller and the broker client's search-result calls).

## [3.3.4] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.46.0 (database API /v1 retired).

## [3.3.3] - 2026-12-13

### Changed

- Pinned discord-core to core-v3.45.0 (database API v2).

## [3.3.2] - 2026-12-13

### Changed

- Drops the dispatcher's unused in-process dispatch-client role (`submit_request`, `register_cog_queue` and the `_do_fetch_*` hooks on `MessageDispatcher`). Nothing in production called it: every client reaches the dispatcher over HTTP. Fetches still run through the work queue and store their result under the request id (#1351).

## [3.3.1] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.4

## [3.3.0] - 2026-12-12

### Changed

- Runs the delete-messages loop in the dispatcher, switched on by a `delete_messages` config section. It schedules old messages in the durable delete schedule (one replica scans per interval), so deletes survive a restart and take two fewer HTTP hops per channel. Moves `delete_message_check` here and drops `delete_message_result` (#1351).

## [3.2.36] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.3

## [3.2.35] - 2026-12-12

### Changed

- Bounds the fire-and-forget enqueues to Redis (16 at once), logs a failed enqueue instead of leaving an unretrieved task error, and keys a delete on its message so a re-swept backlog does not queue duplicates (#1378).

## [3.2.34] - 2026-12-11

### Changed

- Pins core-v3.44.0 (#1356).

## [3.2.33] - 2026-12-10

### Changed

- Bumped discord_core to core-v3.43.0

## [3.2.32] - 2026-12-10

### Changed

- Bumped tnoff/discord-bot to v3.42.0

## [3.2.31] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.41.0

## [3.2.30] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.40.3

## [3.2.29] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.40.0

## [3.2.28] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.39.0

## [3.2.27] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.38.0

## [3.2.26] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.37.0

## [3.2.25] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.36.0

## [3.2.24] - 2026-11-30

### Changed

- Bumped tnoff/discord-bot to v3.35.0

## [3.2.23] - 2026-11-29

### Changed

- Bumped tnoff/discord-bot to v3.34.0

## [3.2.22] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.1

## [3.2.20] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.0

## [3.2.19] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.32.0

## [3.2.18] - 2026-11-27

### Changed

- Bumped tnoff/discord-bot to v3.31.0

## [3.2.17] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.30.0

## [3.2.16] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.29.0

## [3.2.15] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.28.0

## [3.2.14] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.27.0

## [3.2.13] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.26.0

## [3.2.12] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.25.0

## [3.2.11] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.24.1

## [3.2.10] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.24.0

## [3.2.9] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.23.8

## [3.2.8] - 2026-11-10

### Changed

- Bumped tnoff/discord-bot to v3.23.3

## [3.2.7] - 2026-11-06

### Changed

- Bumped the discord_core pin to core-v3.23.0, which carries the corrupt-cache-object report contract.

## [3.2.6] - 2026-11-05

### Changed

- Bumped the discord_core pin to core-v3.22.4: a lost-fragment yt-dlp failure counts as a known transient, and the VideoCacheStore protocol declares `ready_remove(evict_all)`.

## [3.2.5] - 2026-11-04

### Changed

- Moved the test code that several test modules each carried a copy of into shared helpers, so the tests no longer need the `duplicate-code` pylint suppression.

## [3.2.4] - 2026-11-03

### Changed

- Removed pylint suppressions that suppress nothing (`--enable=useless-suppression` is clean) or repeat what `.pylintrc` already disables, and hoisted the local imports into the module headers.

## [3.2.3] - 2026-11-03

### Changed

- Bumped the discord_core pin to core-v3.22.0, which lets an object key carry a content digest that `get_file` and `upload_file` verify.

## [3.2.2] - 2026-11-03

### Changed

- Bumped tnoff/discord-bot to v3.21.3

## [3.2.1] - 2026-11-01

### Changed

- Bump the `discord_core` pin to core-v3.18.0: the dispatch seam's route check now includes the guild-roles routes, so this pod expects the dispatcher to serve them (it has since #1166). The pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.2.0] - 2026-10-31

### Changed

- Serves the four guild-roles fetches the commands pod will use for the `role` commands (#1030): `fetch_roles`, `fetch_member`, `fetch_role_members` and `change_member_role`, over Discord REST (`workers/guild_roles.py`, `servers/guild_roles_handlers.py`). `fetch_role_members` needs `members` in `general.intents`. Each request's id includes its `call_id`, so two calls never share a stored result.

## [3.1.12] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.17.0, which adds the guild-roles contract (#1030). Nothing in this pod uses it yet; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.1.11] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.15.0: no behavior change for this pod. The release only adds the guild-teardown route to the commands seam; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [3.1.10] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.1: `/health` on this pod no longer pings Redis, so a Redis outage longer than roughly 60 to 90 seconds no longer fails three liveness probes in a row and restarts the pod for a fault a restart cannot fix. Liveness still fails for a stalled background loop (staleness window, 300 s by default), so a much longer outage can still restart it. The Redis `PING` moved to `/ready`, which nothing in Kubernetes probes today.

## [3.1.9] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.0 (#1030): the guild-teardown contract (`HttpCommandsClient.teardown_guild`) is available to the commands pod and the gateway.

## [3.1.8] - 2026-10-28

### Changed

- Bump the `discord_core` pin to core-v3.13.0 (#1030): `playlist.queue` carries its shuffle and count arguments (`PlaylistQueueArgs`).

## [3.1.7] - 2026-10-27

### Changed

- Bump the `discord_core` pin to core-v3.12.0 (#1030): the shared music clients, `TrackQueuer` and the `PlayerGateway` Protocol are available to the commands pod.

## [3.1.6] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.11.0 (#1030): the playlist store and `playlist_public_view` are available to the commands pod.

## [3.1.5] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.10.0 (#1030): the markov store and `markov.on` arguments are available to the commands pod.

## [3.1.4] - 2026-10-23

### Changed

- Bump the `discord_core` pin to core-v3.9.0 (#1030): loops can treat a peer outage as non-fatal to liveness.

## [3.1.3] - 2026-10-22

### Changed

- Bump the `discord_core` pin to core-v3.8.0 (#1030, Phase 2): the commands route is part of the peer route check.

## [3.1.2] - 2026-10-21

### Changed

- Bump the discord_core pin to 3.7.0, which adds the commands contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.1.1] - 2026-10-21

### Changed

- Delayed message deletes (`delete_after`) now survive a dispatcher restart: the dispatcher records each one in Redis and every pod sweeps due deletes, instead of leaving them to discord.py's in-memory timer, which lost the delete when the pod was replaced during the delay (#1115)

## [3.1.0] - 2026-10-20

### Changed

- Changed the supported Python floor to 3.13 (3.11 and 3.12 dropped): tox now runs py313-py315 with pylint and bandit on 3.15, and requires-python is >=3.13 (tox and Dockerfiles are repo-wide)

## [3.0.10] - 2026-10-20

### Changed

- Bump the discord_core pin to 3.5.1 (#1030)

## [3.0.9] - 2026-10-19

### Changed

- Bump the discord_core pin from core-v3.4.3 to core-v3.5.0, which adds the gateway-intent contract (#1030, Phase 2). Nothing in this pod uses it yet.

## [3.0.8] - 2026-10-13

### Changed

- Bumped the `discord-core` pin to 3.4.3.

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

## [3.0.2] - 2026-10-08

### Changed

- Drop the TYPE_CHECKING import guards: Bot-facing helpers move to the gateway/dispatcher-only modules, and shared code types its injected objects with Protocols (#1036).

## [3.0.1] - 2026-10-08

### Changed

- Drop stale single-process wording from comments (#1036).

