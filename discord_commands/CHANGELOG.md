# Changelog
## [0.23.55] - 2027-01-02

### Changed

- Bumped tnoff/dappertable to v1.1.19

## [0.23.54] - 2027-01-02

### Changed

- Pin discord_core to core-v3.112.0: the dispatch client posts one guild's sends and deletes one after another, and the dispatch queue no longer ties within a millisecond, so a command's messages keep their order (#1431).

## [0.23.53] - 2027-01-01

### Changed

- Pin discord_core to core-v3.111.0 (#1431).

## [0.23.52] - 2027-01-01

### Changed

- The playlist store calls keyed by a row id now require `guild_id` and always send it (#1431).

## [0.23.51] - 2027-01-01

### Changed

- Pin core 3.110.0. general.database_http_urls names the pods of a sharded db in shard order (instead of database_http_url).

## [0.23.50] - 2027-01-01

### Changed

- Run `apt-get upgrade` in the image so Debian security fixes published after the base tag was built are included.

## [0.23.49] - 2027-01-01

### Changed

- Pin core 3.109.0. main() calls load_pod_config instead of repeating enable_request_spans and parse_and_validate_config.

## [0.23.48] - 2027-01-01

### Changed

- Pin core 3.108.0. The Redis check, health server, bind address and music limits come from the shared helpers; the run wrapper is run_commands, and the missing-Redis message now reads 'Redis required for commands HA mode'.

## [0.23.47] - 2027-01-01

### Changed

- Point the docstrings and comments at the cog docs under docs/cogs/ (the per-cog pages moved there); no behaviour change.

## [0.23.46] - 2026-12-31

### Changed

- Pin discord_core to core-v3.107.0. The playlist client and `!playlist` commands send the guild with every call keyed by a playlist or item id, so a sharded db can route them (#1431).

## [0.23.45] - 2026-12-31

### Changed

- Pin discord_core to core-v3.106.0 (shard support for the dispatcher work queue, off until configured; take_payload removed).

## [0.23.44] - 2026-12-30

### Changed

- Pin discord_core to core-v3.104.0 (claims: a request that keeps killing its pod is dropped and reported, pops claim before they remove).

## [0.23.43] - 2026-12-29

### Changed

- Pin discord_core to core-v3.103.1 (a dispatcher take refuses a guild a worker already holds).

## [0.23.42] - 2026-12-29

### Changed

- Creating a playlist whose name two commands raced to take now says the name already exists, as the up-front check does, instead of surfacing the db pod's raw SQLAlchemy error (the db pod answers 409, read as `PlaylistNameTaken`) (#1254).

## [0.23.41] - 2026-12-29

### Changed

- Pins discord_core 3.103.0 (adds ClaimedPops, RedisClaimMixin and the search worker's holding/reap_claims hooks, #1609).

## [0.23.40] - 2026-12-29

### Changed

- The manifest no longer ignores the `s3_client` scope: this pod makes no object-store calls, so there is nothing of the library's to hide (#1254).

## [0.23.39] - 2026-12-29

### Changed

- Pins discord_core 3.101.0, which keeps the dispatch worker's taken item in flight so a hard kill repeats it instead of losing it (#1609).

## [0.23.38] - 2026-12-29

### Changed

- Pins `discord_core` 3.100.0, which retires the broker's `/v2` and drops the `seam_response_invalid` counter (#1254).

## [0.23.37] - 2026-12-28

### Changed

- Moves to core 3.99.0, which fences the dispatch queue's lane holds and bundle locks (#1431).

## [0.23.36] - 2026-12-28

### Changed

- Documents two client spans the pod emits in prod and no test reached: `POST /v1/dispatch/send` (how a command replies) and `POST /v3/guilds/{guild_id}/queue/clear` (the `clear` command), through a flow test over the real broker and dispatcher clients (#1254).

## [0.23.35] - 2026-12-28

### Changed

- Drops the `commands_redelivered`, `commands_discarded` and `commands_reaped` counters (#1254). Every command taken off the queue already had a `commands.run` span, and a command that is not run now gets one too, with `command.outcome` (`unreadable`, `no_handler`, `interrupted`, `given_up`) saying why; those are ERROR except `interrupted`, a restart that the user was told about, so the consumer error rate sees them. `commands.run` also carries `command.delivery` (`first`, or `rerun` for a repeat that was safe to run again). A reap of a dead worker's commands is the warning log alone.

## [0.23.34] - 2026-12-28

### Changed

- Pins `discord_core` 3.97.0, which moves the broker's API to `/v3` beside `/v2` (#1254).

## [0.23.33] - 2026-12-28

### Changed

- Bumped tnoff/dappertable to v1.1.18

## [0.23.32] - 2026-12-28

### Changed

- Moves to core 3.96.0, which retires the db API's `/v2` and the `video_cache` catalog routes (#1571).

## [0.23.31] - 2026-12-27

### Changed

- Moves to core 3.95.0 (db API `/v3`) (#1571).

## [0.23.30] - 2026-12-27

### Changed

- Pinned `discord_core` 3.94.0, which adds the database API's cache link routes (#1571).

## [0.23.29] - 2026-12-27

### Changed

- `HttpYoutubeMusicSearchClient` has no `submit`: nothing called it, and the search pod no longer serves the route (#1254).

## [0.23.28] - 2026-12-27

### Changed

- Pins `discord_core` 3.92.0, which moves the search pod's API to `/v4` beside `/v3` (#1254).

## [0.23.27] - 2026-12-27

### Changed

- `HttpMediaSearchClient` drops `spotify_source` and `youtube_source`, which nothing called; `submit_input` is all it does (#1254).

## [0.23.26] - 2026-12-27

### Changed

- Pins `discord_core` 3.90.0, which moves the search pod's API to `/v3` beside `/v2` (#1254).

## [0.23.25] - 2026-12-26

### Changed

- Pin discord_core 3.88.0, which drops the `queue_worker_*` gauges from the shared queue poller (#1254).

## [0.23.24] - 2026-12-26

### Changed

- The manifest documents the CLIENT spans the pod makes to the broker, the downloader and the search pod, recorded from flow tests that run its player gateway, enqueuer and guild teardown over the real clients (#1254).

## [0.23.23] - 2026-12-25

### Changed

- Pins `discord_core` 3.87.0: the `http.client.*` metrics no longer carry the peer's host label (#1254).

## [0.23.22] - 2026-12-24

### Changed

- Pins `discord_core` 3.86.0, which no longer has the peer route check or `GET /_contract/routes` (#1254). The manifest and telemetry page document `event_loop_lag_seconds`, which a test of the pod's own `run_loop` now exports.

## [0.23.21] - 2026-12-24

### Changed

- No longer starts the peer route check or serves `GET /_contract/routes`, and passes no `seam_contract` to its clients (#1254). The `seam_contract_breach` metric is no longer emitted.

## [0.23.20] - 2026-12-24

### Changed

- Pins `discord_core` 3.85.0: a cancelled span ends ERROR with the description `cancelled` instead of UNSET (#1254).

## [0.23.19] - 2026-12-23

### Changed

- Reports `queue_oldest_wait_seconds` for the commands queue: the longest any guild's head command has waited (#1254).

## [0.23.18] - 2026-12-23

### Changed

- Pins discord-core 3.82.0 (loops can register as non-gating, which this pod does not use) so every pod runs one core (#1254).

## [0.23.17] - 2026-12-23

### Changed

- Pins discord-core 3.81.0 (the dispatch queue's depth reporting, which this pod does not use) so every pod runs one core (#1254).

## [0.23.16] - 2026-12-23

### Changed

- Bump discord_core to 3.80.0 (the dispatch queue is one queue per guild); nothing in this pod changes (#1254).

## [0.23.15] - 2026-12-23

### Changed

- Pinned to core 3.79.0, which adds `consumer_span(parent=)` and `MediaRequest.trace_parent` (#1254).

## [0.23.14] - 2026-12-23

### Changed

- A guild teardown runs under a `commands.guild_teardown` CONSUMER span (queue `guild_teardown`), ERROR when it failed (the failure was only logged, so nothing counted it), and starts with an empty trace context instead of the request's that asked for it (#1254).

## [0.23.13] - 2026-12-23

### Changed

- A guild's command worker is started with an empty trace context. It was created in the request that queued the first command and then ran every later command for the guild, so each `commands.run` span was a child of that one request's span (#1254).

## [0.23.12] - 2026-12-22

### Changed

- `commands.run` is opened through `consumer_span` and says its queue (#1254).
- Pins discord-core 3.78.0.

## [0.23.11] - 2026-12-22

### Changed

- Pin discord-core to 3.77.0 (#1254).

## [0.23.10] - 2026-12-22

### Changed

- Pin discord-core to 3.76.0, which drops the unused `worker_pod_main_loop` (#1254).

## [0.23.9] - 2026-12-22

### Changed

- Pins core 3.75.0. The metrics poller is a watched worker (`worker_healthy{worker="command_metrics"}`), and the pod names itself on the lifecycle from the top of its entrypoint. `guild_teardown` stays unwatched: it is a task per request, with no loop to stall (#1254).

## [0.23.8] - 2026-12-22

### Changed

- Pin discord-core to 3.74.0: liveness pings Redis, `/ready` waits for tracked servers, `pod_ready_check` carries a `probe` label.

## [0.23.7] - 2026-12-22

### Changed

- The health endpoint is the shared `RedisPingHealthServer` (as `pod="commands"`) instead of `CommandsHealthServer`: the pod holds a Redis connection, so a Redis that does not answer now fails its probes. Takes effect once the pod pins `discord_core` 3.74 (#1254).

## [0.23.6] - 2026-12-22

### Changed

- Pinned `discord_core` to 3.72.0, which retires the `dispatch_request` counter; every dispatch call is a route-named CLIENT span (#1254).

## [0.23.5] - 2026-12-21

### Changed

- Pins core 3.71.0 (#1254).

## [0.23.4] - 2026-12-21

### Changed

- The manifest documents `discord.idle_poll` on the dispatch result poll, which marks a 202 "not yet" as idle (#1254).

## [0.23.3] - 2026-12-21

### Changed

- Pins core 3.70.0: the `api_requests` counter and `pod_lifecycle_drain_seconds` are gone from this pod's metrics (request counts come from the span metrics, `traces_span_metrics_calls`; a drain's length from `pod_lifecycle_phase`). See #1254.

## [0.23.2] - 2026-12-21

### Changed

- Pins core 3.69.0. Calls to a peer have one CLIENT span, named by route like the peer's request span and its parent (`enable_request_spans()` at startup). The HTTP server's requests each get one SERVER span from the base, named `{METHOD} {route}` with `http.route` and `api_version`; handlers no longer open their own SERVER spans (the `broker.checkout`-style names are gone). See #1254.

## [0.23.1] - 2026-12-20

### Changed

- Drops the gauges the shared families replaced: the `heartbeat` calls and descriptions go (`worker_healthy`/`server_up` stay), and the pod's per-queue depth gauges go where `queue_depth` already reports them. Pins core 3.65.0. See #1254.

## [0.23.0] - 2026-12-20

### Changed

- Reports its queue depth on the shared `queue_depth{queue, state}` family (and its oldest wait on `queue_oldest_wait_seconds` where it has one), beside the gauge it emits today. Pins core 3.64.0. See #1254.

## [0.22.20] - 2026-12-20

### Changed

- Declared the service name this pod's telemetry is emitted under (`service:`) in telemetry.yaml; no runtime change

## [0.22.19] - 2026-12-20

### Changed

- Pins discord-core to core-v3.63.0, which fixes `worker_healthy` reporting only the first worker registered in a process. See #1254.

## [0.22.18] - 2026-12-20

### Changed

- Pins discord-core to core-v3.62.0. Its workers publish `worker_healthy` next to `heartbeat`, and its HTTP server publishes `server_up`. `heartbeat` keeps emitting until the dashboards and alerts have moved. See #1254.

## [0.22.17] - 2026-12-20

### Changed

- The commands pod now starts, drains and closes through core's `run_pod`. On SIGTERM the HTTP server refuses new requests and the executor stops claiming commands in one step; each guild worker finishes the command it is on (within the executor's drain budget) and anything still queued stays on its Redis list for the next pod, which picks it up at startup. Before, a draining pod kept working through every command it had accepted. The pod now has its first worker-health signal: the executor's maintenance task (lease refresh, guild sweep, reaping) reports into loop health and `heartbeat{background_job="command_executor"}`, so a wedged executor fails the liveness probe. `CommandsHttpServer` publishes the server-up gauge (`heartbeat{background_job="commands_server"}`). Redis is now closed after the executor, teardown and clients, by the runner. See #1254.

## [0.22.16] - 2026-12-20

### Changed

- Pin discord-core to core-v3.61.0 (`Worker.watched` and `Worker.stop` in `run_pod`). See #1254.

## [0.22.15] - 2026-12-20

### Changed

- Pin discord-core to core-v3.60.0 (`run_pod`, `Worker`, the server-up gauge in `AiohttpServerBase`, `PodName`). See #1254.

## [0.22.14] - 2026-12-19

### Changed

- Documented the heartbeat and pod lifecycle gauges in telemetry.yaml now that the plugin reads gauges after every test; no runtime change

## [0.22.13] - 2026-12-19

### Changed

- Added telemetry.yaml, the manifest the pod's tests are checked against (otel-contract); no runtime change

## [0.22.12] - 2026-12-19

### Changed

- Moved the discord-core pin to core-v3.59.2 (opentelemetry-sdk 1.46.2)

## [0.22.11] - 2026-12-19

### Changed

- Bumped tnoff/discord-bot to v3.59.1

## [0.22.10] - 2026-12-18

### Changed

- Pin discord-core to core-v3.59.0 (the pod exports `pod_lifecycle_drain_seconds`). No behaviour change here. See #1349.

## [0.22.9] - 2026-12-18

### Changed

- Pin discord-core to core-v3.58.0 (`bot_lifecycle` can drive the pod lifecycle). No behaviour change here. See #1349.

## [0.22.8] - 2026-12-17

### Changed

- Pinned core-v3.57.0 and put the commands pod on the pod lifecycle: it begins as `commands`, is `RUNNING` once everything is started, `DRAINING` while the HTTP server stops accepting and the executor, teardown and metrics finish, `CLOSING` while the dispatcher client and the other clients close and Redis last, and `STOPPED` at the end. The phase is exported as `pod_lifecycle_phase{pod="commands"}`. See #1349.

## [0.22.7] - 2026-12-17

### Changed

- Pinned core-v3.56.0, which adds the pod lifecycle (`POD_LIFECYCLE`). No change in this pod yet. See #1349.

## [0.22.6] - 2026-12-17

### Changed

- Pinned core-v3.55.0 and dropped `workers/drain.py` for core's `drain_tasks`. No behaviour change: the executor, the guild teardown and the other jobs drain exactly as before. See #1349.

## [0.22.5] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.54.0, which adds the `event_loop_lag_seconds` gauge: the max asyncio event-loop wake-up lag per export window.

## [0.22.4] - 2026-12-16

### Changed

- SCAN passes over the keyspace now ask for 500 keys per call instead of Redis's default of 10. The metrics refresh and the reapers scan every 15-30s, and with a growing keyspace they were the largest source of idle Redis commands (about 25 a second).

## [0.22.3] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.1, which keeps wake-signal waits under the Redis socket timeout.

## [0.22.2] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.53.0.

## [0.22.1] - 2026-12-16

### Changed

- Pinned discord-core to core-v3.52.0.

## [0.22.0] - 2026-12-15

### Changed

- Metrics for the Redis command queue: `command_queue_depth`, `command_queue_held`, `commands_redelivered`, `commands_discarded` and `commands_reaped`. A command cut off mid-run is now repeated only when it just reads and answers; `markov.on`/`off`, `join`, `stop` and `role.add`/`remove` are no longer repeated either, because a repeat of a crashed pod's command can arrive after something newer and undo it.

## [0.21.0] - 2026-12-15

### Changed

- Accepted commands and guild teardowns now wait in Redis until they have run (`discord_bot:commands:*`), so a pod that crashes no longer drops them; a command cut off mid-run that is not safe to repeat is not run again and the user is told to send it again. Requires `general.redis_url` (or `redis_sentinel`) in the commands config.

## [0.20.6] - 2026-12-15

### Changed

- The command executor now logs through the shared `main` logger, so its "dropping N queued command(s)" and drain-budget warnings reach Loki.

## [0.20.5] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.51.0.

## [0.20.4] - 2026-12-15

### Changed

- Bumped tnoff/discord-bot to v3.50.1

## [0.20.3] - 2026-12-15

### Changed

- Pinned discord-core to core-v3.50.0 (the `/v1` APIs of the broker, downloader and search pods are retired).

## [0.20.2] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.49.0 (broker, downloader and search APIs are on `/v2`; clients call `/v2`, and the broker, downloader and search pods answer `/v1` and `/v2`).

## [0.20.1] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.48.0 (drops the broker client's `next_result`; nothing reads download results back any more).

## [0.20.0] - 2026-12-14

### Changed

- The commands pod no longer runs the download-result loop: the broker hands finished downloads on itself (#1396), so the pod has no background loops left. Removes `ResultLoops`, `MusicResultsLoop`, `MediaEnqueuer.add_playlist_item` / `enqueue_download` and the `process_download_results` heartbeat; `MediaEnqueuer` no longer takes the playlist store, player gateway or server playlist size.

## [0.19.3] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.47.1 (drops the 1Hz status poller and the broker client's search-result calls).

## [0.19.2] - 2026-12-14

### Changed

- Pinned discord-core to core-v3.46.0 (database API /v1 retired).

## [0.19.1] - 2026-12-13

### Changed

- Pinned discord-core to core-v3.45.0 (database API v2).

## [0.19.0] - 2026-12-13

### Changed

- Stops polling the downloader's status endpoint once a second. The only reader was `pending_downloads` in a guild's player status, which `!skip`, `!clear` and the other queue commands use to tell a silent player from an idle one; it now counts the guild's open bundles from the broker, on demand, so it also sees tracks still in the search pod's queues. `monitoring.tracing.trace_queue_worker_status_poll` no longer affects this pod.

## [0.18.0] - 2026-12-13

### Changed

- Removes the `process_search_results` loop and its `process_search_results` heartbeat series, and the `music.download.server_queue_priority` setting this pod no longer reads: the search pod routes its own resolved searches (#1396, #1398). The pod stops polling the broker's `/search-results/next`. `process_download_results` is unchanged. Roll out after the search pod release has been running, so nothing is left on the broker's search-result queue.

## [0.17.0] - 2026-12-13

### Changed

- Removes the markov history loop, its result consumer and the `markov.loop_sleep_interval`, `message_check_limit` and `history_retention_days` settings: the loop now runs in the db pod (#1358). `!markov` commands and `markov.server_reject_list` are unchanged. Turn the loop on in the db pod only after this release has rolled, so two loops never run at once.

## [0.16.1] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.4

## [0.16.0] - 2026-12-12

### Changed

- Removes the delete-messages loop, which now runs in the dispatcher: `general.include.delete_messages` and the `delete_messages` section are ignored here. Turn it off here after releasing the dispatcher with the section in its config (#1351).

## [0.15.4] - 2026-12-12

### Changed

- Bumped tnoff/dappertable to v1.1.16

## [0.15.3] - 2026-12-12

### Changed

- Bumped tnoff/discord-bot to v3.44.3

## [0.15.2] - 2026-12-12

### Changed

- Caps how many deletes one history result submits per channel (`delete_messages.max_deletes_per_check`, default 25), so a backlogged channel drains over several checks instead of flooding Discord with rate-limited deletes (#1378).

## [0.15.1] - 2026-12-11

### Changed

- Removes the commands pod's own expand-and-queue path (`enqueue_media_requests`), now that the search pod queues each `!play` track (#1356). `MediaEnqueuer` no longer takes the search-queue and download clients or the queue-priority map. The config reference says `music.media_search_client.url` is where `!play` inputs are posted.

## [0.15.0] - 2026-12-11

### Changed

- `!play`, `playlist item-add`, `playlist queue` and `random play` now hand the search pod one input and return, instead of expanding and queueing each track themselves. The search pod queues the tracks as it expands them, so a command cut off partway no longer strands a half-queued playlist. A pod that cannot be reached tears the placeholder bundle down and says so (#1356). Needs the search pod to have `music.download_client.url` set before this is deployed.

## [0.14.1] - 2026-12-11

### Changed

- Uses discord_core's HTTP queue-worker and download clients instead of its own copies, and pins core-v3.44.0 (#1356).

## [0.14.0] - 2026-12-10

### Changed

- Uses discord_core's `TrackQueuer` and `PlayerQueue` instead of its own copies, and pins core-v3.43.0 (#1356).

## [0.13.2] - 2026-12-10

### Changed

- Bumped tnoff/discord-bot to v3.42.0

## [0.13.1] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.41.0

## [0.13.0] - 2026-12-08

### Changed

- Every background job in the commands pod now finishes what it holds on shutdown before it is cancelled, the same rule the queue-consumer pods got from `worker_pod_main_loop` (`workers/drain.py`). The command executor used to cancel its guild workers the moment the pod stopped, dropping commands it had already answered 202 for; it now runs them for up to 10s once the HTTP server has stopped accepting. The markov and delete-messages consumers finish the result they are handling instead of being cancelled at once (the producers, which only ask for fetches, still are). The result loops and teardowns already waited; they now log a WARNING naming how many tasks were cancelled when their budget runs out. The jobs drain side by side, so the shutdown takes a few budgets rather than their sum. A download or search result the result loops popped from the broker and had not yet handed on (to the player, the download queue, a playlist, or a failure report) when the budget ran out is now put back on the broker's queue (`register_download_result` / `register_search_result`) instead of being lost; once it has been handed on it is not, since that would queue it twice. A result put back goes to the end of the queue.

## [0.12.25] - 2026-12-08

### Changed

- Bumped tnoff/discord-bot to v3.40.3

## [0.12.24] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.40.0

## [0.12.23] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.39.0

## [0.12.22] - 2026-12-03

### Changed

- Bumped tnoff/discord-bot to v3.38.0

## [0.12.21] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.37.0

## [0.12.20] - 2026-12-01

### Changed

- Bumped tnoff/discord-bot to v3.36.0

## [0.12.19] - 2026-11-30

### Changed

- Bumped tnoff/discord-bot to v3.35.0

## [0.12.18] - 2026-11-29

### Changed

- Bumped tnoff/discord-bot to v3.34.0

## [0.12.17] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.1

## [0.12.16] - 2026-11-28

### Changed

- Bumped tnoff/dappertable to v1.1.15

## [0.12.13] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.33.0

## [0.12.11] - 2026-11-28

### Changed

- Bumped tnoff/discord-bot to v3.32.0

## [0.12.9] - 2026-11-27

### Changed

- Bumped tnoff/discord-bot to v3.31.0

## [0.12.8] - 2026-11-26

### Changed

- Bumped tnoff/dappertable to v1.1.14

## [0.12.7] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.30.0

## [0.12.6] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.29.0

## [0.12.5] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.28.0

## [0.12.4] - 2026-11-26

### Changed

- Bumped tnoff/discord-bot to v3.27.0

## [0.12.3] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.26.0

## [0.12.2] - 2026-11-25

### Changed

- Tests only: the S3 patches in the commands tests follow the broker's switch to discord_core's asyncio S3 calls (needs discord_core 3.25.0).

## [0.12.1] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.25.0

## [0.12.0] - 2026-11-25

### Changed

- Spans are now named after this pod: `music.process_download_results`, `music.process_search_results`, `music.add_source_to_player` and `music.search_client.check_source` became `commands.process_download_results`, `commands.process_search_results`, `commands.add_source_to_player` and `commands.search_client.check_source`. `process_download_results` is a CONSUMER span, so the Consumer Span Error Rate alert still counts it, by `service_name`, which did not change. The markov and delete_messages loop spans keep their names on purpose: the collector's drop filter matches `^markov` and `^delete_messages`, and renaming them would stop it dropping their OK spans. Also, `enqueue_media_requests` now runs each item under its own root span, `commands.enqueue_media_request`, linked back to the command, instead of under the command's span. A 48-song playlist used to make one 279-span trace across five pods; each item is now its own small trace and the command stays one click away. Control flow is unchanged: the per-item body moved into `_enqueue_one`, which reports whether to carry on, stop on a full queue, or abort on blocked puts.

## [0.11.12] - 2026-11-25

### Changed

- Bumped tnoff/discord-bot to v3.24.1

## [0.11.11] - 2026-11-25

### Changed

- Dropped a stale comment that named boto3 as an import-chain dependency; discord_core no longer uses it.

## [0.11.10] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.24.0

## [0.11.9] - 2026-11-24

### Changed

- Bumped tnoff/discord-bot to v3.23.8

## [0.11.8] - 2026-11-10

### Changed

- Bumped tnoff/discord-bot to v3.23.3

## [0.11.7] - 2026-11-06

### Changed

- Bumped the discord_core pin to core-v3.23.0, which carries the corrupt-cache-object report contract.

## [0.11.6] - 2026-11-05

### Changed

- Bumped the discord_core pin to core-v3.22.4: a lost-fragment yt-dlp failure counts as a known transient, and the VideoCacheStore protocol declares `ready_remove(evict_all)`.

## [0.11.5] - 2026-11-04

### Changed

- Moved the test code that several test modules each carried a copy of into shared helpers, so the tests no longer need the `duplicate-code` pylint suppression.

## [0.11.4] - 2026-11-03

### Changed

- Removed pylint suppressions that suppress nothing (`--enable=useless-suppression` is clean) or repeat what `.pylintrc` already disables, and hoisted the local imports into the module headers.

## [0.11.3] - 2026-11-03

### Changed

- Bumped the discord_core pin to core-v3.22.0, which lets an object key carry a content digest that `get_file` and `upload_file` verify.

## [0.11.2] - 2026-11-03

### Changed

- Bumped tnoff/discord-bot to v3.21.3

## [0.11.1] - 2026-11-03

### Changed

- Bumped tnoff/dappertable to v1.1.13

## [0.11.0] - 2026-11-01

### Changed

- `clients/http_playlist_store` moved in from `discord_core` (#1030): the gateway no longer builds it, so the commands pod is the only image that reaches it, with its test.

## [0.10.1] - 2026-11-01

### Changed

- Docs only: the pod docstrings, pyproject comments and Dockerfile comments describe the finished split (every command group and the background loops run here) instead of the move in progress (#1030).

## [0.10.0] - 2026-11-01

### Changed

- The markov and delete-messages loops run here (#1030), when `general.include.markov` / `delete_messages` turn them on: `loop_logic/markov.py` and `delete_messages.py` moved over from the gateway, with their config models (`types/loop_config.py`) and `workers/dispatch_loops.py`, which asks the dispatcher for channel history and emojis, handles the results, and sends the deletes. The loops' heartbeat and queue-depth series now come from this pod, under the same job names. Deploy the gateway image first: both pods running the markov loop would write the same messages twice.
- `clients/http_markov_store` and `clients/http_guild_analytics_store` moved in from `discord_core` (the closure guard: only this pod reaches them now), with their tests.

## [0.9.0] - 2026-11-01

### Changed

- The `role` commands run here (#1030): `command_logic/role.py` and `role_gateway.py` moved over from the gateway, with the `role` config models (`types/role_config.py`) and `clients/http_guild_roles_client.py`, the pod's dispatch client now also answering the role commands' `RoleGateway` through the dispatcher's guild-roles fetches. The pod reads the `role` section of the shared config. The dispatcher's `general.intents` needs `members` for `role users`.

## [0.8.2] - 2026-11-01

### Changed

- Bump the `discord_core` pin to core-v3.18.0: the dispatch seam's route check now includes the guild-roles routes, so this pod expects the dispatcher to serve them (it has since #1166). The pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [0.8.1] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.17.0, which adds the guild-roles contract (#1030). Nothing in this pod uses it yet; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [0.8.0] - 2026-10-30

### Changed

- The pod now owns the music clients and the enqueue logic (#1030), moved out of `discord_core` now that no other image reaches them: `discord_commands/clients/` (`HttpDownloadClient`, `HttpYoutubeMusicSearchClient`, `HttpMediaSearchClient`, `HttpQueueWorkerClient`, `SearchClient`), `discord_commands/utils/` (`MediaEnqueuer`, `TrackQueuer`, `playlist_view`) and `discord_commands/types/playlist_add_result.py`, with their tests. No behaviour change. The gateway-side tests of the enqueue, search-driver and add-to-player flows are ported here over the `ResultsPod` harness.

## [0.7.2] - 2026-10-30

### Changed

- Bump the `discord_core` pin to core-v3.15.0: no behavior change for this pod, which already serves the guild-teardown route the release adds to the commands seam. The pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [0.7.1] - 2026-10-29

### Changed

- The route test expects the pod to serve exactly `commands.ALL` again, now that the teardown route is part of it (core 3.15.0). No behaviour change.

## [0.7.0] - 2026-10-29

### Changed

- The pod serves `POST /guilds/{guild_id}/teardown` (#1030), which the gateway calls when a guild's player goes away. It answers 202 once it has started the job, which runs off the guild's command FIFO (`discord_commands/workers/guild_teardown.py`): it clears the guild's queued downloads and searches, pushes `DISCARDED` for each dropped request, blocks both queues for the guild, and deletes the guild's bundles except those of playlist adds it left queued. A repeat while one is running is dropped, a request the broker no longer knows does not stop the rest, and shutdown lets a teardown in flight finish (10 s) before cancelling it. No new config. Deploy this image before the gateway's: until it runs the gateway's teardown requests fail, and queued work for a closed guild is left to the result loop.

## [0.6.2] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.1: no behavior change for this pod. The release changes the Redis pods' health endpoint, which this pod does not use; the pin moves with the other six (tests/cli/test_package_pins.py requires them to agree).

## [0.6.1] - 2026-10-29

### Changed

- Bump the `discord_core` pin to core-v3.14.0 (#1030): the guild-teardown contract (`HttpCommandsClient.teardown_guild`) is available to the commands pod and the gateway.

## [0.6.0] - 2026-10-28

### Changed

- The pod runs the music result loops (#1030): `process_search_results` pops a resolved search from the broker, cache-checks it and submits the download, and `process_download_results` pops a finished download and queues it for the guild's player through `BrokerPlayerGateway.add_cached`, which wakes the player with a gateway intent. `MusicResultsLoop` moved here from the gateway (`discord_commands/loop_logic/music_results.py`). Both loops report through `LoopHealth` with the same heartbeat names, so the series now carry `job="discord-commands"`; shutdown lets an iteration in flight finish (5 s) before cancelling, because both pops are destructive. No new config. Deploy this image before the gateway's, so the loops are never both absent (the broker holds results until a consumer runs).

## [0.5.0] - 2026-10-28

### Changed

- **Breaking config:** `music.broker_client.url`, `music.download_client.url`, `music.youtube_music_search_client.url` and `music.media_search_client.url` are now required (the pod refuses to start without them), the same keys the gateway reads. The pod now serves every music command (#1030, Phase 2): `join`, `play`, `skip`, `stop`, `clear`, `shuffle`, `remove`, `bump`, `history`, `move-messages`, `random-play`, `music-stats`, and `playlist item-add`, `playlist queue`, `playlist save-queue` and `playlist save-history`. It has no player: `BrokerPlayerGateway` reads a guild's player from the broker's queue and asks the gateway to join, stop, move the status messages or wake the player with gateway intents, waiting up to 35 s for a join. Cache hits are queued on the broker by the pod (`TrackQueuer`) and the player is woken. The pod also reads `music.player.queue_max_size` (default 128) and `music.download.server_queue_priority`, starts the downloader client's status poller (what `pending_downloads` reads) and closes the new clients on shutdown. `play` and the other commands are queued per guild like the rest, so a `skip` waits behind a `play` that is still enqueuing a large playlist.

## [0.4.2] - 2026-10-28

### Changed

- Bump the `discord_core` pin to core-v3.13.0 (#1030): `playlist.queue` carries its shuffle and count arguments (`PlaylistQueueArgs`).

## [0.4.1] - 2026-10-27

### Changed

- Bump the `discord_core` pin to core-v3.12.0 (#1030): the shared music clients, `TrackQueuer` and the `PlayerGateway` Protocol are available to the commands pod.

## [0.4.0] - 2026-10-26

### Changed

- The pod now serves `playlist create`, `playlist list`, `playlist show`, `playlist delete`, `playlist rename`, `playlist item-remove` and `playlist merge` (#1030, Phase 2): the commands that only touch the playlist store moved here from the gateway and read and write through the db pod with `HttpPlaylistStore`, which the pod closes on shutdown. It reads `music.playlist.server_playlist_max_size` (default 64) and `music.general.message_delete_after` (default 300) from its own config. Replies can now carry a delete timer (`Reply` takes `delete_after`), which the playlist replies use as the gateway's did. A negative playlist index is now refused instead of indexing the list from its end. The "database is not enabled" reply is gone from these commands: the pod always has the db url.

## [0.3.1] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.11.0 (#1030): the playlist store and `playlist_public_view` are available to the commands pod.

## [0.3.0] - 2026-10-25

### Changed

- **Breaking config:** `general.database_http_url` is now required (the pod refuses to start without it). The pod now serves `markov on`, `markov off`, `markov list-channels` and `markov speak` (#1030, Phase 2): their logic moved here from the gateway and reads and writes through the db pod with `HttpMarkovStore`, which the pod closes on shutdown after the dispatcher client. `markov.server_reject_list` is read from this pod's config. `markov on` takes the channel-type check from the gateway (`channel_is_text_or_voice`) because the pod has no Discord connection.

## [0.2.3] - 2026-10-25

### Changed

- Bump the `discord_core` pin to core-v3.10.0 (#1030): the markov store and `markov.on` arguments are available to the commands pod.

## [0.2.2] - 2026-10-25

### Changed

- Bumped tnoff/dappertable to v1.1.12

## [0.2.1] - 2026-10-23

### Changed

- Bump the `discord_core` pin to core-v3.9.0 (#1030): loops can treat a peer outage as non-fatal to liveness.

## [0.2.0] - 2026-10-22

### Changed

- The pod now serves `hello`, `roll`, `meta` and `urban` (#1030, Phase 2): their logic moved here from the gateway, and the pod replies through the dispatcher, so `general.dispatch_http_url` is now required. It starts the peer route check for its dispatcher client and closes the client after the executor on shutdown. Adds `beautifulsoup4` and `dappertable`.

## [0.1.1] - 2026-10-22

### Changed

- Bump the `discord_core` pin to core-v3.8.0 (#1030, Phase 2): the commands route is part of the peer route check.

## [0.1.0] - 2026-10-21

### Changed

- New pod: `discord-commands`, the process that will run command logic for the gateway (#1030, Phase 2). This is the skeleton and serves nothing yet: `POST /commands/{command}` validates the envelope and arguments, drops a replayed `request_id`, queues the command on its guild's FIFO and answers 202, but no command has a handler, so every known command answers 501 and the gateway forwards nothing to it. Handlers arrive with the logic, one command group at a time.

