# Changelog

## [3.113.0] - 2027-01-02

### Changed

- Retire the db API's `/v3` (#1431): `discord_db` lists 3 in `RETIRED_MAJORS` and no longer in `OLDER_MAJORS`, and the `PLAYLIST_V3` route group, the six `*RequestV3` models and `REQUESTS_V3` are gone. Every client has called `/v4` since core 3.111.0, and `/v3` has been at zero in the span metrics.

## [3.112.0] - 2027-01-01

### Changed

- Fix messages from one command reaching Discord out of order (a long `!playlist show` came out last page first): `HttpDispatchClient` now posts the sends and deletes of one guild, and the calls on one mutable bundle key, one after another instead of as racing tasks, and the dispatch queue's score no longer ties within a millisecond (a tie was ordered by a random uuid).

## [3.111.0] - 2027-01-01

### Changed

- Db API v4 beside v3 (#1431): `guild_id` is required on the ten playlist routes keyed by a row id (`get_playlist`, `delete_playlist`, `rename_playlist`, `mark_queued`, `get_playlist_size`, `list_items`, `add_items`, `delete_item`, `delete_item_by_index`, `record_history_item`), on their request models and on `PlaylistStore`, so a sharded db can find the shard. That breaks `/v3`, which keeps answering them as `routes.database.PLAYLIST_V3` with the `*RequestV3` models (`REQUESTS_V3`), where it stays optional, until `/v3` is retired. The db pod moves its pin first; clients follow.

## [3.110.0] - 2027-01-01

### Changed

- Sharded db, client half (#1431): an HttpStoreBase takes the URL of one db pod or the URLs of a sharded db in shard order, and sends each call to the pod holding its guild (shard_of(guild_id, number of URLs)); a route naming no guild is asked of every shard when the store lists it in FAN_OUT (merge_unique for key lists) and refused otherwise. A db pod that is asked for another shard's guild answers in the envelope with wrong_shard, which the client raises as WrongDatabaseShard. GeneralConfig gains database_shard_id and database_shard_count (default 0 and 1), checked like the dispatcher's. pod_setup.database_http_urls reads database_http_urls or database_http_url.

## [3.109.0] - 2027-01-01

### Changed

- Add load_pod_config (enable_request_spans plus parse_and_validate_config, the first lines of every pod's main) to cli/_lib/pod_setup.py. Drop the re-export of require_redis_manager and build_redis_health_server from worker_pod (the pods import them from pod_setup). Correct the redis_health_server docstring, which still named the two deleted per-pod subclasses.

## [3.108.0] - 2027-01-01

### Changed

- Add shared pod setup helpers (require_redis_manager and build_redis_health_server move to cli/_lib/pod_setup.py beside enabled_health_server_config and server_bind), music_limits for the three limits several pods read, and drop the unused general.dispatch_gateway field (a config that still sets it loads). Correct the database_wire docstring: a 4xx is not retried.

## [3.107.0] - 2026-12-31

### Changed

- The playlist routes keyed by a row id (`get_playlist`, `delete_playlist`, `rename_playlist`, `mark_queued`, `get_playlist_size`, `list_items`, `add_items`, `delete_item`, `delete_item_by_index`, `record_history_item`) take an optional `guild_id`, on their request models and on `PlaylistStore`: a sharded db finds the shard by guild, which a row id cannot say. A store that is given one treats a row of another guild as not there. Nothing sends it yet (#1431).

## [3.106.0] - 2026-12-30

### Changed

- Shard support for the dispatcher, unused until configured: `discord_core.utils.sharding.shard_of` (Discord's `(guild_id >> 22) % count`), `RedisWorkQueue(shard_count=)` puts an item on its guild's shard whichever pod accepted it and reports the depth of every shard, and `general.dispatch_shard_count` (default 1; `dispatch_shard_id` must be below it) (#1431).

## [3.105.0] - 2026-12-30

### Changed

- Removed `RedisClaimMixin.take_payload`: every pod now pops with `pop_claimed` (#1609).

## [3.104.0] - 2026-12-29

### Changed

- Claims: `ClaimedPops.reap` queues a lapsed request again before it forgets the claim (a reaper killed between the two loses nothing), takes a per-claim reaping key so two pods do not both queue it, and hands a request it gives up on to an optional `drop` callback. `RedisClaimMixin` gains `pop_claimed` (`take_payload` stays until the pods switch to it), which claims the head of a guild queue while it is still queued and removes it after (no window with the request in neither place), and `reap_claims` takes an `on_drop` callback (#1609).

## [3.103.1] - 2026-12-29

### Changed

- Dispatcher: a take refuses a guild a worker already holds, so recover() putting a guild back in ready between another worker's pop and take no longer lets two workers serve one guild (#1630).

## [3.103.0] - 2026-12-29

### Changed

- Adds `RedisClaimMixin` (`discord_core.workers.redis_guild_queue`): `holding`, `reap_claims` and a claim-taking `take_payload` for the Redis guild-queue workers, so the downloader and search pods share one copy of the `ClaimedPops` wiring (#1609).

## [3.102.0] - 2026-12-29

### Changed

- Adds `ClaimedPops` (`discord_core.utils.claimed_pops`): a claim, heartbeat, ack and reaper over a Redis queue whose pop deletes the request, so a worker killed mid-item costs a repeat rather than the item, with a delivery cap. `YoutubeMusicSearchWorkerBase` gains `holding` and `reap_claims` (no-op by default) for the search pod to use (#1609).

## [3.101.0] - 2026-12-29

### Changed

- The dispatch queue records the item a worker has taken (`inflight:{shard}:{guild}`) until it is released, and `recover()` puts it back once the hold has lapsed, so a worker killed mid-item costs a repeat rather than the item. An item taken three times without finishing is dropped and logged. Delivery is now at-least-once across a hard kill (#1609, #1431).

## [3.100.0] - 2026-12-29

### Changed

- Drops the `seam_response_invalid` counter and the `seam`, `seam_prefix` and `seam_response_model` attribute names (#1254). It never fired in 30 days of prod. A body a peer sent that a client cannot parse still logs an ERROR naming the seam, prefix and model, and raises `SeamResponseInvalid`, which marks the span it escapes through.

## [3.99.0] - 2026-12-28

### Changed

- The dispatch queue fences its holds: each take of a guild's lane returns a token, refresh and release compare it, and the per-bundle execution lock is released only by its holder, so a worker whose hold lapsed cannot extend or delete the next holder's. Adds `tombstone`, `is_tombstoned`, `note_bundle_guild` and `take_bundle_guild` to `WorkQueue` (not abstract) so pods can share a removal and a bundle's guild through Redis (#1431).

## [3.98.0] - 2026-12-28

### Changed

- Retires the broker's `/v2`, and with it the five routes `/v3` dropped (#1254): `POST /requests/{uuid}/checkout`, `/release` and `/remove`, `POST /cache/cleanup` and `GET /cache/count`. The broker's workers check requests out and clean and count the cache in process, and nothing called them over HTTP. `HttpBrokerClient` and the `BrokerClient` protocol lose `checkout`, `release`, `remove`, `cache_cleanup` and `get_cache_count`, and the response models for the five routes go.

## [3.97.0] - 2026-12-28

### Changed

- The broker's API moves to `/v3`, which drops the checkout, release and remove request routes and the cache cleanup and count routes (nothing called them) and answers `/v2` beside it for one release. `HttpDispatchClient.update_mutable` no longer sets `dispatch.request_id` on the caller's current span: the id matched nothing on the dispatcher's side and was an undeclared per-request attribute on the broker's server spans (#1254).

## [3.96.0] - 2026-12-28

### Changed

- The db API's `/v2` is retired: the six `video_cache` catalog routes (`iterate_file`, `get_webpage_url_item`, `remove_video_cache`, `ready_remove`, `get_deletable_entries`, `get_cache_count`) and their request models, the `VideoCacheEntry` view and the matching `VideoCacheStore` Protocol methods are gone; `VideoCacheStore` is the four link calls (#1571).

## [3.95.0] - 2026-12-27

### Changed

- The db pod's API moves to `/v3`, which drops the six `video_cache` catalog routes (`iterate_file`, `get_webpage_url_item`, `remove_video_cache`, `ready_remove`, `get_deletable_entries`, `get_cache_count`): the broker finds a cached song by its manifest now. `/v2` still answers them beside `/v3` until it is retired (#1571).

## [3.94.0] - 2026-12-27

### Changed

- Added the database API's per-guild cache link routes under `video_cache` (`touch_link`, `evict_links`, `links_exist`, `remove_links`), their request models and the matching `VideoCacheStore` methods (#1571). They sit beside the existing catalog routes and change none of them.

## [3.93.0] - 2026-12-27

### Changed

- Retired the search pod's `/v3` (`RETIRED_MAJORS`) and removed the ytmusic submit route: the queue-worker group for the search pod has no `submit`, `QueueWorkerHttpServer` registers one only when its group has it, and `submit` moved to `HttpSubmittingQueueWorkerClient`, which the downloader's client extends (#1254).

## [3.92.0] - 2026-12-27

### Changed

- The search pod's API moves to `/v4`, which drops `POST /search/ytmusic` (nothing called it) and answers `/v3` beside it for one release (#1254).

## [3.91.0] - 2026-12-27

### Changed

- Retired the search pod's `/v2` (`RETIRED_MAJORS`) and removed `SPOTIFY` and `YOUTUBE`, the wire types only they used, and the catalog type, which moved to the search pod, the only one that uses it (#1254).

## [3.90.0] - 2026-12-27

### Changed

- The search pod's API moves to `/v3`, which drops `POST /search/spotify` and `/search/youtube` (nothing called them); `/v2` is retired with them (#1254).

## [3.89.0] - 2026-12-27

### Changed

- Removed the `/search/spotify` and `/search/youtube` routes from the media-search registry. Nothing called them: the search pod expands a Spotify or YouTube playlist in process from its `!play` input worker. The wire types only they used stay until the pods stop importing them (#1254).

## [3.88.1] - 2026-12-26

### Changed

- Remove the unused `queue_worker_*` MetricNaming members, now that no pod reads them (#1254).

## [3.88.0] - 2026-12-26

### Changed

- The shared queue poller no longer exports `queue_worker_depth`, `queue_worker_backoff_seconds` and `queue_worker_failures`: the pod's queue is on `queue_depth` and `queue_oldest_wait_seconds`, and the backoff window is logged when it opens and closes (#1254).

## [3.87.0] - 2026-12-24

### Changed

- `http.client.*` metrics no longer carry the peer's host (#1254). The requests instrumentation labels its duration histogram with `http.host` and `net.peer.name`, and the downloader reaches hundreds of distinct CDN hostnames (614 in a week), which was about 700 series on the downloader and search pods for a label no panel or alert reads. `setup_otlp` now registers a `View` that keeps only the method, status code, scheme and protocol labels. The host is still on the span.

## [3.86.0] - 2026-12-24

### Changed

- Removes the peer route check (#1254). `SeamContractCheck`, the `seam_contract_breach` gauge, the `GET /_contract/routes` endpoint every server served, `SeamContractConfig` and `GeneralConfig.seam_contract`, `start_seam_checks` and the `seam_contract=` argument of every `Http*Client` are gone. The check asked each peer which routes it served and raised a breach when a route this pod calls stayed missing for five minutes, which guarded against a pod pinned to an old image; the pin check (`ci._package_pins`) and the route drift tests catch that in CI now. `SEAM`, `ROUTES_CALLED` and the `seam_response_invalid` counter stay.

## [3.85.0] - 2026-12-24

### Changed

- A cancelled span ends ERROR with the description `cancelled` instead of UNSET (#1254). A cancellation is not an `Exception`, so `otel_span_wrapper`, `async_otel_span_wrapper` (and so `consumer_span`) and the server request spans left the span with no status; a pod rolling mid-scan produced the UNSET `markov.scan`, `markov.message_delete`, `prune_relations_before` and `retry_db_command` spans. A request whose handler raised on an unmatched route is ERROR with the exception recorded; it was UNSET. Instrumentation-library spans (SQLAlchemy, `s3_client`) are left as the library ends them.

## [3.84.0] - 2026-12-23

### Changed

- The pieces for `queue_oldest_wait_seconds` on every queue (#1254). `queue_depth.HeadAges` ages a FIFO queue that stores no queue time by watching its head: while the same item stays at the head it is waiting, and the age is how long the poller has seen it there (exact for a stopped consumer, short by at most what the head had waited when the pod started; no stored format changes). `QueueMetricsBase.oldest_wait_seconds()` is the hook a pod's queue-metrics class overrides, published beside the depth. `DownloadResultQueue.head()` (not abstract; the Redis queue returns its oldest result) and `PeekableQueue`, which `register_cog_queue` now returns, give the pollers something to watch. `redis_guild_queue.oldest_queued_age` reads the exact age of a guild queue whose score carries the queue time under the priority (the downloader's and the search pod's).

## [3.83.0] - 2026-12-23

### Changed

- Removed the `pod_ready_check` counter (#1254). Every pod's health server counted each probe by outcome and by probe, and its one consumer was the "Discord DB Unreachable" alert, on an `unavailable` series that had never held a sample. The kubelet counts its own probes and `kube_pod_status_ready` shows a pod that left its Service. Gone with it: `HealthServerBase.record_readiness`, `MetricNaming.POD_READY_CHECK` and `AttributeNaming.PROBE`. The health servers' `pod` argument and `POD_NAME` are now unused and stay until the pods stop passing them.

## [3.82.0] - 2026-12-23

### Changed

- A background loop can register as non-gating (#1254): `LOOP_HEALTH.register(..., gating=False)`, or `Worker(..., gating=False)` on the pod runner. It is judged like any loop (its status, the `worker_healthy` gauge and the probe payload report a stall truthfully), but `LoopHealthRegistry.is_healthy` and `stalled_names()`, which `/health` and `/ready` read, leave it out, so a job whose failure is its own alert cannot take the pod out of its Service or get it restarted. The default is unchanged: every existing loop gates.

## [3.81.0] - 2026-12-23

### Changed

- Dispatch queue depth (#1254). `WorkQueue.stats()` returns a `QueueStats`: the items waiting across every guild's queue (and the old shared queue until it is drained), the guilds a worker holds, and the age of the longest-waiting item. `RedisDispatchQueue` reads the age from the first 500 items of each guild's queue, recovering the priority from the score. The base method is not abstract (its default reports an empty queue), so the test fake the pods' tests share keeps working against the released core until a pod adopts this; the dispatcher pod publishes it as `queue_depth` in its own release.

## [3.80.0] - 2026-12-23

### Changed

- Dispatch queue: one queue per guild, served by one worker at a time (#1254). `RedisDispatchQueue` keeps a sorted-set lane per guild and a `ready` set of guilds with work and no worker; `dequeue` claims a guild, and `serving(payload)` holds it while the item runs (refreshed, and released however the item ends). `WorkQueue` gains `serving` and `recover` (puts back a guild a dead worker stranded, and moves what the old shared queue held into lanes). Pods adopt it in their own release.

## [3.79.0] - 2026-12-23

### Changed

- `consumer_span` takes `parent=`, a serialised span context to open the span as a child of, and `parent_context` builds the context for `async_otel_span_wrapper(context=...)`. `MediaRequest.trace_parent` carries a track's own trace root across pods, so a track's search, download and result can share one trace while the command stays a link (#1254).

## [3.78.1] - 2026-12-22

### Changed

- The YouTube Music search runs its blocking call with `asyncio.to_thread`, which hands the thread the caller's trace context, instead of `run_in_executor`, which does not. Its `youtube_music.search` span is now a child of the span that asked rather than the root of a trace of its own (#1254).

## [3.78.0] - 2026-12-22

### Changed

- A request that matched no route (a 404, or a 405 for a wrong method) now gets a SERVER span on every server that opts in to request spans, named `{METHOD} unmatched` with `http.route=unmatched`, so it is visible instead of being a request no span or metric saw. The name never carries the path, and a method outside the standard set is `OTHER`, so the set of names stays bounded. A 4xx leaves the span OK, as for a route that matched (#1254).
- A gateway intent carries the span that submitted it: `submit_intent` puts its span context in the intent's params (`SPAN_CONTEXT_PARAM`) and `claim_intents` moves it into the new `GatewayIntent.span_context`, so the gateway's span for the intent can link back. The broker stores params as they are and needs no change (#1254).
- Added `AttributeNaming.ORIGIN` and `ORIGIN_EXTERNAL`, for tagging a SERVER span that serves work from outside the pods, such as a Discord user's command (#1254).

## [3.77.0] - 2026-12-22

### Changed

- Added `consumer_span(name, queue, attributes, span_contexts)` in `discord_core.utils.otel`: the one way a worker opens the span for a claimed queue item. It is kind CONSUMER, carries a `queue` attribute and links every producer context it is given. The worker pods adopt it next (#1254).

## [3.76.0] - 2026-12-22

### Changed

- Removed `worker_pod_main_loop`: the downloader and search pods build their own `PodSpec` and call `run_pod`, like every other pod, so each declares its jobs as `Worker`s watched under their own names. `worker_pod` keeps the shared pieces (`require_redis_manager`, `require_broker_url`, `build_redis_health_server`, `drive_loop`, `stale_block_sweep`) (#1254).

## [3.75.0] - 2026-12-22

### Changed

- `run_pod` now watches every task it starts. A server that cannot bind its port, the health server, or an essential worker that raises out of its loop ends the pod the way SIGTERM does (drained and closed in order) and `run_pod` re-raises it so the process exits non-zero. Before, such a pod stayed RUNNING and NotReady with nothing to restart it, since liveness only pings Redis. `Worker(essential=False)` is for a one-shot job whose failure is only logged (#1254).
- The pod moves to RUNNING once every server (and the health server) is accepting requests, not when they were scheduled, so `pod_lifecycle_phase`, the log line and `/ready` agree. `HealthServerBase.is_serving` is new.
- `setup_observability(general_config, pod)` names the pod on the lifecycle from the top of its entrypoint, so startup work before `run_pod` reads as STARTING. The pod argument is optional.
- New `discord_core.workers.poller.poll_until_stopped`, the one loop the metrics pollers share, which reports into `LoopHealth` so a poller that stops refreshing is a stalled worker. `QueueMetricsBase.run` takes an optional `health` and uses it (#1254).
- New `discord_core.cli._lib.worker_pod.stale_block_sweep(worker, pod_label)`, the start step that clears no-expiry guild blocks, so a pod building its own `PodSpec` takes it as `on_start` instead of through `worker_pod_main_loop` (#1254).

## [3.74.0] - 2026-12-22

### Changed

- `RedisPingHealthServer` liveness (`/health`) now asks Redis too, with the same 0.8s-bounded `PING` readiness already used, and a failing payload carries `redis: unavailable`. A pod that cannot reach the store it works from is not healthy, the same rule the db pod follows with its database; how long an outage is ridden out before a restart is now the kubelet's liveness threshold alone (on 2026-10-28 a six-minute outage restarted four pods under a 90 second threshold, so set it well past a reschedule). The commands pod, which holds a Redis connection, moves onto this server (#1254).

## [3.73.0] - 2026-12-22

### Changed

- A pod's readiness (`/ready`) now also requires every HTTP server the pod fronts to be bound and accepting (`HealthServerBase.track_servers`, called by `run_pod`; a failing payload names them under `servers_not_serving`). RUNNING is advanced as soon as the servers are scheduled, so this closes the window where a pod answered ready before its service port was bound, which is what the pods' TCP readiness probes used to guard. Liveness is unchanged.
- `pod_ready_check` gains a `probe` label (`liveness` or `readiness`). It used to count a `/health` check and a `/ready` check as one series, so a pod could look ready on a metric that was only counting liveness (#1254).

## [3.72.0] - 2026-12-22

### Changed

- Retired the `dispatch_request` counter (`MetricNaming.DISPATCH_REQUEST` and the dispatch client's outcome counting). Every call the dispatch client makes is one route-named CLIENT span now, and its status is the outcome; spanmetrics counts them by route and `span_kind`. A dropped send (breaker open) and a failed one are still logged at error. Pods that still document the metric in their manifest only get a warning until the manifest is updated (#1254).
- Removed `bot_lifecycle`, `handle_shutdown_signals` and `ShutdownState` from `cli/_lib/gateway.py`: the dispatcher and gateway pods run on `run_pod`, so nothing calls them. `build_bot`, `unload_cogs` and `register_on_ready` stay.

## [3.71.0] - 2026-12-21

### Changed

- `run_pod` takes `contexts` (async context managers entered after Redis and left after the closers, for a discord.py `Bot`) and `advance_running` (False for a pod that is not ready until something else says so). This is what lets the gateway and dispatcher pods run on the shared runner (#1254).
- `HttpDispatchClient` makes its calls through `_call_route` like the other clients, so retries, the route-named span and idle marking are the shared ones; `_call_route` / `_http` take `want_status` for a caller that tells answers apart by status. The result poll marks a 202 "not yet" as idle.
- The dispatch client tracks its fire-and-forget sends and fetches, and `close()` waits (up to 10s) for the ones in flight before closing its session, so a message accepted from a caller is not lost to a shutdown. `stop()`, which did nothing, is removed.

## [3.70.0] - 2026-12-21

### Changed

- The `api_requests` counter is retired: every request is already a span, and the collector's span metrics (`traces_span_metrics_calls`, with `api_version` and `http.route`) count them at both ends. `api_side`, `utils.api_requests` and the client's `called` count are gone (#1254).
- The playback pollers are traced again: the heartbeat, queue-watch poll, empty-queue claim and gateway-intent claim each open the call's one CLIENT span, and a tick that found nothing (a 204, a claim miss, a live heartbeat) marks it idle (`mark_idle_poll`) so the collector keeps it out of Tempo. `monitoring.tracing.trace_playback_loops` and `HttpBrokerClient(trace_playback_loops=)` are accepted and ignored; the pods drop them next.
- `async_retry_broker_command` takes `patient` (default True) instead of `traced`: a poller passes `patient=False` to keep the short connection retry, and every call has a span. `unsampled_context` and the clients' `traced=` parameter are removed.
- With request spans on, `op_span` yields a non-recording span rather than the caller's own, so an operation that stamps its `as span` (the queue-worker client's `queue.submit_rejection`) no longer writes to the caller's span.
- A handler that marks its request span ERROR and returns a body keeps it ERROR; the request span only fills in OK when nobody else set a status.
- The `pod_lifecycle_drain_seconds` gauge is retired: `pod_lifecycle_phase` already says when a pod is draining, and the drain's length is the time the series spends at 2 or 3. The `discord-pod-drain-near-grace` alert and the Discord Health drain panel in docker-apps read it and need repointing.

## [3.69.0] - 2026-12-21

### Changed

- Adds an opt-in single CLIENT span per HTTP call, the client half of `TRACE_REQUESTS`. `enable_request_spans()` (or `HttpClientMixin.TRACE_REQUESTS = True`) makes the retry wrapper's span the call's one CLIENT span, named `{METHOD} {route template}` with `http.route`, `http.request.method`, `api_version` and `http.status_code`; the traceparent is injected inside it, so the server's span is its child. Client operations now open their span through `op_span(name, attributes)`, which opens nothing when the flag is on and hands its attributes (guild, request uuid) to the call's span. `async_retry_broker_command` takes `span_name`. Off by default: nothing changes until a pod enables it. See #1254.

## [3.68.0] - 2026-12-21

### Changed

- Adds `AiohttpServerBase.handler_span(name, ctx, attributes)` for handlers core shares between pods: the handler's own SERVER span until the server sets `TRACE_REQUESTS`, then the request's span with the attributes added and no second span. `QueueWorkerHttpServer`'s submit, clear and block handlers use it, so the downloader and search pods can opt in. No change for a server that has not. See #1254.

## [3.67.0] - 2026-12-21

### Changed

- Adds an opt-in single SERVER span per HTTP request: set `TRACE_REQUESTS = True` on an `AiohttpServerBase` subclass and the base opens one span per request, named `{METHOD} {route template}`, with `http.route`, `http.request.method`, `api_version` and `http.status_code`, so span counts are request counts. Off by default; a pod turns it on when it removes its handlers' own SERVER spans. Adds `mark_idle_poll()` for polls that found nothing (the collector drops those from Tempo after `spanmetrics` counts them). See #1254.

## [3.66.0] - 2026-12-20

### Changed

- Removes what 3.65.0 kept for one release while the pods moved: the `publish_worker_health` arguments, `Worker.description`, `loop_heartbeat_observations`, `AiohttpServerBase.heartbeat_observations` and `server_description`, and the `HEARTBEAT_JOB` fallback on `QueueWorkerHttpServer` (set `SERVER_NAME`). Also removes `MetricNaming.RESULT_QUEUE_DEPTH`, which `queue_depth` replaced. See #1254.

## [3.65.0] - 2026-12-20

### Changed

- Removes the `heartbeat` gauge, which `worker_healthy{worker}` and `server_up{server}` replaced. Breaking for pods, which move with the next pin: `MetricNaming.HEARTBEAT` is gone, and `publish_worker_health` arguments, `Worker.description`, `loop_heartbeat_observations`, `AiohttpServerBase.heartbeat_observations`/`server_description` and `HEARTBEAT_JOB` are deprecated and ignored, kept for one release while the pods stop using them. `QueueWorkerHttpServer` subclasses should set `SERVER_NAME`. The `server_up` description now names the server, so two servers in one process are not merged into the first. See #1254.

## [3.64.0] - 2026-12-20

### Changed

- Adds the `queue_depth{queue, state}` and `queue_oldest_wait_seconds{queue}` gauges and `publish_queue_depth(queue, states, oldest_wait_seconds=None)` in `discord_core.utils.queue_depth`, one family for every queue a pod holds work in (`state` is `waiting` or `held`). Two instruments for the whole process whose callbacks walk the registered queues, so a second queue is not dropped as a duplicate of the first. `QueueMetricsBase` publishes its depth there when a subclass sets `QUEUE_NAME`. The existing per-queue gauges are untouched and keep emitting until the dashboards and alerts have moved. See #1254.

## [3.63.0] - 2026-12-20

### Changed

- Fixes `worker_healthy` publishing only the first worker to register in a process. It was created once per worker with an identical description, and the SDK treats a same-name, same-unit, same-description instrument as the one it already has and drops the new callback, so a pod with several workers (db, broker, dispatcher, gateway) reported one of them. It is now one gauge per process whose callback reports every registered worker; `heartbeat`, whose per-worker descriptions differ, was never affected. Adds `LoopHealthRegistry.names()`. See #1254.

## [3.62.0] - 2026-12-20

### Changed

- Adds `worker_healthy{worker}` and `server_up{server}`, which split what `heartbeat{background_job}` mixed: a background worker completing iterations, and an HTTP server accepting requests. `publish_worker_health(name, description)` publishes the legacy `heartbeat` and `worker_healthy` for one worker in one call (the pod runner uses it), and `AiohttpServerBase` publishes `server_up` next to its heartbeat when `SERVER_NAME` is set. `heartbeat` keeps emitting until the dashboards and alerts have moved, then it goes. `publish_worker_heartbeat` is removed from `pod_runner`; use `publish_worker_health`. See #1254.

## [3.61.0] - 2026-12-20

### Changed

- `Worker` in `run_pod` takes two more shapes, for the jobs a pod has that are not a loop the runner can watch. `watched=False` is for a gauge poller, or a job that registers its own loop health and gauge: the runner still starts it, passes it the stop event (and `None` for health) and drains it, but registers nothing. `stop` is for a job that owns its own tasks (a queue executor, a pair of loops): `start` returns nothing, and `stop` is awaited at the drain, beside the HTTP servers and the other workers, within the worker's `drain_seconds`; past that the pod logs it and moves on. `start` may now return `None`. This is what the broker, db, commands and dispatcher need to move onto `run_pod` without changing which series they publish. See #1254.

## [3.60.0] - 2026-12-19

### Changed

- Added `cli/_lib/pod_runner.py`: `run_pod(PodSpec(...))`, the one way a pod starts, drains and closes, with a `Worker` for each background job. DRAINING now means the same for every pod that uses it: every HTTP server refuses new requests and every worker stops taking items from its queue in one step (the workers' stop event is the pod's own and is set only after the servers are refusing, on every exit path), then the pod waits for each worker to finish the run it was on, within that worker's own drain budget, before it closes its clients and Redis. Each worker is registered with loop health and gets a `heartbeat` gauge by the runner, so a worker cannot be added unwatched. `worker_pod_main_loop` (the downloader and search pods) now runs on it with no change for them. `AiohttpServerBase` publishes the server-up gauge itself when a subclass sets `SERVER_NAME`, so every pod's HTTP server can report it the same way; `QueueWorkerHttpServer` keeps publishing under its `HEARTBEAT_JOB`. Added `PodName`, the name each pod goes by on `pod_lifecycle_phase` and `pod_ready_check`, spelled as its OTLP service name without the `discord-` prefix. See #1254.

## [3.59.2] - 2026-12-19

### Changed

- Bumped opentelemetry-sdk to v1.46.2

## [3.59.1] - 2026-12-19

### Changed

- Excluded the OTLP exporter's own `urllib3` and `opentelemetry` log records from the root OTLP log handler, so export logging cannot feed back into the export queue and stall flush or shutdown. (#1466)

## [3.59.0] - 2026-12-18

### Changed

- Export `pod_lifecycle_drain_seconds{pod}`: the time a pod has spent draining, from DRAINING until STOPPED (the time so far while it is still draining, then held at the whole drain). It is the number to compare with `terminationGracePeriodSeconds`, so a drain nearing the grace period shows before it is SIGKILLed. Timed with a monotonic clock. A pod only exports it once it pins this core and has begun the lifecycle. Also corrects the lifecycle docstring (the phase gauge is 0-4) and a search-backoff test bound that could fail on a draw near the bottom of the jitter range. See #1349.

## [3.58.0] - 2026-12-17

### Changed

- `bot_lifecycle` takes an optional `pod` and, when given, puts the process on the pod lifecycle under that name: STARTING at entry, DRAINING from the moment a shutdown signal lands (also on a KeyboardInterrupt), and STOPPED after `on_shutdown`. RUNNING is the caller's (the gateway when the bot is ready, the dispatcher once it has logged in) and so is CLOSING, which a pod declares from `on_shutdown` if it has a stage between stopping its jobs and closing its clients. A pod that ends without a shutdown, a crash, is left at its last phase. Added `PodLifecycle.begun`. Without `pod` nothing changes, so pods still on an earlier core are unaffected. See #1349.

## [3.57.0] - 2026-12-17

### Changed

- Loop health now reads the pod lifecycle: once the pod reaches `DRAINING`, every registered loop (and any registered later) has status `stopped` instead of aging into `stalled`, whatever its last iteration was. Both consumers read that one status, so `/health` and the `heartbeat` gauge can no longer disagree through a drain longer than the staleness window; before, only the probe was exempt. A driver finishing its last item can no longer re-arm a stopped loop either. The health server's own drain special case is gone, and the health payload shows `stopped` for the loops of a draining pod. A pod that has not adopted the lifecycle is unchanged; it keeps using `LOOP_HEALTH.mark_stopped` until it does. See #1349.

## [3.56.0] - 2026-12-17

### Changed

- Added `discord_core.utils.pod_lifecycle`: one process-wide lifecycle for a pod, `STARTING -> RUNNING -> DRAINING -> CLOSING -> STOPPED`, that only moves forward. A pod opts in with `POD_LIFECYCLE.begin(pod)`; the phase is exported as the `pod_lifecycle_phase` gauge (label `pod`) so a pod killed mid-drain leaves a last value below 4. The health server reads it: `/ready` is 503 unless the pod is `RUNNING`, and from `DRAINING` on no loop counts as stalled, so a long drain cannot fail the pod's own liveness probe (this replaces `LOOP_HEALTH.mark_stopped` as pods move onto it). A pod that never calls `begin` answers exactly as before. `worker_pod_main_loop` (downloader, search) is the first adopter and no longer marks its loop stopped by hand; pods pick this up when their pinned core tag is bumped. See #1349.

## [3.55.0] - 2026-12-17

### Changed

- Added `discord_core.workers.drain.drain_tasks`, the shutdown rule every pod follows (wait up to a budget for background tasks to finish what they hold, then cancel the rest with a WARNING and await them before anything closes), as a public helper that returns how many tasks it cancelled. `worker_pod_main_loop` now uses it instead of its private copy, so its drain log lines read `Main :: <pod> :: ...`. The broker and commands pods each carry their own copy; they drop them when their pin is bumped. See #1349.

## [3.54.0] - 2026-12-16

### Changed

- Added the `event_loop_lag_seconds` gauge: every pod now measures how late its asyncio event loop wakes a 0.5s sleeping task and exports the maximum since the last export, so a stall of a few hundred milliseconds shows up where `heartbeat` (minutes-wide staleness window) cannot. `run_loop` starts the monitor alongside the main coroutine and stops it when that coroutine ends; pods pick it up when their pinned core tag is bumped. See #1332.

## [3.53.1] - 2026-12-16

### Changed

- Fixed Redis `TimeoutError` in `WakeSignal.wait`. redis-py's default socket timeout is 5s, so a 5s BLPOP wait was failed by the client before the server answered. That errored the downloader's worker loop and silently killed the broker's result and history workers. The Redis client now sets an explicit 30s `socket_timeout`, a wait is held a margin under the client's socket timeout, and a Redis error during a wait is logged and ends the wait so the caller carries on to the queue.

## [3.53.0] - 2026-12-16

### Changed

- Added `WakeSignal.notify_quietly`: leaves the tokens, or logs a warning and returns False on a Redis error, for a submit that has already stored its work and must not fail over a wake hint. The search, downloader and broker pods each carried their own copy of this (#1355).

## [3.52.0] - 2026-12-16

### Changed

- Added `WakeSignal` (`discord_core.workers.wake_signal`): a capped Redis token list that submitters `notify()` and idle workers `wait()` on, so a worker can block until work is ready instead of sleeping and polling an empty queue (#1355). Nothing uses it yet.

## [3.51.0] - 2026-12-15

### Changed

- Dropped `get_nowait` from `DownloadResultQueue` and `RedisDownloadResultQueue`: the broker's download-result worker claims from the list, so the destructive pop has no caller.

## [3.50.1] - 2026-12-15

### Changed

- Bumped redis to v8.2.1

## [3.50.0] - 2026-12-15

### Changed

- Retires `/v1` of the broker, downloader and search APIs (`RETIRED_MAJORS`): removes the broker's `GET /results/next`, `POST /search-results` and `GET /search-results/next`, the downloader's `GET /downloads/status` and the search pod's `GET /search/ytmusic/status` (`RESULT_POLL_V1_ONLY`, `QueueWorkerRoutes.status_v1_only`), with `SearchResultQueue`, `RedisSearchResultQueue`, `SearchResolution`, `RegisterSearchResultResponse` and `StatusSnapshotResponse`. `OLDER_MAJORS` is empty (#1396).

## [3.49.0] - 2026-12-14

### Changed

- Broker, downloader and search APIs are on their second major (`/v2`), with `/v1` still answered beside it until no client calls it. v2 drops the routes nothing calls any more (#1396): the broker's `GET /results/next`, `POST /search-results` and `GET /search-results/next` (now `RESULT_POLL_V1_ONLY`), the downloader's `GET /downloads/status` and the search pod's `GET /search/ytmusic/status` (`QueueWorkerRoutes.status` becomes `status_v1_only`). `HttpBrokerClient.ROUTES_CALLED` is the whole broker registry again.

## [3.48.0] - 2026-12-14

### Changed

- Drops `next_result` from `HttpBrokerClient` and the `BrokerClient` protocol, and `GET /results/next` from `HttpBrokerClient.ROUTES_CALLED`: the broker hands finished downloads on itself now (#1396), so no pod reads results back. The broker still serves the route for pods on an older core.

## [3.47.1] - 2026-12-14

### Changed

- `HttpBrokerClient.ROUTES_CALLED` no longer lists the two search-result routes it stopped calling in 3.47.0, so the peer route check does not demand them of the broker (#1396).

## [3.47.0] - 2026-12-14

### Changed

- Remove what nothing calls any more now that the commands pod has stopped consuming the broker's search results and asking the downloader how busy it is (#1396). `HttpQueueWorkerClient` loses its 1Hz status poller (`start()`, `stop()`, the cached `queue_size` / `failure_summary` / `backoff_seconds_remaining` reads and the `trace_status_poll` argument), and `monitoring.tracing.trace_queue_worker_status_poll` is dropped from `MonitoringTracingConfig`; a config that still sets it is ignored. `HttpBrokerClient` and the `BrokerClient` protocol lose `register_search_result` and `next_search_result`. The broker still serves `GET /search-results/next` and `POST /search-results` and `GET <prefix>/status`, so a pod on an older core keeps working; those routes go with a later API major.

## [3.46.0] - 2026-12-13

### Changed

- Retire the database API's `/v1` (`RETIRED_MAJORS`, `OLDER_MAJORS` empty): removes `MARKOV_V1_ONLY` and the `SaveMessagesRequest` and `PruneRelationsRequest` models, which nothing calls now that every client is on `/v2` (#1358).

## [3.45.0] - 2026-12-13

### Changed

- The database API moves to `/v2` (db pod `API_MAJOR` 2, `/v1` listed in `OLDER_MAJORS`): the four markov routes only the markov loop called, `list_channels`, `reset_channel`, `save_messages` and `prune_relations_before`, are not routes of `/v2` (`MARKOV` goes from 9 routes to 5). They are declared in `MARKOV_V1_ONLY` and answered at `/v1` until it is retired; their request models stay until then. Every other route is answered at both majors through one handler. Roll the db pod out first, then the pods that call it (#1358).

## [3.44.4] - 2026-12-12

### Changed

- Satisfy pylint 4.2.0 return checks on Python 3.15 (useless-return, inconsistent-return-statements).

## [3.44.3] - 2026-12-12

### Changed

- Sets `max_connections` on the Redis pool explicitly (default 100, `RedisManager(max_connections=...)`) instead of inheriting it from redis-py (#1378). Reaches the pods when their `discord-core` pin is bumped.

## [3.44.2] - 2026-12-11

### Changed

- Moves the media-search Protocol and the YouTube prefix constants into the search pod, the only image that still reaches them now that the commands pod hands `!play` inputs to it instead of expanding them (#1356).

## [3.44.1] - 2026-12-11

### Changed

- Dropped the temporary pylint duplicate-code disables from the HTTP queue-worker and download clients and their test; the commands pod no longer holds a copy (#1356).

## [3.44.0] - 2026-12-11

### Changed

- Added `discord_core.clients.http_queue_worker_client` and `http_download_client`: the HTTP client for the downloader pod, so the search pod can submit downloads too. They are the commands pod's copies, to be removed there when it pins this release (#1356).

## [3.43.1] - 2026-12-10

### Changed

- Dropped the temporary pylint duplicate-code disables from the track queuer and player queue modules and their tests; the commands pod no longer holds a copy (#1356).

## [3.43.0] - 2026-12-10

### Changed

- Added `discord_core.utils.track_queuer` and `discord_core.utils.player_queue`: queueing a downloaded track on a guild's play queue and serving a request from the cache, for any pod without a player. They are the commands pod's copies, to be removed there when it pins this release, so the search pod can share them (#1356).

## [3.42.0] - 2026-12-09

### Changed

- Wire contract for handing a `!play` input to the search pod (#1356): the `POST /search/input` route with `SearchInputRequest`/`SearchInputResponse`, the broker's `SET_BUNDLE_TOTAL`, `STOP_BUNDLE` and `FAIL_BUNDLE_INPUT` bundle routes, an optional caller-chosen `uuid` on `create_bundle`, and the matching `HttpBrokerClient`/`BrokerClient` methods. Nothing serves or calls them yet; the pods adopt them once they pin this release.

## [3.41.0] - 2026-12-08

### Changed

- Worker pods now let their consumer tasks finish before exiting. `worker_pod_main_loop` scheduled the driver tasks fire-and-forget, so on SIGTERM it only waited for in-flight HTTP requests and then closed the broker client and Redis while a driver could still be mid-download; `asyncio.run` then cancelled it. A popped request lives in no Redis key, so the item was lost and the requester's message stayed on "Downloading" until it expired (seen when a rollout landed during a download round, #1038). The loop now keeps the task handles and, after the shutdown event, waits up to `task_drain_seconds` (default 30) for them to wind down, concurrently with the HTTP drain and before the broker client and Redis are closed, since a finishing item reports through them. Tasks still running after the budget are cancelled with a WARNING naming how many. The downloader's own budget setting follows once its `discord_core` pin picks this up. The cancelled tasks are awaited before the broker client and Redis close, so a driver that puts its item back on `CancelledError` (the downloader and search pods do) can still reach Redis.

## [3.40.4] - 2026-12-08

### Changed

- Fixed `Setting attribute on ended span.` warnings every 5s from untraced HTTP calls (e.g. the gateway's claim-next-track poller): `api_version` is now stamped on the span only when the call is traced, instead of on whatever ambient span the calling task inherited.

## [3.40.3] - 2026-12-07

### Changed

- Bumped opentelemetry-sdk to v1.46.1

## [3.40.2] - 2026-12-06

### Changed

- Removed `utils/integrations/s3.py`: the S3 client is now the separate [s3-client](https://github.com/tnoff/s3-client) package, which the gateway, broker and downloader depend on directly. Nothing in the core imported it.

## [3.40.1] - 2026-12-06

### Changed

- Correct the stale retry-budget comments on `max_retries` / `retry_max`; no behavior change (#1327).

## [3.40.0] - 2026-12-03

### Changed

- A pod can now serve more than one API major at once (#1297). `routes.versions.OLDER_MAJORS` lists the majors below a pod's current `API_MAJOR` that it still answers (empty: no pod has one yet), `served_majors(pod)` and `older_templates(pod, template)` read it, and `AiohttpServerBase.register_seam_routes` registers each current-major route under every older major too, with the same handler and counted under the older major's `api_version`. A route whose shape changed is declared a second time as its own `Route` at the older major; that explicit route is registered as itself instead of the alias. Nothing changes for any pod today.

## [3.39.0] - 2026-12-03

### Changed

- Added `routes.versions.RETIRED_MAJORS`, the API majors each pod has stopped serving (#1297). It is empty. `ci/_openapi_compat.py` fails a pull request that breaks a pod's API under a major it still serves, and reads this table to allow the removal of a major that has been retired.

## [3.38.1] - 2026-12-02

### Changed

- Bumped opentelemetry-sdk to v1.45.3

## [3.38.0] - 2026-12-02

### Changed

- The unversioned spelling of every pod's routes is gone (#1297): `LEGACY_UNVERSIONED` is empty, so each server answers only its `/v1/` paths. Clients had moved to `/v1` in 3.37.0, and the servers were rolled out first, so nothing should still call the old paths. A request to one now returns 404. The dual-registration code in `register_seam_routes` stays, for the next time a pod moves to a new major.

## [3.37.0] - 2026-12-01

### Changed

- Every pod's routes now sit under `/v1/` (#1297): the broker's (`/v1/requests/{uuid}`, `/v1/bundles`, ...), the commands pod's, the database's (`/v1/database/<store>/<route>`), the dispatcher's, the media-search routes and the two queue-worker prefixes (`/v1/downloads`, `/v1/search/ytmusic`). Clients call the `/v1` paths. Each server also still answers the old unversioned spelling of every route, one handler for both, so a client on the previous release keeps working while the servers are rolled out first. That ends in core 3.38.0, when `LEGACY_UNVERSIONED` is emptied and the unversioned paths go; a test fails the build at that version if they are still there. The route-contract endpoint and the health endpoints are not versioned. The `path` and `seam_prefix` metric labels now carry the `/v1/...` spelling. Roll the servers out before the clients.

## [3.36.0] - 2026-12-01

### Changed

- Pod-to-pod requests are now counted and labelled by API version (#1297). A new counter, `api_requests`, is incremented by every server for each request it handles (`api_side=served`) and by every client for each call it builds a URL for (`api_side=called`), labelled with the route template (`path`) and `api_version`: `v1`, or `unversioned` for a path with no prefix. The SERVER span a handler opens, and the CLIENT span of a `_call_route` call, carry the same `api_version` attribute. `routes.route` gains `template_version`, and `routes.versions` gains `label`. Nothing is versioned yet, so every request is `unversioned` until the pods move; the legacy-path count is what shows when a path is safe to retire.

## [3.35.0] - 2026-11-30

### Changed

- Added `discord_core.routes.versions`, the API major of each serving pod, and the plumbing for moving the pods' routes under `/v<major>/` (#1297). Nothing is versioned yet: `PENDING_VERSIONING` lists every pod, so no served path changes. `AiohttpServerBase.register_seam_routes` now also registers the unversioned spelling of each route for a pod listed in `LEGACY_UNVERSIONED`, so a server can answer `/v1/requests/{uuid}` and `/requests/{uuid}` with one handler while clients move.

## [3.34.0] - 2026-11-29

### Changed

- The commands client moved to the gateway, the only pod that uses it. `clients/http_commands_client.py` and `interfaces/commands_client.py` (`HttpCommandsClient`, `CommandsClient`, `CommandsUnavailable`) are removed from core; the gateway now owns them under `discord_gateway.clients` and `discord_gateway.interfaces`. The routes and the request and response types they use stay in core, since the commands pod serves them. A pod pinned to an earlier core release still has the old modules until its pin moves.

## [3.33.1] - 2026-11-28

### Changed

- The memory, GC-census and process-metrics profiler threads now wake as soon as `stop()` is called. They slept the whole sampling interval between samples, so stopping one waited out the interval or the 5s join timeout, up to 5s per profiler on shutdown.

## [3.33.0] - 2026-11-28

### Changed

- The database seam's request bodies are now core types (`types/database_requests.py`), one model for each shape the 33 routes take, with a map from every route to its model. Nothing reads them yet; the db pod and the store clients adopt them in their own releases.

## [3.32.0] - 2026-11-28

### Changed

- Add the queue-worker request bodies (`SubmitRequestBody`, `ClearRequestBody`, `BlockRequestBody`) in `discord_core.types.queue_worker_requests`, and have `QueueWorkerHttpServer` read them instead of hand-parsing each body, so the client and the server share one definition of what the three routes accept. A `preserve_playlist_adds` that is not a bool is now refused with a 422 instead of being read as true. Also corrects test paths named in comments.

## [3.31.0] - 2026-11-27

### Changed

- Add the media-search request bodies (`SpotifySourceRequest`, `YoutubeSourceRequest`) to `discord_core.types.media_search`, so the client and the server share one definition of what the two routes accept.

## [3.30.0] - 2026-11-26

### Changed

- Removed the synchronous `get_file`, `list_objects` and `delete_file` from `utils/integrations/s3.py`, and their helper `_verify_and_write`. No pod called them: the broker and gateway use the asyncio calls (`get_file_async`, `list_objects_async`, `delete_file_async`), and the downloader only uploads. `upload_file` (sync, for the downloader's worker thread) and `s3_request` stay. A caller of a removed function moves to its `_async` form.

## [3.29.0] - 2026-11-26

### Changed

- The empty-queue claim poll is no longer traced by default under `monitoring.tracing.trace_playback_loops`. A guild with nothing queued asks the broker for a track once a second, and each miss added a client, retry and broker span to one long-lived trace (~950 in a night). A miss now records nothing and sends an unsampled `traceparent`; a hit still records a `broker.claim_next_track` client span, without the broker-side child. Turn the toggle on to restore the whole call.

## [3.28.0] - 2026-11-26

### Changed

- Stream the synchronous `upload_file` too, which the downloader uses. It hashes the file in chunks, then hands `requests` the open file, so the upload goes out from disk with a Content-Length instead of the whole file being read into memory first; a retry rewinds the file. `s3_request` takes an open file as `body` together with its `payload_hash`. The synchronous `get_file` is unchanged: no pod calls it.

## [3.27.0] - 2026-11-26

### Changed

- Stream objects in the asyncio S3 calls. `upload_file_async` hashes the file in chunks, then sends it from disk a chunk at a time with a Content-Length; `get_file_async` writes the response to a temporary file beside the destination as it arrives, checks the ETag and key digest on the way, and moves it into place only when it passes, so a failed or cut-short download leaves nothing behind. A song no longer sits whole in memory, and a retry restarts the stream. The synchronous calls are unchanged.

## [3.26.0] - 2026-11-25

### Changed

- Added `monitoring.tracing.trace_playback_loops` (default `false`). The per-track heartbeat and queue-watch poll run every few seconds for as long as a track plays, inside the long-lived gateway-intent span, so one listening session put ~3500 heartbeat spans into a single trace and pushed it past Tempo's `max_bytes_per_trace` (the "Tempo Discarding Spans" alert, `reason=trace_too_large`). `HttpBrokerClient` now takes `trace_playback_loops` and, while it is off, starts no client or retry span for those two calls and sends an unsampled `traceparent`, so the broker drops its server-side span as well. Set it to `true` to get the per-beat record back while debugging. `_trace_headers` takes a `traced` argument for the same purpose, which also means a `traced=False` call no longer lets the peer join the caller's trace. New helper `unsampled_context` in `utils/otel.py`.

## [3.25.0] - 2026-11-25

### Changed

- Added asyncio forms of the S3 calls: `upload_file_async`, `get_file_async`, `list_objects_async`, `delete_file_async` and `s3_request_async` in `utils/integrations/s3.py`. They send the same signed requests with aiohttp (already a dependency) and retry as the synchronous ones do, so a call on the event loop no longer needs `asyncio.to_thread`, and cancelling the task abandons the request at once. The signing, digest checks and parsing are shared with the synchronous functions, which are unchanged. Objects are still held whole in memory; local files are read and written in a worker thread.

## [3.24.1] - 2026-11-25

### Changed

- Added a `notify` flag to retry lifecycle updates and an `understood` flag to `DownloadStatus`, so recognised transient download errors can retry without a UI note. `Did not get any data blocks` is now a known transient error.

## [3.24.0] - 2026-11-24

### Changed

- Replaced boto3 with a small S3 client of our own: `utils/integrations/s3.py` now signs its requests with AWS Signature Version 4 and sends them with `requests`, and boto3 is no longer a dependency. The public functions (`upload_file`, `get_file`, `list_objects`, `delete_file`), the exceptions and the digest helpers are unchanged. It reads the same `AWS_*` environment variables (keys, `AWS_SESSION_TOKEN`, `AWS_REGION`/`AWS_DEFAULT_REGION`, `AWS_ENDPOINT_URL_S3`/`AWS_ENDPOINT_URL`), always uses path-style addressing, and retries connection errors, 429 and 5xx. Timeouts and retries can be tuned with `S3_CONNECT_TIMEOUT`, `S3_READ_TIMEOUT`, `AWS_MAX_ATTEMPTS` and `S3_RETRY_BACKOFF`. Credentials come from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`, else from the shared credentials file (`AWS_SHARED_CREDENTIALS_FILE`, `AWS_PROFILE`), which is how the deployed pods supply them. There is no instance-role lookup, and `~/.aws/config` is not read.

## [3.23.9] - 2026-11-24

### Changed

- Bumped redis to v8.2.0

## [3.23.8] - 2026-11-24

### Changed

- fix(deps): update cloud sdks

## [3.23.7] - 2026-11-24

### Changed

- Bumped pydantic to v2.14.4

## [3.23.6] - 2026-11-20

### Changed

- Added tests for FailureQueue, MemoryProfiler's not-tracing and error paths, config validation failures, and broker checkout's legacy miss shape

## [3.23.5] - 2026-11-16

### Changed

- Bumped boto3 to v1.43.126

## [3.23.4] - 2026-11-10

### Changed

- Bumped boto3 to v1.43.123

## [3.23.3] - 2026-11-10

### Changed

- Bumped click to v8.5.1

## [3.23.2] - 2026-11-09

### Changed

- Bumped pydantic to v2.14.3

## [3.23.1] - 2026-11-06

### Changed

- The report-corrupt route joins the broker seam registry (and so `HttpBrokerClient.ROUTES_CALLED`, which the gateway's peer route check reads), `BrokerClient` declares `report_corrupt_cache_object`, and `VideoCacheStore.remove_video_cache` takes `base_paths`.

## [3.23.0] - 2026-11-06

### Changed

- Added the contract for reporting a corrupt cached object: `ObjectDigestMismatch` (a subclass of `ObjectStorageException`, raised by `get_file` when the bytes do not match the digest in the key), the `POST /cache/report-corrupt` route in `routes/cache_corrupt.py`, `ReportCorruptCacheObjectResponse`, and `HttpBrokerClient.report_corrupt_cache_object`. The route is not in the broker seam registry yet: the broker serves it, and the registry and `ROUTES_CALLED` take it in, with the change that moves the pods onto this release.

## [3.22.4] - 2026-11-05

### Changed

- A fragmented download that lost a fragment ("fragment N not found, unable to continue") is now a recognised transient failure, so it no longer shows up as an unclassified error. The `VideoCacheStore.ready_remove` protocol now declares the `evict_all` parameter the db pod already accepts.

## [3.22.3] - 2026-11-05

### Changed

- Corrected a comment on RETRY_BACKOFF_SECONDS_MINIMUM that named the gateway's music config as its user.

## [3.22.2] - 2026-11-04

### Changed

- Moved the test code that several test modules each carried a copy of into shared helpers, so the tests no longer need the `duplicate-code` pylint suppression.

## [3.22.1] - 2026-11-03

### Changed

- Removed the stale `duplicate-code` pylint suppression on the loop runner and the suppressions pylint reports as useless.

## [3.22.0] - 2026-11-03

### Changed

- An object key can now name its content: `key_with_digest` embeds a SHA-256 digest (`queue/a.sha256-<digest>.pcm`), `file_digest` and `content_digest` compute it, and `key_digest` reads it back. `upload_file` refuses a file that does not match the digest in its key, and `get_file` raises `ObjectStorageException` instead of writing bytes that do not match. Keys without a digest, which is every key today, behave as before. Nothing produces digest keys yet: the downloader does so after its core pin moves to this release.

## [3.21.3] - 2026-11-03

### Changed

- Bumped boto3 to v1.43.119

## [3.21.2] - 2026-11-02

### Changed

- Bumped pydantic to v2.14.2

## [3.21.1] - 2026-11-02

### Changed

- Bumped opentelemetry-sdk to v1.45.2

## [3.21.0] - 2026-11-01

### Changed

- `load_cogs` moves out of `cli/_lib/gateway.py` into the gateway, the only image that loads cogs. Removal only, so no pin bump is needed.

## [3.20.0] - 2026-11-01

### Changed

- `clients/http_playlist_store` moved to `discord_commands/clients/` (#1030): since the gateway dropped its database client the commands pod is the only image that reaches it. Nothing outside the commands pod imports it, so no pod needs a pin bump; the playlist db routes and the `PlaylistStore` Protocol stay here.

## [3.19.1] - 2026-11-01

### Changed

- Docs only: `interfaces/player_gateway` says the commands pod implements the protocol over the broker, not that it would (#1030).

## [3.19.0] - 2026-11-01

### Changed

- `clients/http_markov_store` and `clients/http_guild_analytics_store` moved to `discord_commands/clients/` (#1030): since the markov loops left the gateway the commands pod is the only image that reaches them. Nothing outside the commands pod imports them, so no pod needs a pin bump; the db routes and the store Protocols stay here.

## [3.18.0] - 2026-10-31

### Changed

- The guild-roles routes are part of `dispatch.ALL` (#1030): the dispatcher has served them since #1166, so every dispatch client's peer route check now demands them of it. `routes/guild_roles` comes off `SHIPS_AHEAD_OF_CONSUMER`.

## [3.17.0] - 2026-10-30

### Changed

- Added the guild-roles contract (#1030): `routes/guild_roles.py` and `types/guild_roles.py`, the four dispatch fetches the commands pod will use for `role` (roles, one member, a role's members, add or remove a role). Declared ahead of the dispatcher that serves them, outside `dispatch.ALL`.

## [3.16.0] - 2026-10-30

### Changed

- `clients/http_download_client`, `http_media_search_client`, `http_queue_worker_client`, `http_youtube_music_search_client`, `search_client`, `types/playlist_add_result`, `utils/media_enqueuer` and `utils/playlist_view` moved to `discord_commands` (#1030): the commands pod is the only image that reaches them since the gateway dropped its downloader and search clients. Nothing outside the commands pod imported them; the routes, protocols and types the downloader and search pods serve stay here.

## [3.15.0] - 2026-10-29

### Changed

- `routes/commands.py` `ALL` now includes the guild-teardown route (`routes/guild_teardown.py`), so it is `HttpCommandsClient.ROUTES_CALLED` and the gateway's peer route check demands it of the commands pod, which has served it since #1160. Nothing is added to the wire. Any consumer must run against a commands pod from #1160 or later, or its route check reports the route missing.

## [3.14.1] - 2026-10-29

### Changed

- `RedisPingHealthServer` (the dispatcher, broker, downloader and search health endpoint) no longer pings Redis on `/health`. Liveness now fails only for a stalled background loop; the Redis `PING` moved to `/ready`, `/readyz` and `/readiness` and is bounded to 0.8 s. A Redis outage longer than roughly 60 to 90 seconds used to fail three liveness probes in a row and restart all four pods for a fault a restart cannot fix (on 2026-10-28 the search, downloader, dispatcher and broker pods were killed that way), and a ping against a Service with no ready endpoints hangs rather than refuses, so ignoring the result was not enough. A pod picks this up when its `discord_core` pin is bumped to this release.

## [3.14.0] - 2026-10-29

### Changed

- Add the guild-teardown contract (#1030, gateway cleanup): `routes/guild_teardown.py` (`POST /guilds/{guild_id}/teardown`), `GuildTeardownAccepted`, `CommandsClient.teardown_guild` and `HttpCommandsClient.teardown_guild`. The route is deliberately not in `routes/commands.py`'s `ALL` yet, so the gateway's peer route check does not demand it of a commands pod that predates it; it is folded in once the pod serves it. Nothing calls it yet.

## [3.13.0] - 2026-10-28

### Changed

- `playlist.queue` takes the rest of the line as `args` (#1030): `PlaylistQueueArgs` replaces `PlaylistIndexArgs` for it, so the commands pod can read `shuffle` and a count.

## [3.12.1] - 2026-10-28

### Changed

- `async_retry_broker_command` now retries a refused or reset connection (`ClientOSError`) with capped backoff for up to 60s instead of 3 times over about 7s, so a callee that is rolling (the db pod is `Recreate`) no longer drops the request. Untraced pollers and every other error keep the existing retry.

## [3.12.0] - 2026-10-27

### Changed

- The pieces of the music commands that the gateway and the commands pod both need now live in core (#1030, Phase 2), moved from `discord_gateway` rather than copied: the HTTP clients `HttpDownloadClient`, `HttpQueueWorkerClient`, `HttpMediaSearchClient`, `HttpYoutubeMusicSearchClient` (was `youtube_music_search_client.py`) and `HttpGuildAnalyticsStore`; `SearchClient` and `check_youtube_video`; the `PlayerGateway` Protocol with `PlayerStatus` and `EnsureResult` (`interfaces/player_gateway.py`); `PlaylistAddResult`; and `MediaEnqueuer` (`utils/media_enqueuer.py`). The broker half of queueing a downloaded track moves out of the gateway's `MusicResultsLoop` into `TrackQueuer` (same module; it needs only the broker, so a pod with no player of its own can use it), and `MediaEnqueuer` delegates to it. Its `on_queued` callback is now awaited, so it can be async.

## [3.11.0] - 2026-10-25

### Changed

- Add `HttpPlaylistStore` and `playlist_public_view` to core so the commands pod can serve the playlist commands that only touch the playlist store (the gateway keeps its own copies until it pins this release).

## [3.10.0] - 2026-10-25

### Changed

- Add `HttpMarkovStore` to core so the commands pod can build it (the gateway keeps its own copy until it pins this release), and give `markov.on` an argument, `channel_is_text_or_voice`, so the commands pod does not need a Discord fetch to validate the channel. Callers of `markov.on` must now send that argument.

## [3.9.1] - 2026-10-25

### Changed

- Bumped boto3 to v1.43.114

## [3.9.0] - 2026-10-23

### Changed

- `return_loop_runner` takes an optional `peer_unavailable` predicate, and `LoopHealth` gains `record_peer_unavailable()`. A matching failure (`is_peer_unavailable`: connection errors, timeouts, an open circuit breaker, 502/503/504) is logged as a warning and re-arms the staleness window, so a neighbour pod restarting for longer than `stale_after_seconds` no longer fails this process's `/health` and gets it restarted for an outage it cannot fix. It is not a success: `seconds_since_success` and the error count keep rising, and a loop failing for any other reason still goes stale. Opt-in; no existing caller changes.

## [3.8.0] - 2026-10-22

### Changed

- Fold the commands route into the peer route check (#1030, Phase 2): `HttpCommandsClient.ROUTES_CALLED` is now `routes/commands.py`'s `ALL`, so the gateway verifies the commands pod advertises `POST /commands/{command}`. The pod has served it since #1116; the gateway starts building the client in the change after this one.

## [3.7.0] - 2026-10-21

### Changed

- Add the commands contract to `discord_core` (#1030, Phase 2): how the gateway hands a parsed command to the commands pod. `routes/commands.py` declares `POST /commands/{command}`; `types/command_envelope.py` moves `CommandEnvelope` here from the gateway (with a wire body); `types/command_args.py` has an argument model per command and `COMMAND_ARGS`, the 36 commands the pod will serve; `types/command_wire.py` has the request and 202 response bodies and `parse_args`; `interfaces/commands_client.py` is the `CommandsClient` protocol and `CommandsUnavailable`; `clients/http_commands_client.py` forwards with one 3s attempt behind a circuit breaker and never retries, since commands are not idempotent. Like the intents contract it ships first: the route is in no registry or `ROUTES_CALLED` yet, because pods pin a released core.

## [3.6.1] - 2026-10-21

### Changed

- Bumped boto3 to v1.43.113

## [3.6.0] - 2026-10-20

### Changed

- Changed the supported Python floor to 3.13 (3.11 and 3.12 dropped): tox now runs py313-py315 with pylint and bandit on 3.15, and requires-python is >=3.13 (tox and Dockerfiles are repo-wide); renamed locals called `sentinel` in discord_core.clients.redis_client, which shadow the sentinel builtin new in Python 3.15

## [3.5.1] - 2026-10-19

### Changed

- Fold the gateway-intent routes into the broker seam (#1030, Phase 2): `routes/broker.py`'s `ALL` now includes `routes/gateway_intents.py`, so `HttpBrokerClient.ROUTES_CALLED` and the peer route check cover them. The broker has served them since #1098.

## [3.5.0] - 2026-10-19

### Changed

- Add the gateway-intent contract to `discord_core` (#1030, Phase 2): the broker-hosted way for another pod (the commands pod) to ask a gateway to do something only a gateway can, without a gateway API and without a pod-to-gateway call. `routes/gateway_intents.py` declares four routes (submit per guild, claim per gateway, complete and read the result per intent); `types/gateway_intents.py` has `IntentKind` (`join`, `stop`, `move_messages`, `wake`), `GatewayIntent` and `IntentResult`; `interfaces/gateway_intent_client.py` is the `GatewayIntentClient` protocol, which `BrokerClient` now includes; `clients/http_gateway_intents.py` is the HTTP mixin on `HttpBrokerClient`. The empty claim (204) mints no span and skips the retry wrapper, like `poll_guild_queue`. Like the guild-queue contract it ships first: the routes are not in the broker seam's registry or `ROUTES_CALLED` yet, because broker images pin a released core. The change that serves them, and bumps the pins, folds the registry in.

## [3.4.3] - 2026-10-12

### Changed

- Bumped opentelemetry-sdk to v1.45.1

## [3.4.2] - 2026-10-12

### Changed

- fix(deps): update cloud sdks

## [3.4.1] - 2026-10-12

### Changed

- Bumped pydantic to v2.14.1

## [3.4.0] - 2026-10-11

### Changed

- `PlaylistStore` and `GuildAnalyticsStore` no longer declare `record_history_item`, `get_playlist_size` and `record_play`: those moved to new `DbPlaylistStore` and `DbGuildAnalyticsStore` extensions, which are what the db pod serves. The gateway stopped recording plays when the queue moved to the broker (#1048), so its stores no longer need to carry them; the next gateway release can delete them. No route, wire or behaviour change.

## [3.3.0] - 2026-10-11

### Changed

- Remove `PlayerSession.queue` and its stale docstring. Nothing writes it since the queue moved to the broker (#1048); sessions already stored with a `queue` key still load, the key is ignored. Pods pinned to an earlier core keep working against this one in either direction.

## [3.2.1] - 2026-10-09

### Changed

- Rename the InMemory*Client test fakes (broker, download, queue worker, YouTube Music search) to Asyncio*Client, matching the Asyncio* engines and workers; the app is HA-only and none of them is a runtime mode. Docs and docstrings follow.

## [3.2.0] - 2026-10-09

### Changed

- Guild-queue contract: open_guild now takes the text channel for the play-order message (calling it again with another channel moves it) and returns the uuid of a track the previous owner started and never finished, requeued; GuildQueueSnapshot and GuildQueueResponse carry text_channel_id. The guild-queue routes join routes/broker.py's ALL and HttpBrokerClient.ROUTES_CALLED, so the peer route check covers them (#1048).

## [3.1.0] - 2026-10-09

### Changed

- Add the guild-queue contract to the broker seam: 14 routes under /guilds/{guild_id}, their response models, the GuildQueueClient protocol (part of BrokerClient) and HttpGuildQueueMixin on HttpBrokerClient. No broker serves the routes yet; the broker pod and the pin bump follow (#1048).

## [3.0.5] - 2026-10-08

### Changed

- Remove the unused broker prefetch (POST /prefetch, prefetch on the broker engine and client); prefetch is done by the player (#1036).

## [3.0.4] - 2026-10-08

### Changed

- Finish the checkout cleanup: no guild_path on checkout, a miss answers {}, BrokerEntry drops guild_file_path, and InMemoryMediaSearchClient is now LocalMediaSearchClient (#1036).

## [3.0.3] - 2026-10-08

### Changed

- Drop the TYPE_CHECKING import guards: Bot-facing helpers move to the gateway/dispatcher-only modules, and shared code types its injected objects with Protocols (#1036).

## [3.0.2] - 2026-10-08

### Changed

- Drop the single-process leftovers from the broker seam: checkout always answers with an s3_key, and stale comments are cleaned up (#1036).

