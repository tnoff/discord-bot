# Downloader pod

`discord-downloader` turns a request into a file in S3. It takes `MediaRequest`s off a Redis queue (a ZSET per guild,
served round-robin so one guild's backlog does not starve the others), runs yt-dlp and ffmpeg, uploads the result, and
reports to the [broker](broker.md), which owns the request's state. It also runs an HTTP server so the other pods can
submit, clear and block downloads and read the queue and backoff status.

The retry and backoff rules are in [Download Retry Backoff](../cogs/music/retry_backoff.md), and the request lifecycle is in
[Media Broker](../cogs/music/media_broker.md). What every pod shares is in [What pods share](common.md).

## What it runs

Entry point: `discord_downloader/cli/downloader.py`.

| `PodSpec` field | The downloader's |
|---|---|
| `redis_manager` | built with `require_redis_manager`; started first, closed last |
| `health_server` | `RedisPingHealthServer`, from `build_redis_health_server`, when enabled |
| `servers` | `DownloadHttpServer` on 8083 (`general.downloader_server`), a `QueueWorkerHttpServer` |
| `on_start` | the stale-block sweep: clears guild blocks a previous build left in Redis with no expiry, before the server accepts submits |
| `workers` | `downloader_worker`, `download_metrics`, and one exit probe (below) |
| `closers` | the broker client, once the drivers have stopped |

The workers:
- **`downloader_worker`** is a pool of drivers. Each driver calls `worker.run`, which consumes at most one queued item and
  returns, and `drive_loop` calls it again. An error is logged, recorded against the pod's loop health, and retried after a
  second, so a Redis or broker blip never ends the loop. The pool is registered as **one** health entry, so the pod is
  healthy while any driver is making progress: a driver blocked on a flagged exit is routine and must not restart the pod.
- **`download_metrics`** polls queue gauges.
- **`egress_exit_probe`** (fixed-proxy mode) or **`pool_exit_ip_probe`** (pool modes) names the egress exit for spans and
  failure logs. Both are best-effort and run unwatched, because a stalled probe must not restart a pod that is
  downloading fine.

How many drivers: with `egress_mode: http-proxy` (the default) there is **one**, because one egress IP is one rate-limit
bucket and parallel yt-dlp calls only race each other into it. In a pool mode (a socks5 pool) each driver leases a
distinct exit, so there are `music.download.worker_count` of them, capped at the number of `egress_exits`.

## Lifecycle

| Phase | What happens here |
|---|---|
| STARTING | Redis starts; the stale blocks are swept; the servers bind; the drivers and pollers start |
| RUNNING | the download HTTP server and the health server are accepting |
| DRAINING | the HTTP server refuses new requests and the drivers take no more items. A driver finishing a download gets `music.download.shutdown_drain_seconds` (default 240); one still running after that is cancelled and **its item goes back on the queue** for the next pod, so a download is restarted, not lost |
| CLOSING | the broker client closes, then Redis |

The 240 s plus the preStop sleep has to fit inside the pod's `terminationGracePeriodSeconds` (270 in the deployment),
because Kubernetes sends SIGKILL at that point whatever the pod is doing.

## Health

`RedisPingHealthServer` ([Health server](../monitoring/health_server.md)). `downloader_worker` and `download_metrics`
are watched; the probes are not.

## Configuration

Every key the pod reads, required or optional, with its default, generated from the module docstring of `discord_downloader/cli/downloader.py`. What every pod reads is in [What pods share](common.md#configuration-every-pod-reads).

<!-- BEGIN GENERATED(config-reference) by tests/checks/test_config_reference.py. Do not edit this block by hand.
     Regenerate with: UPDATE_CONFIG_REFERENCE=1 pytest tests/checks/test_config_reference.py -->

```
Configure with:
    general.redis_url / general.redis_sentinel — Redis connection (required)
    general.monitoring                 — optional OTLP / health-server config
    music.broker_client.url            — Broker pod URL (required; downloader posts
                                         IN_PROGRESS / RETRY / register_download_result)
    music.download.storage.bucket_name — S3 bucket (required for cache-mode checkout); the queue bucket when
                                    cache_bucket_name is set
    music.download.storage.cache_bucket_name — optional; set when the queue and cache buckets are split
                                    (discord-bot#1188). Only selects the queue/ key prefix: this pod never
                                    reads or writes that bucket.
    music.download.probe_failure_limit — optional; consecutive failed exit probes after which an
                                    exit is held out of rotation until its probes pass again
                                    (default 3; 0 never holds one out). Needs general.redis_url.
    music.download.download_dir_path   — scratch dir (default: a TemporaryDirectory)
    music.download.*                   — yt-dlp + backoff config (extra_ytdlp_options,
                                         max_video_length, banned_videos_list,
                                         youtube_wait_period_minimum, etc.)
    music.download.retry_cadence       — seconds a failed YouTube download is held off
                                         before each retry, as a list: [0, 0, 0, 2, 4, 8]
                                         is three instant retries, then 2 s, 4 s, 8 s,
                                         and 7 attempts in all (default [30, 60]; 0
                                         requeues at once; [] means no retries)
    music.download.shutdown_drain_seconds
                                       — how long a download in flight at SIGTERM gets to
                                         finish (default 240). One still running after
                                         that is cancelled and put back on the queue for
                                         the next pod. Keep the preStop sleep plus this
                                         under the pod's terminationGracePeriodSeconds
    general.downloader_server          — {host, port} for the HTTP server
                                         (default 0.0.0.0:8083)
```

<!-- END GENERATED(config-reference) -->

## Scaling

**Today:** one replica. Throughput comes from concurrency inside the pod (`worker_count`, a distinct exit per download),
not from more pods.

**More replicas.** The pod is built so more are safe: replicas share the Redis queue (a pop takes a lock, so an item goes
to one pod), the YouTube wait stamp and the failure ZSET, and the per-exit windows. An item a pod held when it was
stopped or killed goes back on the queue, so a roll or a lost pod costs a restart of that download. There is no shard here: the queue is per guild only for
fairness, not for placement, and any pod can take any guild's item.

**What more replicas change.** The limit is egress, not the code. YouTube's rate limit is per source IP, so a second pod
helps only if it leaves from a different IP, and the wait window is keyed by `youtube_egress_key`: pods that share an
egress should share the key, and a pod with its own exit should have its own. In a pool mode, raising `worker_count`
(up to the number of exits) is the cheaper step.

The module docstring recommends scaling out with more pods, and the deployment's comment prefers `worker_count`. The
code supports both; the deployment's choice stands for as long as the exits are in one VPN pod.

Queue gauges are polled from shared Redis by every replica; aggregate them with `max`, not `sum`
([More than one replica](../monitoring/metrics_reference.md#more-than-one-replica)). Some downloader panels still use `sum`.

## Telemetry

[Downloader telemetry](../monitoring/telemetry/downloader.md) lists the spans, metrics and logs the pod emits.
