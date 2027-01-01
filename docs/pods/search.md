# Search pod

`discord-search` resolves what a user typed into tracks. It is the search **tier**'s entrypoint, not a YouTube-Music-only
one: the Spotify and YouTube Data API expansion providers are thin HTTP clients of the same shape and live in this image
rather than in a pod each. It does two jobs:

- **Resolve a search** to a YouTube video id with ytmusicapi. Searches come off a Redis queue (a ZSET per guild, served
  round-robin), and the resolved track goes onto the Redis track queue.
- **Expand and route `!play` inputs.** An input (a URL, a playlist, a Spotify link) is stored in Redis and expanded into
  tracks by the input worker. The track worker sends each track to the cache or to the [downloader](downloader.md) and adds
  it to the guild's play queue through the [broker](broker.md).

What every pod shares is in [What pods share](common.md).

## What it runs

Entry point: `discord_search/cli/search.py`.

| `PodSpec` field | The search pod's |
|---|---|
| `redis_manager` | built with `require_redis_manager`; started first, closed last |
| `health_server` | `RedisPingHealthServer`, from `build_redis_health_server`, when enabled |
| `servers` | one `CompositeHttpServer` on 8084 (`general.search_server`) carrying two route families on a single bind: `YoutubeMusicSearchHttpServer` (`/search/ytmusic`) and `MediaSearchHttpServer` (the other providers, and `/search/input`) |
| `on_start` | the stale-block sweep, as on the downloader |
| `workers` | `youtube_music_search`, `search_metrics`, `expansion_metrics`, and when expansion is on, `search_input_worker` and `search_track_worker` |
| `closers` | the download client, then the broker client |

The workers:
- **`youtube_music_search`** is one driver. `run_once` resolves at most one queued search and returns, including on the idle
  and backoff-slice paths, so a long 429 window does not read as a wedge.
- **`search_input_worker`** and **`search_track_worker`** are two jobs, each with its own health entry, so the pod does not
  read healthy while one is dead and the other working. A long expansion never holds up routing tracks already stored.
  They need the downloader, so they start only when `music.download_client.url` is set; without it the pod serves
  everything else and leaves stored inputs waiting.
- **`search_metrics`** and **`expansion_metrics`** poll queue gauges. The expansion poller runs even with no workers,
  because that is when inputs piling up matters most.

`!play` inputs are stored in Redis under their request id and **claimed by lease**, so an input survives the pod that
accepted it.

## Lifecycle

| Phase | What happens here |
|---|---|
| STARTING | Redis starts; the stale blocks are swept; the servers bind; the workers start |
| RUNNING | the search HTTP server and the health server are accepting |
| DRAINING | the HTTP server refuses new requests and the workers take no more items; each gets the default 30 s to finish the one it is on, and a cancelled worker puts its item back |
| CLOSING | the download client and the broker client close, then Redis |

## Health

`RedisPingHealthServer` ([Health server](../monitoring/health_server.md)). Every worker is watched under its own name, so a stalled one fails `/health`.

## Configuration

Every key the pod reads, required or optional, with its default, generated from the module docstring of `discord_search/cli/search.py`. What every pod reads is in [What pods share](common.md#configuration-every-pod-reads).

<!-- BEGIN GENERATED(config-reference) by tests/checks/test_config_reference.py. Do not edit this block by hand.
     Regenerate with: UPDATE_CONFIG_REFERENCE=1 pytest tests/checks/test_config_reference.py -->

```
Configure with:
    general.redis_url / general.redis_sentinel — Redis connection (required)
    general.monitoring                 — optional OTLP / health-server config
    general.search_server              — {host, port} for the HTTP server
                                         (default 0.0.0.0:8084)
    music.broker_client.url            — Broker pod URL (required; the pod pushes
                                         RETRY_SEARCH / FAILED lifecycle updates
                                         and registers search results)
    music.download.spotify_credentials — {client_id, client_secret} for
                                         /search/spotify (optional; absent means
                                         that route answers MISSING_CREDENTIALS)
    music.download.youtube_api_key     — YouTube Data API key for /search/youtube
                                         (optional, same rule)
    music.download.youtube_wait_period_minimum / _max_variance — 429 backoff shape
    music.download.max_youtube_music_search_retries — per-request retry budget
    music.download.failure_tracking_max_size / _max_age_seconds — failure queue
    music.download.server_queue_priority — [{server_id, priority}] used when a
                                         retried request is re-enqueued
    music.download_client.url          — Downloader pod URL; the `!play` input and track
                                         workers route tracks to it. Absent means the pod
                                         runs NO workers and leaves inputs waiting
    music.player.queue_max_size        — longest play queue, enforced here for `!play`
                                         (default 128; keep equal to the commands pod's)
```

<!-- END GENERATED(config-reference) -->

## Scaling

**Today:** one replica, and that is the YouTube Music rate limit talking, not a safety limit. ytmusicapi's 429 window is
per source IP and is shared through Redis, so a second pod would only race the first into the same bucket, which is also
why the pod runs one ytmusic loop.

**More replicas.** Safe, whenever a provider that is not IP-rate-limited makes it worth doing:
- Searches are popped from the shared per-guild ZSETs, so an item goes to one pod, and a partition test with several pods
  ended with none stranded.
- `!play` inputs and each of their tracks are claimed by lease, so one survives the pod that accepted it and goes to
  another when the lease lapses. A pod cut off partway through an input leaves its unrouted tracks for the next pod.

**Not verified at more than one pod:** within one input the tracks are routed in order of their index, and there is no
ordering across inputs. Because each track is claimed on its own, two pods could route tracks of the same playlist
at once; whether that can reorder the play queue has not been checked, and it is worth testing before this pod scales.

There is no shard: the queues are per guild for fairness, and any pod serves any guild. The next provider will add its own
worker and health entry here, as another entry in `workers`, rather than a new pod.

Queue gauges are polled by every replica; use `max`, not `sum`
([More than one replica](../monitoring/metrics_reference.md#more-than-one-replica)). The search alerts already do.

## Telemetry

[Search telemetry](../monitoring/telemetry/search.md) lists the spans, metrics and logs the pod emits.
