# Broker pod

`discord-broker` is the state of every download and every guild's player queue. The gateway, commands and downloader
pods call its HTTP server; nothing about a request lives in the caller's memory. It keeps its state in Redis, reaches
the video-cache catalog and the playlists over HTTP on the [db](common.md) pod (it holds **no database engine**), and
checks media in and out of S3.

The request lifecycle, the three zones, the data model and the state transitions are in
[Media Broker](../cogs/music/media_broker.md). This page is the process around them. What every pod shares is in
[What pods share](common.md).

## What it runs

Entry point: `discord_broker/cli/broker.py`.

| `PodSpec` field | The broker's |
|---|---|
| `redis_manager` | started first, closed last |
| `health_server` | `BrokerHealthServer`, when `monitoring.health_server.enabled` |
| `servers` | `BrokerHttpServer` on 8081 (`general.broker_server`) |
| `workers` | `broker_metrics`, `history_worker` (needs the db URL) and `download_result_worker` |
| `after_drain` | waits for queue-bucket clean-ups (20 s budget) |
| `closers` | the video-cache client, the history worker's and result worker's clients, then the dispatch client |

The workers:
- **`download_result_worker`** drains the Redis list the downloader's `POST /downloads` fills. For each finished
  download it marks a failure on the request, adds a playlist item, or queues the track for the guild's player and
  wakes the gateway. A result is **claimed, not popped**: it leaves the list only when the hand-off is done, so a pod
  that dies mid-hand-off loses nothing and another worker takes it. A finished request is remembered for an hour so the
  repeat is skipped, and one that keeps failing is given up on after a bounded number of tries and the user is told.
- **`history_worker`** drains the play records `finish` pushes when a track plays out: it counts the play and adds the
  track to the guild's history playlist, both db-pod calls. Playback never waits on it; a db that is down delays the
  history. Errors that say the db could not answer are retried, anything else is dropped and logged.
- **`broker_metrics`** polls queue and registry state into gauges.

Without `general.database_http_url` the pod logs a warning and runs without the history worker and the video cache.
Without `general.dispatch_http_url` it tracks bundle state but cannot update any Discord message.

## Lifecycle

| Phase | What happens here |
|---|---|
| STARTING | Redis starts; the servers bind; the three workers start |
| RUNNING | the broker HTTP server and the health server are accepting |
| DRAINING | the HTTP server refuses new requests and the workers stop taking records; each gets 20 s to finish the one it is on, and a cut-off result or play record goes back on its list |
| after the drain | waits up to 20 s for the clean-ups started by a played song (its copy from the queue bucket into the cache); what is left is removed by the queue bucket's expiry |
| CLOSING | the clients close in the order above, then Redis |

The clients stay open through the drain because a finishing item reports through them.

## Health

`BrokerHealthServer` is a `RedisPingHealthServer` ([Health server](../monitoring/health_server.md)). All three workers are
watched, so a stalled one fails `/health` and the pod is restarted; the metrics poller has a slow-cadence window.

## Configuration

| Key | Meaning |
|---|---|
| `general.redis_url` | required |
| `general.database_http_url` | the db pod; enables the video cache and the history worker, and the playlist add in `download_result_worker` |
| `general.dispatch_http_url` | the dispatcher, for bundle UI edits and failure summaries |
| `general.broker_server` | `{host, port}`; default `0.0.0.0:8081` |
| `music.storage.bucket_name`, `cache_bucket_name` | the queue bucket, and the optional cache bucket (set, a song is cached only after it has played) |
| `music.download.cache` | `enable_cache_files` only; eviction belongs to the db pod |
| `music.general.message_delete_after` | seconds before the bundle and failure summaries expire (default 300) |
| `music.playlist.server_playlist_max_size` | ceiling for a history or playlist-add target (default 64) |
| `music.player.queue_max_size` | longest play queue a finished download joins (default 128) |

## Scaling

**Today:** one replica. The broker is built to run several, because everything it knows is in Redis, but prod has not
run more than one, so treat what follows as the design rather than something exercised at N > 1.

**More replicas.** There is no per-guild shard here: the broker's keys are global, so you add replicas, not shards.
- Mutations of one bundle are serialised by a Redis lock (`SET NX EX`), not a process lock, so two replicas, or the old
  and new pod of a rolling update, cannot overwrite each other's update.
- Finished downloads and play records are claimed onto a processing list of the claiming process, with a lease. A pod that
  dies leaves its list for another pod's reaper to put back, so no replica owns a record that only it can recover.
  Delivery is at-least-once: a finished request is remembered for an hour so a repeat is skipped, and a worker that is
  alive but slow past its lease can have a play record written a second time.
- The HTTP server keeps no per-request state, so any replica can answer any call.

**What stays single.** The video-cache catalog and the playlists are not here: the broker calls the db pod, which is one
pod today. Its playlist calls already name the guild, which is what routing by guild needs, but the broker takes one
`database_http_url` today, so splitting the db by guild will also mean giving it the list of db URLs. Queue gauges are polled by every replica from shared Redis, so use `max`, not `sum`, over them
([More than one replica](../monitoring/metrics_reference.md#more-than-one-replica)); some existing broker panels still use `sum`.

## Telemetry

[Broker telemetry](../monitoring/telemetry/broker.md) lists the spans, metrics and logs the pod emits.
