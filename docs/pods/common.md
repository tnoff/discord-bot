# Pods: what they share

Seven pods make up the bot: **gateway**, **commands**, **broker**, **dispatcher**, **downloader**, **search** and
**db**. They differ in what they do and share how they run. This page is the shared part; each pod's own page says
what it adds. For who calls whom, see [Architecture](../architecture.md).

| Pod | Image | Application port | Its `/health` depends on |
|---|---|---|---|
| gateway | `discord_gateway` | none (the Discord connection) | the Discord connection |
| commands | `discord_commands` | 8086 | Redis |
| broker | `discord_broker` | 8081 | Redis |
| dispatcher | `discord_dispatch` | 8082 | Redis |
| downloader | `discord_downloader` | 8083 | Redis |
| search | `discord_search` | 8084 | Redis |
| db | `discord_db` | 8085 | the database (postgres or SQLite) |

Every pod also serves `/health` and `/ready` on 8080.

## One way to start, run and stop

Every pod's entrypoint (`discord_<pod>/cli/*.py`) reads its config, sets up logging and telemetry, builds its
clients, and then hands one `PodSpec` to `run_pod` (`discord_core/cli/_lib/pod_runner.py`). A pod only says what it
has:

| `PodSpec` field | What it is |
|---|---|
| `name` | the pod's name on the lifecycle (`PodName`) |
| `redis_manager` | started first and closed last |
| `health_server` | the `/health` and `/ready` server, when enabled |
| `servers` | the pod's HTTP servers (`AiohttpServerBase`), served in order |
| `workers` | its background jobs, each a `Worker` |
| `contexts`, `on_start` | async contexts entered, then start-up steps awaited, before anything is served |
| `after_drain`, `closers` | clean-up once the drain is over, and the outbound clients closed in CLOSING |
| `advance_running` | `False` for a pod that is not ready until something else says so (the gateway, once its bot is connected) |

`run_pod` then does the same thing for every pod:

1. Start Redis, enter the contexts, run the start-up steps.
2. Serve the health server and every HTTP server, and start every worker.
3. Move to RUNNING once everything the pod fronts is accepting requests.
4. Wait for SIGTERM or SIGINT, or for a task it started to die.
5. Drain, close, and move to STOPPED.

A task that dies with an exception while the pod is serving (a server that cannot bind, an essential worker that
raises out of its loop) ends the pod like a SIGTERM and is re-raised, so the process exits non-zero and the kubelet
restarts it. Without that the pod would read RUNNING and NotReady with nothing to restart it.

### Lifecycle phases

`STARTING -> RUNNING -> DRAINING -> CLOSING -> STOPPED`, exported as the `pod_lifecycle_phase` gauge. `/ready` is 200 only
in RUNNING. In DRAINING every HTTP server refuses new requests and every worker is told to stop taking work, in one
step, and each worker then gets its own `drain_seconds` to finish the run it was on. Redis and the outbound clients stay
open until CLOSING. The full table, and what stalled loops mean in each phase, are in
[Background Loop Health](../monitoring/loop_health.md#pod-lifecycle).

## Workers and loop health

A `Worker` is registered with loop health by the runner, so a worker cannot be added unwatched. The flags that change
how it is treated are `interval_seconds` (a slow cadence), `watched=False` (it registers its own, or none),
`gating=False` (its stalling must not fail the pod's probes), `essential=False` (a one-shot job whose failure is only
logged), `stop` (a job that owns its own tasks) and `drain_seconds`. How staleness is judged, and the
`worker_healthy` gauge, are in [Background Loop Health](../monitoring/loop_health.md).

## Health server

`HealthServerBase` is the one HTTP health server, and each pod chooses what its pod-specific check asks (Redis `PING`,
the database `SELECT 1`, or the Discord connection). On top of that check every pod gets the same three things: loop
health, the lifecycle phase for `/ready`, and "every server the pod fronts is bound". No probe asks another pod. All of
this is in [Health server](../monitoring/health_server.md).

## HTTP servers

A pod's HTTP servers extend `AiohttpServerBase` (`discord_core/servers/base.py`): one serve loop, a drain middleware
that refuses requests once draining starts and counts the ones in flight, the `server_up` gauge, and the request span.
The downloader and search pods share `QueueWorkerHttpServer` (`discord_core/servers/queue_worker_server.py`) for their
submit, clear, block and status routes. The wire contracts are under [Architecture](../architecture.md#seams).

## Configuration every pod reads

All pods read the same `general` block (`GeneralConfig`): `redis_url`, `monitoring` (`health_server`, `loop_health`,
OTLP, profiling) and logging. Each pod's own keys are listed in its page, under Configuration. A pod ignores the keys it
has no use for.

## Redis connection: direct URL or Sentinel

`redis_url` connects to a single fixed endpoint. It is what production uses: one
Valkey pod behind the `redis-primary` Service, with an append-only file on a
persistent volume, so a restart or a reschedule to another node keeps the queues
and the saved player sessions but is an outage while the pod comes back (6.5
minutes on 2026-10-28, when it sat unschedulable during a node roll). Production
ran Valkey + Sentinel (three nodes, one primary) until 2026-07-20.

For a deployment that does run Sentinel, where the primary role floats across pods
on failover, set `redis_sentinel` instead so the client discovers the current
primary via Sentinel on every connection — a promotion is then transparent to the
app:

```yaml
general:
  # redis_sentinel takes precedence over redis_url when both are set.
  redis_sentinel:
    sentinels:
      - "redis-sentinel:26379"     # the redis-sentinel Service (one entry is enough; more sentinels are auto-discovered)
    service_name: "mymaster"       # the monitored primary's name (Sentinel's `mymaster`)
```

The same `redis_sentinel` block applies to the dispatcher, the broker, and any
process that opens Redis.

## Config file location

Every pod's container expects its YAML config mounted at
`/opt/discord/cnf/discord.cnf`. The entrypoint script creates
`/opt/discord/cnf` and `/opt/discord/downloads` automatically if they don't
already exist, so an empty host directory is fine — see [Container runtime
details](../setup.md#container-runtime-details) for the permission requirements
that come with that.

Common mount points:

| Purpose | Container path |
|---|---|
| Config | `/opt/discord/cnf` |
| Downloads/data | `/opt/discord` (or a subdirectory, e.g. `/opt/discord/downloads`) |
| Logs | `/var/log/discord` |

In the multi-pod Docker Compose stack each pod mounts a different config
file under this same path — `discord.dispatcher.cnf`, `discord.broker.cnf`,
etc. — see [HA architecture](../setup.md#docker-compose) for the full list and
where they live on the host.

## Logging

If no log section given, logs will go to stdout by default.

### File logging

To write logs to rotating files:

```
---
general:
  discord_token: blah-blah-blah-discord-token
  logging:
    log_level: 20 # Log level (0=NOTSET, 10=DEBUG, 20=INFO, 30=WARNING, 40=ERROR, 50=CRITICAL)
    log_dir: /logs/discord # Log file path
    log_file_count: 2 # Max backup log files
    log_file_max_bytes: 1240000 # Size to rotate log files at
```

The `log_dir`/`log_file_count`/`log_file_max_bytes` keys are read by every
pod's config loader. Setting `log_dir` splits output into one file per
internal logger name rather than a single stream — every pod gets at least
`main.log` and `discord.log` from the shared startup code, and pods add more
of their own on top: the gateway logs each loaded cog to its own file (so
look for `music.log` for music cog logs, for example), and the downloader
pod similarly splits `ytdlp.log`, `audio_editing.log`, and
`download_client.log`.

### OTLP-only logging

If you have OTLP enabled and want logs sent exclusively via OTLP (no local
log files), set `otlp_only: true`. The `log_dir`, `log_file_count`, and
`log_file_max_bytes` fields are not required in this mode:

```
---
general:
  discord_token: blah-blah-blah-discord-token
  logging:
    log_level: 20
    otlp_only: true
  monitoring:
    otlp:
      enabled: true
```

## Health server config

Every pod ships an image-level Docker `HEALTHCHECK`, but only the bot image's
drives the health server (loop health and the Discord connection); the other
six probe a bare TCP connection to their own port. Every pod serves the same `monitoring.health_server` block below for
Kubernetes probes — see [Health server documentation](../monitoring/health_server.md#docker-integration)
for that distinction and the full endpoint reference.

```yaml
general:
  monitoring:
    health_server:
      enabled: true
      port: 8080
```

## Docker health checks

All seven Dockerfiles carry a `HEALTHCHECK`. Only the gateway's requests `/health`; the other six open a TCP connection
to the pod's own application port. The kubelet's liveness and readiness probes use `/health` and `/ready` on 8080, as
described in [Health server](../monitoring/health_server.md#docker-integration).

## Entrypoint and signals

Every Dockerfile uses the shared `docker/entrypoint.sh` rather than a direct `CMD`, so the console script can be chosen
with `DISCORD_BOT_CMD`. It ends by `exec`ing that command, which then runs as PID 1 and receives SIGTERM from the
kubelet (or `docker stop`) directly. `run_pod` handles SIGTERM and SIGINT the same way: drain, close, exit.
