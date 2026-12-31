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
OTLP, profiling) and logging. The keys are listed in [Configuration](../configuration.md). A pod ignores the keys it
has no use for.

## Docker health checks

All seven Dockerfiles carry a `HEALTHCHECK`. Only the gateway's requests `/health`; the other six open a TCP connection
to the pod's own application port. The kubelet's liveness and readiness probes use `/health` and `/ready` on 8080, as
described in [Health server](../monitoring/health_server.md#docker-integration).
