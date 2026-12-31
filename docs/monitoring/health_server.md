# Health Server

Every pod serves `/health` and `/ready` on port 8080 from a `HealthServerBase`
(`discord_core/servers/health_server_base.py`). Each pod builds its server in its own `cli/*.py`, only when
`general.monitoring.health_server.enabled` is true. The pod-by-pod picture (what each pod runs, and how it starts and
stops) is in [Pods](../pods/common.md); this page is the health server itself.

| Pod | Class | What it checks |
|---|---|---|
| `discord-gateway` | `HealthServer` (`discord_gateway/servers/health_server.py`) | Discord connection (`is_ready` and not closed) + background-loop health. **No peer probes** |
| `discord-dispatcher` | `DispatchHealthServer` (`discord_dispatcher/servers/dispatch_health_server.py`) | `RedisPingHealthServer`, named for the dispatcher |
| `discord-broker` | `BrokerHealthServer` (`discord_broker/servers/broker_health_server.py`) | `RedisPingHealthServer`, named for the broker |
| `discord-commands`, `discord-downloader`, `discord-search` | `RedisPingHealthServer` (`discord_core/servers/redis_health_server.py`), built by `build_redis_health_server` in `discord_core/cli/_lib/worker_pod.py` | Redis `PING` (both probes) plus background-loop health |
| `discord-db` | `DatabasePingHealthServer` (`discord_db/servers/database_health_server.py`) | Database `SELECT 1` (postgres or SQLite) |

The dispatcher and broker classes add nothing to `RedisPingHealthServer` except the pod name, so what is said of the
Redis-backed pods below holds for all five.

## Probes

The same on every pod, so they can be read the same way:

| Kubernetes probe | Path (port 8080) | Means |
|---|---|---|
| liveness | `/health` | the process is alive, no registered background loop is stalled, and the pod's own store answers (Redis, or the database for the db pod). Never asks a peer |
| readiness | `/ready` | liveness, plus: the pod is RUNNING and every HTTP server it fronts is bound and accepting (`servers_not_serving` names the ones that are not). The gateway's own check is its Discord connection |

No probe asks another pod. The 8080 server binds before the pod's service servers, which is why readiness checks
them itself rather than relying on a TCP probe of the service port.

## Bot (gateway) health server

Verifies the bot is connected to Discord.

### Configuration

```yaml
general:
  monitoring:
    health_server:
      enabled: true
      port: 8080  # default
```

| Field     | Type    | Default | Description                          |
|-----------|---------|---------|--------------------------------------|
| `enabled` | boolean | `false` | Start the health server on boot      |
| `port`    | integer | `8080`  | TCP port to listen on (1–65535)      |
| `bind_address` | string | `0.0.0.0` | Address to bind; `127.0.0.1` behind a sidecar proxy |

The same block configures every pod's health server, not only the gateway's.

### Endpoints

`GET /health` — liveness. `GET /ready` (also `/readyz`, `/readiness`) — readiness. Any other path is treated as
liveness. For the gateway the pod-specific check is the same for both (the Discord connection); readiness also needs
the pod to be RUNNING and every server it fronts bound, as on every pod (see [Probes](#probes)).

The gateway deliberately does not probe its peers (dispatcher, db, broker,
downloader, search, commands). A readiness probe that fails when a peer is down
takes the gateway out of service for a problem a restart or a wait cannot fix
from here, and a gateway that is out of service cannot tell users anything. A
peer being down shows up where it matters instead: the music loops that poll
the broker re-arm rather than stall on an unreachable peer (see [Background
Loop Health](loop_health.md#peer-outages)), and a command forwarded to an
unreachable commands pod is answered with "Commands are unavailable right now".

| Bot state                              | HTTP status | Body                         |
|----------------------------------------|-------------|------------------------------|
| Ready and connected (`is_ready=True`)  | `200 OK`    | `{"status": "ok"}`           |
| Not yet ready or closed                | `503 Service Unavailable` | `{"status": "unavailable"}` |
| A background loop is stalled           | `503 Service Unavailable` | `{"status": "unavailable", "loops": {...}}` |
| Not RUNNING (starting, draining, closing) | `503 Service Unavailable` on `/ready`; `/health` carries `"phase"` | `{"status": "unavailable", "phase": "draining"}` |

The bot holds no database engine, so there is no `SELECT 1` ping and no `"db"`
key, and the payload carries no per-peer keys.

## Redis-backed pods (`discord-dispatcher`, `discord-broker`, `discord-commands`, `discord-downloader`, `discord-search`)

These five pods share `RedisPingHealthServer` (`discord_core/servers/redis_health_server.py`).
It is identical across them and checks no Discord or HTTP-peer state; the commands, downloader and search pods build it
via `discord_core/cli/_lib/worker_pod.py`'s `build_redis_health_server`, the
dispatcher and broker build their one-line subclasses directly in their own `cli/*.py`. A failed ping puts
`"redis": "unavailable"` in the body.

### Configuration

```yaml
general:
  redis_url: "redis://redis:6379/0"
  monitoring:
    health_server:
      enabled: true
      port: 8080
```

### Endpoints

Same path and port as the bot server, but the two probes do not run the same check.

| Probe | Path | Asks Redis? | 200 when | 503 when |
|---|---|---|---|---|
| Liveness | `/health` (and any path that is not a readiness one) | Yes, `PING` bounded to 0.8 s | the ping answers and no background loop is stalled | the ping raises or does not answer in time, or a loop has had no successful iteration inside its staleness window |
| Readiness | `/ready`, `/readyz`, `/readiness` | Yes, the same `PING` | liveness is ok, the pod is RUNNING and its servers are bound | any of those fails |

**Liveness asks Redis too.** A pod that cannot reach the store it works from is not healthy, and "alive" should not
say otherwise (the db pod does the same with its database). The bound on the ping matters: a ping against a Service
with no ready endpoints hangs rather than refuses, and a probe that times out is counted the same as a 503, so the
0.8 s bound turns a hung Redis into a clean 503 inside the kubelet's one-second timeout.

**How long an outage is ridden out is the kubelet's call.** On 2026-10-28, with Redis down for six minutes, the
dispatcher, broker, downloader and search pods were restarted by liveness probes with a 90 second threshold (30 s
apart, three failures), and a 62 second reschedule that evening failed two probes on three of them and survived by
about three seconds. The restart does not repair Redis, so the liveness threshold on these pods should sit well past
a reschedule: 30 s apart with four failures and a 5 s timeout gives two minutes, as the db pod has. The loops add a
second path: they record an error for every failed Redis call, and a loop with no successful iteration for the
staleness window (300 s by default, see [Background Loop Health](loop_health.md)) fails liveness too.

**Readiness takes the pod out of its Service.** Every pod's Kubernetes readiness probe is `/ready` on 8080
(see [Probes](#probes)). Besides the ping it needs the pod RUNNING (`/ready` is 503 while the pod is starting,
draining or closing; see [pod lifecycle](loop_health.md#pod-lifecycle)) and every HTTP server the pod fronts bound
and accepting, so a Redis outage or a half-started pod takes it out of its Service and it comes back by itself.
There is no metric of our own for a probe's outcome: the kubelet counts its probes, and `kube_pod_status_ready`
shows a pod that left its Service. Alert on `redis_up` from the Redis exporter for the cause.

## `discord-db` health server

`DatabasePingHealthServer` (`discord_db/servers/database_health_server.py`)
runs `SELECT 1` against its database (postgres or SQLite, per the DSN) — this is the one pod in the fleet whose
liveness rests on the database alone, since it is the only pod that holds an
engine at all.

| Database state | HTTP status | Body |
|---|---|---|
| `SELECT 1` succeeds | `200 OK` | `{"status": "ok", "db": "ok"}` |
| `SELECT 1` fails | `503 Service Unavailable` | `{"status": "unavailable", "db": "unavailable"}` |

## Background loop health

Every health server — bot, commands, dispatcher, broker, db, downloader, search — also
fails its probe when a registered background loop has stopped making
progress, and names each loop in the response:

```json
{
  "status": "unavailable",
  "loops": {"download_result_worker": "stalled", "cleanup_players": "ok"}
}
```

Statuses are `ok`, `stalled`, and `stopped` (a deliberate shutdown, which does
**not** fail the probe so a draining pod isn't killed mid-drain). Processes with
no registered loops are unaffected and omit the `loops` key entirely.

This is the same signal as the [`worker_healthy` gauge](metrics_reference.md#worker_healthy),
by design — see [Background Loop Health](loop_health.md) for the model, the
`stale_after_seconds` knob, and the sizing guidance.

**Operational note:** because this gates *liveness*, a wedged loop gets the pod
restarted by the kubelet. That is what recovers a genuinely stuck consumer
without a human. A loop that opts in to peer-outage tolerance (the gateway's
music, delete-messages and markov loops) is not called stalled merely because a
peer pod is unreachable, so a broker, downloader, search or dispatcher outage no
longer restarts the gateway; see [Peer outages](loop_health.md#peer-outages).
Loops that have not opted in, and any error that is not a peer being unreachable
(a 500, say), still stall the loop after `stale_after_seconds`, so a sustained
Redis outage can still restart a Redis-backed pod. Widen the window if a
dependency is expected to be unavailable for long stretches.

## Docker integration

All seven Dockerfiles carry a `HEALTHCHECK`, but they don't all check the same
thing. Only the bot image's actually hits the health server's HTTP endpoint:

```dockerfile
HEALTHCHECK --interval=60s --timeout=10s --start-period=30s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://localhost:8080/health', timeout=5)"
```

The other six (`Dockerfile.dispatcher`, `.broker`, `.db`, `.downloader`,
`.search`, `.commands`) probe a raw TCP connection to that pod's own application
port instead (8082, 8081, 8085, 8083, 8084, 8086 respectively) — e.g.
`socket.create_connection(('localhost', 8082), timeout=5)` for the
dispatcher. That confirms something is listening on the port; it does not
exercise the health server's `/health`/`/ready` logic (Redis ping, database
`SELECT 1`, loop health) the way the bot image's check does.

Port `8080` is declared with `EXPOSE 8080` on the bot image; each of the
other six `EXPOSE`s its own application port plus `8080` for the health
server itself, which Kubernetes-style liveness/readiness probes (unlike
these Docker-level `HEALTHCHECK`s) do hit directly. To use the bot's Docker
healthcheck you must enable the health server in your config **and** publish
the port:

```bash
docker run -d \
  -p 8080:8080 \
  -v /path/to/discord.cnf:/opt/discord/cnf/discord.cnf:ro \
  discord-gateway
```

## Implementation notes

- All of them share `HealthServerBase`
  (`discord_core/servers/health_server_base.py`), which is where loop health
  is folded into the probe result — so every process gets it identically.
- Each runs as an `asyncio` task inside the process's main event loop — no extra threads or dependencies.
- Use only Python stdlib (`asyncio.start_server`, `json`) plus `redis.asyncio`
  for `RedisPingHealthServer` and SQLAlchemy for `DatabasePingHealthServer`.
- Listen on `0.0.0.0` so they are reachable from the Docker host or a Kubernetes probe.
- The Redis-backed servers hold a single persistent Redis connection; it is closed cleanly when the server task is cancelled.
