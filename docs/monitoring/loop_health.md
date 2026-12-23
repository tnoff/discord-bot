# Background Loop Health

Every background loop in every process — the music cog's consumers, the markov
and delete-messages loops, the dispatcher worker pool, the downloader's worker
driver — registers a `LoopHealth` in a process-wide registry
(`discord_core/utils/loop_health.py`).

That registry is the **single source of truth for "is this process effectively
down"**, and both consumers of health read from it:

- the [`worker_healthy` gauge](metrics_reference.md#worker_healthy) (OTLP → alerting), and
- the [health server's](health_server.md) `/health` and `/ready` endpoints (k8s probes).

Because they read the same bit, "the alert fired" and "the pod is unhealthy" can
never disagree.

## Health is time-based, not error-count-based

A loop is healthy while it has **completed an iteration without raising** inside
its staleness window.

Errors are counted for diagnostics (they appear in the loop-runner log line) but
never decide health by themselves. This is deliberate. The previous design gave
up permanently after 5 consecutive errors, which at a 1 s backoff is a ~5 s
budget — shorter than any rolling update. A ~20 s broker deploy skew therefore
killed the search-result consumer for the life of the pod. A staleness window
rides out a skew while still catching a genuine wedge.

Two consequences worth internalising:

- **"Success" means the iteration returned**, not that it did work. A loop
  polling an empty queue is healthy — that is exactly its job.
- **Loops retry forever.** `return_loop_runner` logs, backs off (1 s doubling to
  30 s, reset on the next success), and continues. A loop can therefore recover
  on its own the moment its dependency comes back; health is what raises the
  alarm in the meantime, instead of the task having to die to say so.

## Statuses

| Status | Meaning | Heartbeat | Probe |
|---|---|---|---|
| `ok` | An iteration succeeded inside the window | `1` | passes |
| `stalled` | No successful iteration for `stale_after_seconds` | `0` | **fails (503)** |
| `stopped` | Deliberately stopped (shutdown, `cog_unload`, drain) | `1` | passes |
| *unregistered* | The loop does not run in this process | *no series emitted* | ignored |

`stopped` exists so a draining pod does not fail its own liveness probe on the
way out — cancelling a task never runs the loop runner's exit path, so shutdown
paths call `LOOP_HEALTH.mark_stopped(...)` explicitly.

A pod that has adopted the [pod lifecycle](#pod-lifecycle) does not need the explicit mark: from
`DRAINING` on, every loop reads as `stopped` (the registry's drain flag, set by the lifecycle). The probe and
the `worker_healthy` gauge read the same status, so they agree however long the drain lasts.

### Loops that do not gate

A loop registers as gating by default: stalled, it fails the pod's probes, and the kubelet takes the pod out of
its Service (readiness) and restarts it (liveness). That is right for a pod's core service, where a stall means
the process is wedged. It is wrong for a job whose failure comes from outside and that a restart cannot fix: the
db pod's SQLite backup, whose bucket may be down while the database is fine.

Such a job registers with `gating=False` (`LOOP_HEALTH.register(..., gating=False)`, or `Worker(..., gating=False)`
on the pod runner). It is judged exactly as any other: its status is `stalled` after the window, `worker_healthy`
reads `0` (so it alerts), and the probe payload names it under `loops`. The one difference is that
`LOOP_HEALTH.is_healthy` and `stalled_names()`, which the probes read, leave it out. Its own alert is the only
thing that fires, and the pod keeps serving.

*Unregistered* matters just as much: a loop that legitimately doesn't run in a
given deployment mode (the bot-side download loop under HA, where the loop lives
in the downloader pod) emits **no series at all**, rather than a permanent `0`
that would peg the stalled-loop alert forever.

## Pod lifecycle

`discord_core/utils/pod_lifecycle.py` holds the one thing every pod shares about shutdown, the order:
`STARTING -> RUNNING -> DRAINING -> CLOSING -> STOPPED`. It only moves forward. What each pod does in
each phase stays its own rule; this is where the phase is kept, so it can be read and exported once.

| Phase | Meaning | `/ready` | stalled loops fail `/health` and zero `worker_healthy` |
|---|---|---|---|
| `STARTING` | everything before the pod serves: building clients, migrations, Redis, the startup sweeps, the seam checks, binding the servers | 503 | yes |
| `RUNNING` | every HTTP server (and the health server) is bound and accepting requests | 200 | yes |
| `DRAINING` | no new work, in-flight jobs finish within their budget; clients and Redis still open | 503 | **no** |
| `CLOSING` | jobs stopped; outbound clients close, then Redis | 503 | no |
| `STOPPED` | nothing left to close | 503 | no |

A pod opts in with `POD_LIFECYCLE.begin(pod)`, using the same `pod` its health server files
`pod_ready_check` under. Entrypoints do it at the top, through `setup_observability(general_config, pod)`, so the
work before `run_pod` (the db pod's migrations, building every client) reads as STARTING; `run_pod` names the pod
again, which does nothing. Until it does, it is treated as ready, so a pod that has not adopted this behaves
as before. While not ready the health payload carries `"phase"`. Every pod is on it now, through `run_pod`.

`discord_core/cli/_lib/pod_runner.py` is how a pod walks these phases: it hands `run_pod` a `PodSpec` (its Redis manager,
health server, HTTP servers, `Worker`s, start steps and closers) and the same code starts, drains and closes every pod
that uses it. DRAINING means one thing there. In a single step every HTTP server refuses new requests and every
worker is told to stop taking items from its queue (the workers' event is the pod's own and is set only after the
servers are refusing, on every exit path, a failed startup included). The pod then waits for every worker to finish the
run it was on, each within its own `drain_seconds`; only what is still running after that is cancelled and logged,
since the termination grace period ends in a SIGKILL anyway. Clients and Redis close afterwards, in CLOSING. A `Worker`
is registered with loop health by the runner, which is what `worker_healthy` reports, so a worker cannot be added unwatched.

The runner also watches every task it starts. The pod moves to RUNNING only once every server it fronts is
accepting requests. A server that cannot bind its port, the health server, or an essential worker that raises out of its
loop ends the pod like a SIGTERM (drained and closed in order) and `run_pod` re-raises the failure, so the process exits
non-zero and the kubelet restarts it. Without that, a pod with a dead server would sit RUNNING, NotReady, with nothing to
restart it, since liveness only asks Redis. `Worker(essential=False)` is for a one-shot job whose failure is logged only.

The phase is exported as the `pod_lifecycle_phase` gauge (0 to 4, label `pod`). A pod that was killed
mid-drain leaves a last value below 4 (stopped), where before it left only a WARNING log.

How long a drain took is read off that gauge: the time the series spends at 2 (draining) or 3 (closing),
e.g. `count_over_time((pod_lifecycle_phase > 1 < 4)[10m:15s]) * 15`. Compare it with the grace period (75s for most
pods, 90s dispatcher, 270s downloader) to see a drain getting close before it is cut off.

## Configuration

```yaml
general:
  monitoring:
    loop_health:
      stale_after_seconds: 300  # default
```

| Field | Type | Default | Description |
|---|---|---|---|
| `stale_after_seconds` | float | `300` | How long a loop may go without a successful iteration before it is reported unhealthy |

Applied at startup by `setup_observability()`, so every pod's entrypoint
(bot, commands, dispatcher, broker, db, downloader, search) picks it up.

**This is also the "how long before we restart the pod" knob.** The Kubernetes
`livenessProbe` consumes the same bit, so a stalled loop gets the pod killed.
Size it to comfortably clear the transients a restart cannot fix:

| Event | Rough duration |
|---|---|
| Rolling deploy skew | ~20 s |
| Broker pod roll | ~30 s |
| Redis pod reschedule (single instance) | about 1 min with a free node (62 s on 2026-10-28); 6.5 min when the pod sat unschedulable |

The 300 s default leaves generous headroom over the first two. The Redis-facing pods
(dispatcher, broker, downloader, search) do not ping Redis from their liveness probe
(see [Health Server](health_server.md#redis-backed-pods-discord-dispatcher-discord-broker-discord-downloader-discord-search)),
so a Redis reschedule that finishes inside the window restarts none of them. One that
outlasts it does: their loops go stale, and the probe's own `failureThreshold × periodSeconds`
(3 × 30 s) stacks on top, which is why 6.5 minutes was close. Widening it makes the
bot more tolerant of long peer outages at the cost of noticing a real wedge
later; narrowing it does the reverse. Note the probe's own
`failureThreshold × periodSeconds` stacks on top of this window.

### Peer outages

A loop that polls another pod (the gateway's music loops poll the broker, the
delete-messages and markov producers call the dispatcher) cannot be repaired by
restarting its own process: the peer is what is down, and a restart would also
cost the process its state. So `return_loop_runner` takes an opt-in
`peer_unavailable` predicate, and the gateway passes
`discord_core.utils.common.is_peer_unavailable`.

An error the predicate accepts is recorded with `record_peer_unavailable()`
instead of `record_error()`:

- it is logged as a warning with no stack trace,
- it re-arms the staleness window, so the loop reads `ok` while the peer is away,
- it is **not** a success: `seconds_since_success` keeps growing and the error
  count keeps rising, so the outage is still visible in the loop-runner log line.

`is_peer_unavailable` accepts connection errors, timeouts, an open circuit
breaker, and 502, 503 and 504 responses. Anything else — a 500, a bug in the loop
itself — still stalls the loop after `stale_after_seconds`, so a genuine fault
keeps failing the probe and alerting. Loops that do not pass the predicate behave
as before.

The effect is that a broker, downloader, search or dispatcher restart or outage
of any length no longer restarts the gateway pod. It does not stop the music
loops from being unable to do their work while the peer is away, and it does not
apply to a peer that is up but erroring.

### Per-loop windows

Loops whose natural cadence is slower than the process default get their own
window via `register_for_interval(name, interval_seconds)`, which allows three
missed runs. The markov and delete-messages producers sleep
`loop_sleep_interval` (default 300 s) per iteration, so under a single global
300 s window they would sit permanently on the edge of `stalled` — and, with
liveness gating, restart their own pods at random.

A window set this way is *pinned*: `loop_health.stale_after_seconds` does not
override it.

### Idle consumers

Loops that block on `queue.get()` indefinitely (the markov and delete-messages
result consumers) use `health_aware_queue_get`, which wakes every window/3 to
re-arm health while the queue stays empty. Without it, a quiet evening would read
as a wedge. A consumer stuck *processing* an item still goes stale as it should.

### Deliberate long waits

A loop that sleeps out a rate-limit window (the search loop's 429 backoff,
`youtube_wait_period_minimum * 2**failures`) takes that wait in **slices**,
returning between them, rather than in one uninterrupted sleep. An iteration
that never returns inside the staleness window reads as a wedge — dropping the
heartbeat and failing the livenessProbe, which restarts the pod over a rate
limit a restart cannot fix (and which, under Redis, is shared across pods
anyway). Same reasoning as `health_aware_queue_get`: waiting on purpose is
healthy, being stuck is not.

Take the wait *before* claiming work, too. The search loop backs off before
popping, so no request sits in pod memory across the window — the Redis-backed
queues DELete on pop, so a restart mid-wait would lose it.

## Adding a loop

```python
from discord_core.utils.loop_health import LOOP_HEALTH

LOOP_MY_THING = 'my_thing'  # registry key AND the worker_healthy `worker` label

# No gauge to create: worker_healthy reports everything registered with LOOP_HEALTH, and the
# pod runner publishes it when it starts a worker.
# Register the health when the loop actually starts:
self._task = self.bot.loop.create_task(
    return_loop_runner(self.my_thing, self.bot, self.logger,
                       health=LOOP_HEALTH.register(LOOP_MY_THING))()
)

# And mark it stopped on shutdown, since cancellation bypasses the exit path:
LOOP_HEALTH.mark_stopped(LOOP_MY_THING)
```

Loops not driven by `return_loop_runner` call `record_success()` /
`record_error()` themselves — see `MessageDispatcher._worker_loop` and
`cli/downloader.py:_drive_worker`.

Register the health where the loop *starts*, not where the gauge is created: the
"no series when unregistered" behaviour depends on it.

## Testing note

`LOOP_HEALTH` is process-global — correct in production (one registry per pod)
but leaky across tests in a single pytest process. `tests/conftest.py` has an
autouse `reset_loop_health` fixture that clears it between tests.

## History

The design comes from the 2026-07-31 search-seam deploy-skew incident, where a
transient 404 window during a rolling update permanently killed the bot's
search-result consumer. See
`findings/2026-07-31-discord-search-seam-deploy-skew.md` in the docs repo.
