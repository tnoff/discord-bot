# Commands pod

`discord-commands` runs the logic behind the gateway's commands. It has no Discord connection and no Discord token: the
[gateway](gateway.md) parses a command with discord.py and forwards it, the commands pod runs it, and the reply goes out
through the [dispatcher](dispatcher.md). It answers `POST /commands/{command}` with a 202 once the command is durably
queued, not once it has run.

The request flow, the command queue, the table of which command groups run here, and the teardown job are in
[Commands: flow and queue](command_queue.md). This page is the process around them. What every
pod shares is in [What pods share](common.md).

## What it runs

Entry point: `discord_commands/cli/commands.py`.

| `PodSpec` field | The commands pod's |
|---|---|
| `redis_manager` | built with `require_redis_manager`; started first, closed last. The accepted commands wait there |
| `health_server` | `RedisPingHealthServer`, from `build_redis_health_server`, when enabled |
| `servers` | `CommandsHttpServer` on 8086 (`general.commands_server`) |
| `on_start` | `executor.start` and `teardown.start`: what a previous pod left on the lists is picked up before this one serves |
| `workers` | `command_executor`, `guild_teardown` and `command_metrics` |
| `closers` | the dispatcher client, then the db, broker, downloader and search clients |

The workers:
- **`command_executor`** (`CommandExecutor`) runs each guild's commands one at a time, in arrival order, with one worker
  task per guild, so a slow command in one guild holds up no other. It claims a command from the guild's Redis list,
  runs it, and acknowledges it. It owns its tasks, so the runner only watches it and stops it with `executor.close`.
- **`guild_teardown`** (`GuildTeardown`) clears a guild's queued downloads and searches and deletes its bundles when the
  gateway says its player went away. It runs outside the guild's command queue, so a `play` that is still enqueuing does
  not hold it up. Unwatched: it is a job queue, not a loop.
- **`command_metrics`** polls the command queue depth.

The pod has no database, no Discord cache and no music loops: it reads and writes the db pod and asks the broker,
downloader and search pods over HTTP, and a finished download is the broker's to hand on.

## Lifecycle

| Phase | What happens here |
|---|---|
| STARTING | Redis starts; the executor and the teardown job start; the servers bind |
| RUNNING | the commands HTTP server and the health server are accepting |
| DRAINING | the HTTP server refuses new requests and the executor stops claiming, in one step. Each guild worker finishes the command it is on within `drain_seconds` (default 10, plus a 5 s margin); a command cut off goes back on the front of its guild's list, and anything unclaimed stays there for the next pod. Teardowns in flight get their own grace |
| CLOSING | the dispatcher and every client close, then Redis. They stay open through the drain because a running command still replies through the dispatcher |

## Health

`RedisPingHealthServer` ([Health server](../monitoring/health_server.md)). `command_executor` and `command_metrics`
are watched; `guild_teardown` is not.

## Configuration

Every key the pod reads, required or optional, with its default, generated from the module docstring of `discord_commands/cli/commands.py`. What every pod reads is in [What pods share](common.md#configuration-every-pod-reads).

<!-- BEGIN GENERATED(config-reference) by tests/checks/test_config_reference.py. Do not edit this block by hand.
     Regenerate with: UPDATE_CONFIG_REFERENCE=1 pytest tests/checks/test_config_reference.py -->

```
Configure with:
    general.dispatch_http_url — Dispatcher pod URL; every reply goes through it (required —
                                raises DiscordBotException if missing)
    general.database_http_url — discord-db pod URL; the markov and playlist commands read and write
                                through it (required — raises DiscordBotException if missing). A sharded db
                                lists its pods in shard order as general.database_http_urls instead, not both
    markov.server_reject_list — optional guild ids markov refuses to run for (the history loop runs in the db pod, #1358)
    role.*                    — per-guild role rules for the role commands, see docs/cogs/role.md (optional)
    music.playlist.server_playlist_max_size — most items a playlist holds (default 64; merge and save honour it)
    music.general.message_delete_after — seconds before music and playlist replies are removed (default 300)
    music.broker_client.url — broker pod URL: the play queue and history, gateway intents (required)
    music.download_client.url — downloader pod URL (required)
    music.youtube_music_search_client.url — search pod URL, for the search queue (required)
    music.media_search_client.url — search pod URL, where `!play` inputs are posted (required)
    music.player.queue_max_size — longest play queue (default 128)
    general.commands_server   — {host, port} for the HTTP server (default 0.0.0.0:8086)
    general.redis_url / general.redis_sentinel — Redis connection: accepted commands wait there until run (required)
    general.monitoring        — optional OTLP / health-server config
```

<!-- END GENERATED(config-reference) -->

A missing required URL raises at startup rather than coming up and answering every command with "unavailable".

### Example

```yaml
general:
  dispatch_http_url: "http://dispatcher:8082"   # every reply goes through it
  database_http_url: "http://db:8085"           # markov and playlist commands read and write here
  commands_server:
    host: 0.0.0.0
    port: 8086
markov:
  server_reject_list: []                        # guild ids markov refuses to run for
role: {}                                        # per-guild role rules, see cogs/role.md
music:
  general:
    message_delete_after: 300                   # seconds before playlist replies are removed
  playlist:
    server_playlist_max_size: 64                # most items a playlist holds; merge honours it
  player:
    queue_max_size: 128
  broker_client: {url: "http://broker:8081"}                 # all four urls are required
  download_client: {url: "http://downloader-host:8083"}
  youtube_music_search_client: {url: "http://search:8084"}
  media_search_client: {url: "http://search:8084"}
```

No `discord_token`, no `redis_url`. `discord_commands/cli/commands.py::run()`
raises `DiscordBotException` at startup if `dispatch_http_url`,
`database_http_url` or one of the four `music.*_client.url` keys is missing, and
a `role` section that does not validate stops it too. The `music.*` settings,
`markov.server_reject_list` and `role.*` are read from this pod's config,
since those commands run here (the pod has no cogs; it only reads these keys).
The markov loop's settings are the db pod's.

## Scaling

**Today:** one replica, and the commands pod is outside #1431's current scope.

**What is already safe with more.** The queue is in Redis, not in the pod, and it is built to survive a pod:
- Accepting is one atomic step (the dedup key, the push onto the guild's list, and the guild's entry in the set), so a
  retry of the same request is dropped as a duplicate.
- A worker **claims** a command with `LMOVE` onto its own processing list and acknowledges it with `LREM`. Its lease key
  (60 s, refreshed every 5 s) says it is alive, and any pod's reaper puts back what a lapsed worker held.
- The queue is at-least-once, and a command is not idempotent, so the executor records that a command started. A repeat
  is re-run only if the command just reads and answers; anything else is dropped and the user is told. A command claimed
  more than three times is dropped.
- Teardowns are recorded in a Redis set until they finish, so a restarted pod redoes the ones it was in the middle of.

**What is not safe yet.** There is **no per-guild lock in Redis**: with one replica, the guild's worker task is what
serializes its commands. With two pods, both can run commands for the same guild at once, which is also what happens
during a rolling update until the old pod has drained. Making it safe would mean making the claim itself per guild (a lease on the
guild, the way the dispatcher holds a lane), so one pod at a time serves a guild. That is not built.

**Sharding.** There is no shard function in this pod and none is planned yet. The queue is already keyed by guild, so
`shard_of(guild_id)` would apply to it the way it does to the dispatcher's lanes, but that is a design for when the pod
is taken up, not something in the code. Queue gauges polled from shared Redis should be aggregated with `max`, not `sum`
([More than one replica](../monitoring/metrics_reference.md#more-than-one-replica)).

## Telemetry

[Commands telemetry](../monitoring/telemetry/commands.md) lists the spans, metrics and logs the pod emits.
