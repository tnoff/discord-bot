# Dispatcher pod

`discord-dispatcher` owns the Discord REST surface. Every message the bot sends, edits or deletes, and every history,
emoji or role fetch, is a call to this pod's HTTP server. It logs in with the bot token but opens no gateway
connection (the [gateway](common.md) pod holds that), and it has no database. What it queues lives in Redis, so a
restart or a second pod loses nothing.

How a request becomes a Discord call, the priority levels, mutable bundles and delayed deletes are in
[MessageDispatcher](../message_dispatcher.md). This page is the process around it. What every pod shares is in
[What pods share](common.md).

## What it runs

Entry point: `discord_dispatcher/cli/dispatcher.py`. It builds a `PodSpec` with:

| `PodSpec` field | The dispatcher's |
|---|---|
| `redis_manager` | started first, closed last |
| `health_server` | `DispatchHealthServer`, when `monitoring.health_server.enabled` |
| `servers` | `DispatchHttpServer` on 8082 (`general.dispatch_server`) |
| `contexts` | the discord.py `Bot`, entered so its loop exists and closed when the pod closes |
| `on_start` | `bot.login(token)`, then `MessageDispatcher.start` |
| `workers` | `message_dispatcher` (unwatched; see below) and the `dispatch_metrics` poller |
| `after_drain` | `MessageDispatcher.stop` |

`MessageDispatcher.start` starts the pod's own tasks:
- **Queue workers**, `general.dispatch_worker_count` of them (default 2). Each takes a guild from the shard's `ready`
  queue, runs that guild's most urgent item, retries included, and hands the guild back. A guild is served by one worker
  at a time, so the count sets how many guilds are served at once.
- **The delete sweeper**, which every 5 seconds claims due `delete_after` deletes and runs them. A claim is leased for
  60 seconds, so a pod that dies mid-delete has it retried.
- **The delete-messages scan**, only when the `delete_messages` section is configured (see
  [Delete Messages](../delete_messages.md)).

Before the workers start, and then every 30 seconds, a worker runs `recover()`: it puts back a guild whose worker died
and an item a dead worker had in flight (delivery is at-least-once).

## Lifecycle

| Phase | What happens here |
|---|---|
| STARTING | Redis starts; the bot logs in; the dispatcher recovers stranded work and starts its tasks; the servers bind |
| RUNNING | the HTTP server and the health server are accepting. There is no `on_ready`: logged in with the server up is as ready as this pod gets |
| DRAINING | the HTTP server refuses new requests; `MessageDispatcher.start_draining` makes the workers dequeue no more, and each finishes the item it is on |
| after the drain | `MessageDispatcher.stop` flushes the accepted-but-unqueued enqueues (5 s budget), waits for the workers (30 s, then cancels them), and cancels the sweeper and the scan |
| CLOSING | the bot is closed, then Redis |

The order is the point. A request the server accepted is a 202 for work `send_message` fires into a detached task, so
`stop` has to flush those after the last request has landed and before Redis closes, and the bot has to stay logged in
because the item a worker finishes sends through it. A worker cancelled at the end of its budget puts its item back
itself. What the sweeper had claimed is picked up by the next pod when the lease runs out.

## Health

`DispatchHealthServer` is a `RedisPingHealthServer`: `/health` fails while Redis does not answer in 0.8 s or a loop has
stalled, and `/ready` also needs the pod RUNNING and the HTTP server bound ([Health server](../monitoring/health_server.md)).

Loop health: the dispatcher registers its worker pool as `message_dispatcher` (the pool is healthy while any worker is
making progress, and an idle dequeue counts), so the runner starts that `Worker` with `watched=False`. The
`dispatch_metrics` poller is watched, with a slow-cadence window.

## Configuration

| Key | Meaning |
|---|---|
| `general.discord_token` | the bot token, for outbound REST |
| `general.redis_url` / `general.redis_sentinel` | required; the pod refuses to start without one |
| `general.dispatch_server` | `{host, port}`; default `0.0.0.0:8082` |
| `general.dispatch_worker_count` | queue workers per pod; default 2 |
| `general.dispatch_shard_id`, `dispatch_shard_count` | the shard this pod serves, and how many there are; see [Sharding](../message_dispatcher.md#sharding) |
| `general.dispatch_process_id` | this process's worker id; default a random uuid |
| `delete_messages.*` | turns on the delete-messages scan |

## Telemetry

[Dispatcher telemetry](../monitoring/telemetry/dispatcher.md) lists the spans, metrics and logs the pod emits.
