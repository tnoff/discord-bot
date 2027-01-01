# MessageDispatcher

`MessageDispatcher` is the sole worker of the standalone `discord-dispatcher`
pod (`discord_dispatcher/workers/message_dispatcher.py`) — not a cog, and
not part of `discord_gateway`'s process. It serialises Discord API calls per
guild, applies retry logic, and deduplicates rapid-fire mutable message
updates, all for the gateway, the commands pod and the broker reaching it over HTTP via
`HttpDispatchClient`.

This page is the full reference for the worker itself. For the download bundle the
broker builds on top of it (its rows, pagination and lifecycle), see
[Download bundle messages](../cogs/music/bundles.md).

## Why it exists

Discord rate-limits API calls per guild. Without coordination, cogs compete for
the same rate-limit buckets:

- Music sends/edits progress messages at high frequency during downloads.
- Markov issues channel history reads. The delete-messages loop runs in the dispatcher itself (see [delete_messages.md](../cogs/delete_messages.md)).

`MessageDispatcher` solves this with **one Redis-backed priority work queue per
guild** (a lane: a sorted set, scored by priority and timestamp). A guild's lane is
served by **one worker at a time**, so Discord never sees two requests for a guild
at once, however many workers and pods run, and a guild that is slow or retrying
holds up only itself. The queue is in Redis, not an in-process
`asyncio.PriorityQueue`, since the whole point is that this runs in a pod separate
from every caller. Every Discord API call goes through a guild's lane and drains in
priority order.

### How a worker is given a guild

- `lane:{shard}:{guild}`: the guild's work items. An item that names no guild
  (`guild_id` or `params.guild_id`) goes in lane `0`, which is served the same way.
- `ready:{shard}`: the guilds that have work and no worker, scored by each guild's most
  urgent item. A worker `BZPOPMIN`s from it, so the guild with the most urgent work goes
  next, and popping a guild *is* claiming it: no other worker is given that guild until it
  is put back.
- The worker takes the lane's most urgent item and runs it, retries included, then
  releases the guild: back into `ready` if its lane still has work. Taking one item per
  turn means a guild with a long backlog does not starve the others.
- `serving:{shard}:{guild}` marks a held guild. It lasts a minute and is refreshed while
  the item runs, so a worker that dies does not hold its guild for long. Its value is a
  *hold token* (`{pod_id}:{random}`), new on every take. Refresh and release compare it
  first, so a worker whose hold lapsed (a long stall, a Redis blip) cannot extend or delete
  the hold of the worker that took the guild after it. The same holds for the per-bundle
  execution lock. In the worst case an item that outlives its hold still runs twice; the
  token only stops that from spreading to the next holder.
  The take itself refuses a guild that is already held: popping a guild from `ready` and
  taking it are two steps, and `recover()` can put the guild back in `ready` between them,
  so the first take to run holds the guild and the other takes nothing.
- `inflight:{shard}:{guild}` holds the item the worker took (member, score, payload) until
  `release` deletes it, so a take is not the only copy: a worker killed mid-item (OOM, node
  loss) costs a repeat, not the item. `recover()` puts the item back in its lane once the
  hold has lapsed. This makes delivery at-least-once: a send whose Discord call landed
  before the kill can appear twice. An item taken three times without finishing is dropped
  and logged as an error, so one that kills its worker does not loop (`deliveries:{member}`
  counts the takes, and is deleted on release).
- `RedisDispatchQueue.recover()` (run at start, then periodically) puts back a guild a dead
  worker left out of `ready`, the item a dead worker had in flight, and moves into lanes
  anything a pod from before the per-guild queues left in `queue:{shard}`.

## Priority levels

| Priority | Value | Redis score range | Used for |
|----------|-------|--------------------|----------|
| HIGH | 0 | `0 + ms` | Mutable bundle updates (music queue display) |
| NORMAL | 1 | `10¹² + ms` | One-off sends, message deletes |
| LOW | 2 | `2×10¹² + ms` | Background reads (channel history, fetch_message) |

Lower score is served first, within a guild's lane and, in `ready`, across guilds.

## Work item types

Work items are plain dicts enqueued under a member key whose prefix says
which handler processes them (`discord_dispatcher/workers/message_dispatcher.py`,
`_MEMBER_*` constants) — there are no `_MutableSentinel`/`_ImmutableItem`/
`_SendItem`/`_ReadItem` classes any more:

| Member prefix | Priority | Description |
|------|----------|-------------|
| `mutable:` | HIGH | Triggers flush of a mutable bundle update |
| `remove:` | HIGH | Removes a mutable bundle |
| `send:` | NORMAL | Plain text channel send with optional `delete_after` |
| `delete:` | NORMAL | Single message deletion |
| `update_channel:` | HIGH | Moves a mutable bundle to a new channel |
| `fetch_history:` | LOW | Channel history fetch (fire-and-forget; result polled separately) |
| `fetch_emojis:` | LOW | Guild emoji fetch (fire-and-forget; result polled separately) |

## Public API

### `update_mutable(key, guild_id, content, channel_id, sticky=True, delete_after=None)`

Queue a mutable bundle update. Rapid-fire calls for the same `key` collapse: only
the latest `content` is kept and only one sentinel is ever in the queue per key at
a time.

- `key` — unique string identifying the bundle (e.g. `play_order-{guild_id}`)
- `guild_id` — guild to route through
- `content` — list of strings, one per Discord message
- `channel_id` — channel to send to (required on first call for a new key)
- `sticky` — if `True`, messages are re-sent at the bottom of the channel when
  other messages appear below them
- `delete_after` — seconds after which messages are deleted; bundle is also
  removed from the dispatcher after a single dispatch (ephemeral bundle). The
  delete is scheduled by the dispatcher itself, see
  [Delayed deletes](#delayed-deletes-delete_after)

### `remove_mutable(key)`

Delete all Discord messages managed by `key` and remove the bundle. Deletions
are fire-and-forget.

### `update_mutable_channel(key, guild_id, new_channel_id)`

Move a mutable bundle to a different channel. Immediately deletes messages from
the old channel (fire-and-forget) then re-queues with the new channel.

### `send_message(guild_id, channel_id, content, delete_after=None, allow_404=False)`

Enqueue a plain text send at NORMAL priority. The dispatcher resolves the channel
at call-time via `bot.get_channel()`.

### `delete_message(guild_id, channel_id, message_id, span_context=None)`

Enqueue a single message deletion at NORMAL priority.

## Mutable bundles

A `MessageMutableBundle` tracks the live Discord message objects for a given key.
On each flush the dispatcher:

1. Checks whether existing messages are still at the bottom of the channel
   (sticky check).
2. Computes a minimal diff: edit messages whose content changed, delete surplus
   messages, send new messages for additions.
3. Updates internal `MessageContext` references with the newly sent `Message`
   objects so future flushes can edit rather than re-send.

Bundles are created lazily on the first `update_mutable` call for a key and live
until `remove_mutable` is called (or the bundle has `delete_after` set).

### Minimizing API calls

The diff is what keeps a bundle that changes often from costing a send and a delete per change
(`MessageMutableBundle.get_message_dispatch`, in `discord_dispatcher/workers/message_dispatcher.py`):

- **Edit, do not resend.** New content is matched against the messages the bundle already holds
  (`_match_existing_message_content`). A message whose content and `delete_after` are unchanged costs no call. A changed one is
  one edit, where delete-and-send would be two.
- **Delete only the surplus.** When the new content has fewer messages than the bundle holds, the unmatched messages at the end
  are deleted and the rest are edited to the new content. A bundle that shrinks from five messages to three costs two
  deletes and the edits, not five deletes and three sends. When it grows, the extra messages are sent.
- **Resend only when pushed up.** A sticky bundle (`sticky=True`) is meant to stay at the bottom of the channel. Before a flush,
  `should_clear_messages` compares the bundle's last message ids with the channel's recent history, and only when something else
  has been posted below it does the bundle delete and resend itself. Otherwise it edits in place.

## Delayed deletes (`delete_after`)

`delete_after` is never passed to discord.py. discord.py implements it as an
in-memory `sleep` + delete task, so a dispatcher restart inside the delay window
lost the delete and the message stayed in the channel (#1115). The dispatcher
owns the schedule instead (`discord_dispatcher/workers/delete_schedule.py`):

1. After a send or edit with `delete_after`, the dispatcher records the message
   in a Redis sorted set (`discord_bot:delete_after:due`, member
   `guild:channel:message`, scored by due time). Sending or editing the same
   message again with a new `delete_after` replaces its entry. An ephemeral
   bundle is still dropped from the bundle store right away; the schedule holds
   the message ids from then on.
2. Every dispatcher pod runs a sweeper (every 5 seconds) that claims due entries
   and queues each as a `scheduled_delete:` item in its guild's queue, where a
   worker deletes it in turn with that guild's other requests (a delete still
   queued when its lease runs out is claimed again but queued once, and keeps the
   attempt count it was queued with). The claim is one Lua script using Redis's clock: it returns
   due entries and pushes each one 60 seconds into the future (a lease), so two
   pods never both claim an entry and a pod that dies mid-delete has the entry
   retried after the lease.
3. A delete that succeeds, or returns 404 (already gone), removes the entry. One
   that fails (403, or 5xx beyond the retry helper's own retries) stays leased and
   is retried after the lease, up to 5 claims, then dropped with an error log.
   An explicit `delete_message` for the same message cancels its entry.

Deletes land within about one sweep interval of their due time, not on the exact
second. The only window that can still lose a delete is a crash between Discord
returning the new message id and the schedule write.

## Using the dispatcher from a cog

A cog never calls the Public API above directly — `CogHelperBase` wraps it
in `dispatch_message`/`dispatch_delete`/
`dispatch_channel_history`/`dispatch_guild_emojis`, so individual cogs stay
free of direct `async_retry_discord_message_command` imports. See
[Dispatch helpers](../cogs/writing_a_cog.md#dispatch-helpers) for the method
signatures and examples.

## Observability

### Traces

Each dispatch type emits an OpenTelemetry span:

| Span name | Attributes |
|-----------|------------|
| `message_dispatcher.process_mutable` | `key`, `discord.guild` |
| `message_dispatcher.immutable` | `discord.guild` |
| `message_dispatcher.send` | `discord.channel`, `discord.guild` |
| `message_dispatcher.fetch` | `discord.guild` |

### Metrics

| Metric | Description |
|--------|-------------|
| `heartbeat{background_job="message_dispatcher"}` | `1` while the worker pool is completing dequeue cycles ([loop health](../monitoring/loop_health.md)) |
| `queue_depth{queue="dispatch", state="waiting"}` | Work items stored in the guild queues and not yet taken |
| `queue_depth{queue="dispatch", state="held"}` | Guilds a worker is serving (one item in flight each) |
| `queue_oldest_wait_seconds{queue="dispatch"}` | How long the longest-waiting item has waited. One stuck guild shows here while the depth stays small |
| `queue_depth{queue="delete_schedule", state="waiting"}` | Scheduled deletes past due and not yet claimed. A delete scheduled for later is not counted |
| `queue_oldest_wait_seconds{queue="delete_schedule"}` | How far past due the oldest of those is |
| `worker_healthy{worker="dispatch_metrics"}` | `1` while the depth poller is refreshing (every 15 s) |

There is no guild label (a guild id is unbounded). The gauges are polled into cached values, so a slow Redis never blocks the export.

### Logging

All messages use the `message_dispatcher` logger at `DEBUG` level except warnings
(channel not found, message truncation) which use `WARNING`.

## HA mode: HTTP dispatch server

In a multi-pod deployment, cog pods forward all dispatch calls to a dedicated
dispatcher pod over HTTP. The dispatcher pod owns the Discord REST surface (it logs in with the bot
token but opens no gateway connection; the gateway pod holds that) and processes
work from a shared Redis sorted-set queue.

### How it works

```
Cog pod(s)                          Dispatcher pod(s)
──────────────────────────          ──────────────────────────────────────
HttpDispatchClient                  DispatchHttpServer (port 8082)
  .send_message()  ──POST──►  /dispatch/send        ──► push onto the guild's lane in Redis
  .update_mutable()──POST──►  /dispatch/update_mutable──► push onto the guild's lane in Redis
                                         │
                                         │  worker (×dispatch_worker_count) is given a guild:
                                         │  BZPOPMIN on ready:{shard}, takes the lane's most urgent item
                                         ▼
                               MessageDispatcher._process_*_redis()
                                    executes Discord API call

For awaitable fetches (history, emojis):

HttpDispatchClient                  DispatchHttpServer
  ──POST──►  /dispatch/fetch_history ──► enqueue; returns {request_id}
  ──GET──►   /dispatch/results/{id}  ──► 202 (pending) | 200 (result ready)
  [polls with exponential backoff, 0.5s–10s, 300s timeout]
```

Fire-and-forget calls (`send_message`, `update_mutable`, etc.) POST and do not wait for Discord. The server
enqueues to Redis and returns 202 only once the item is queued, so a caller that waits for the answer before its
next call is ordered behind this one (`HttpDispatchClient` does that per guild). A write that fails is a 5xx, which
the client retries; it is not dropped behind a 202.

Fetch calls (`fetch_history`, `fetch_emojis`) POST to receive a `request_id`,
then poll `GET /dispatch/results/{request_id}` until the worker stores the result
in Redis and the poll returns 200.

### Configuration

**Dispatcher pod** — runs `DispatchHttpServer` and `MessageDispatcher` workers:

| Field | Default | Description |
|-------|---------|-------------|
| `general.dispatch_server.host` | `0.0.0.0` | Bind address for the HTTP server |
| `general.dispatch_server.port` | `8082` | Port for the HTTP server |
| `general.redis_url` / `general.redis_sentinel` | (one required) | Redis connection |
| `general.dispatch_process_id` | auto UUID | Pod identifier used in Redis lock keys |
| `general.dispatch_shard_id` | `0` | The shard this pod serves. Must be below `dispatch_shard_count` |
| `general.dispatch_shard_count` | `1` | How many shards the dispatcher is split into. See [Sharding](#sharding) |
| `general.dispatch_worker_count` | `2` | Number of worker coroutines. A guild's queue is served by one at a time, so this is how many guilds are served at once |

**Bot/cog pods** — forward all dispatch calls to the dispatcher over HTTP:

| Field | Default | Description |
|-------|---------|-------------|
| `general.dispatch_http_url` | (required) | Base URL of the dispatcher pod (e.g. `http://dispatcher:8082`). There is no in-process fallback: `discord_gateway/cli/bot.py::run()` raises `DiscordBotException` at startup if this is unset. |

#### Dispatcher container config (`discord.dispatcher.cnf`)

```yaml
general:
  discord_token: "YOUR_TOKEN"
  redis_url: "redis://redis:6379/0"
  dispatch_server:
    host: 0.0.0.0
    port: 8082
  dispatch_process_id: "dispatcher"
  dispatch_shard_id: 0
  dispatch_shard_count: 1
  dispatch_worker_count: 2
  monitoring:
    health_server:
      enabled: true
      port: 8080
  include:
    default: false
    message_dispatcher: true
```

The bot pod's full config (`dispatch_http_url` alongside `database_http_url` and `commands_http_url`,
the cog `include` list, etc.) isn't repeated here — see [HA
architecture](gateway.md#example) for the complete example and
[Setup](../setup.md#docker-compose) for the full multi-pod setup.

### Sharding

With `dispatch_shard_count` above 1 the dispatcher is split by guild, for scale and isolation. Nothing needs it today:
the default of 1 is one shard, and every key and behaviour is as described above.

- A guild's shard is `(guild_id >> 22) % dispatch_shard_count`, Discord's own function (`discord_core.utils.sharding.shard_of`).
  An item that names no guild goes to shard 0.
- Every dispatcher pod still accepts every request, because the HTTP server is stateless. It puts the item on the lane of
  the item's guild in that guild's shard, whichever shard the pod serves. The delete sweeper does the same for a due delete.
- A pod serves only its own shard (`dispatch_shard_id`): it takes lanes from `ready:{its shard}` and runs `recover()` over
  its shard's keys. Run one Deployment per shard, each with its own `dispatch_shard_id` and the same `dispatch_shard_count`.
- Results, execution locks, tombstones and bundle notes are not per guild, so any pod can post a request and read its result.
- Every pod's queue-depth gauges cover every shard, so `max by (queue, state)` across pods is still the dispatcher's depth.
- Changing the count moves guilds between shards. Items already queued under the old count stay in the shard they were put
  in until they are served, so change it when the queues are empty, and give every pod the same value.
- A pod whose `dispatch_shard_id` is not below `dispatch_shard_count` refuses to start.

### Redis keys used by the dispatcher

| Key pattern | Structure | TTL | Description |
|-------------|-----------|-----|-------------|
| `discord_bot:dispatch:lane:{shard_id}:{guild_id}` | Sorted Set | None | One guild's work queue (`0` for items naming no guild); score = `priority×10¹²+timestamp_ms` |
| `discord_bot:dispatch:ready:{shard_id}` | Sorted Set | None | Guilds with work and no worker; score = that guild's most urgent item |
| `discord_bot:dispatch:serving:{shard_id}:{guild_id}` | String (hold token) | 60 s, refreshed by the holder | A worker is serving this guild |
| `discord_bot:dispatch:inflight:{shard_id}:{guild_id}` | Hash (member, score, payload) | 1 day | The item a worker took and has not finished |
| `discord_bot:dispatch:deliveries:{member}` | Integer | 1 day | Takes of an item that never finished |
| `discord_bot:dispatch:queue:{shard_id}` | Sorted Set | None | The one queue every guild used to share; only drained now (`recover()`) |
| `discord_bot:dispatch:payload:{member}` | String (JSON) | 1 day | Work item payload |
| `discord_bot:dispatch:result:{request_id}` | String (JSON) | 1 day | Completed fetch result |
| `discord_bot:dispatch:executing:{bundle_key}` | String (hold token) | 30 s | Per-bundle execution lock, released only by its holder |
| `discord_bot:dispatch:tombstone:{bundle_key}` | String | 300 s | A removed bundle's key, so a trailing update served by any pod does not re-create it (written by the pod that served the removal; each pod reads its own tombstones first) |
| `discord_bot:dispatch:bundle_guild:{bundle_key}` | String (guild id) | 1 h | The guild a bundle was last updated for, so any pod can route its removal (written when an update is queued; a removal reads this pod's own note first) |
| `discord_bot:bundle:{bundle_key}` | String (JSON) | 1 day | Persisted mutable bundle state |

### HttpDispatchClient

`HttpDispatchClient` (`discord_core/clients/http_dispatch_client.py`) is the
client side of the dispatcher's HTTP API: it offers the cogs the same
fire-and-forget methods `MessageDispatcher` serves, plus `submit_request` and
`register_cog_queue` for the fetches. `MessageDispatcher` has no in-process client
role of its own. It is what `discord_gateway/cli/bot.py::run()` injects into every cog as
`self.dispatcher`.

| Method | Behaviour |
|--------|-----------|
| `update_mutable(...)` | Fire-and-forget POST |
| `remove_mutable(key)` | Fire-and-forget POST |
| `update_mutable_channel(...)` | Fire-and-forget POST |
| `send_message(...)` | Fire-and-forget POST |
| `delete_message(...)` | Fire-and-forget POST |
| `submit_request(FetchChannelHistoryRequest)` | Awaitable; polls result endpoint |
| `submit_request(FetchGuildEmojisRequest)` | Awaitable; polls result endpoint |
| `register_cog_queue(cog_name)` | Returns an `asyncio.Queue` for result delivery |

`start()` and `stop()` are no-ops (no background poller — polling is per-request).

## Request flow

### Fire-and-forget (send, delete, mutable updates)

1. Cog calls e.g. `self.dispatch_message(guild_id, channel_id, 'text')`.
2. `self.dispatcher` (injected as an `HttpDispatchClient`) creates an async task
   that POSTs `{"guild_id": ..., "channel_id": ..., "content": ...}` to
   `POST /dispatch/send` on the dispatcher pod.
3. `DispatchHttpServer` extracts W3C traceparent from headers, pushes the
   payload onto the guild's lane in Redis (and marks the guild ready), and returns 202.
4. A worker on the dispatcher pod is given that guild (`BZPOPMIN` on the shard's
   `ready` set; see [How a worker is given a guild](#how-a-worker-is-given-a-guild)),
   takes the lane's most urgent item, routes it by member prefix, and calls the appropriate
   `MessageDispatcher` method, which issues the Discord API call with retry.

The cog does not wait for the Discord call to complete.

### Awaitable fetches (channel history, guild emojis, guild roles)

1. A cog, or one of the commands pod's loops, submits a `FetchChannelHistoryRequest`
   via `submit_request`.
2. `HttpDispatchClient` POSTs to `POST /dispatch/fetch_history`.
3. The server computes a stable `request_id` (SHA-256 of params), enqueues the
   fetch, and returns `{"request_id": "<hex>"}` with 202.
4. `HttpDispatchClient._poll_result()` polls
   `GET /dispatch/results/{request_id}` with exponential backoff
   (0.5 s base, 10 s max, 300 s timeout).
5. A Redis worker executes the history fetch, stores the result in Redis
   under `discord_bot:dispatch:result:{request_id}` (TTL 1 day), and the next
   poll returns 200 with the result body.
6. `HttpDispatchClient` decodes the result and delivers it to the cog's result
   queue (registered via `register_cog_queue`).

The `role` commands use the same submit-and-poll shape for four more fetches —
`fetch_roles`, `fetch_member`, `fetch_role_members` and `change_member_role` —
through `HttpGuildRolesClient`, which awaits the polled result instead of
queueing it. Because `request_id` is a hash of the body and a result is kept for a
day, each of these requests carries a fresh `call_id` that goes into the hash:
without it a second `role add` for the same member and role would be answered
with the first one's stored outcome and never reach Discord. Listing a role's
members pages the guild's members over REST, which needs `members` in the
dispatcher's `general.intents` (the dispatcher opens no gateway connection, so
this costs nothing there).

### Mutable bundle deduplication across pods

Mutable bundles (e.g. the music queue display) must not be updated concurrently
by two workers on different pods. The dispatcher uses a per-bundle Redis lock:

```
acquire SET NX discord_bot:dispatch:executing:{bundle_key} = token  (TTL 30 s)
    ↓ acquired
execute bundle flush
    ↓
release DEL discord_bot:dispatch:executing:{bundle_key}  only if it still holds token
```

If the lock is already held, the worker re-enqueues the sentinel at HIGH
priority and moves on. The lock TTL of 30 s is a safety net — if a pod dies
mid-execution, the lock expires and another pod can proceed within 30 s.

Bundle state is persisted to Redis (`discord_bot:bundle:{bundle_key}`, TTL 1 day)
after each flush, and loaded back on dispatcher startup so mutable messages
survive pod restarts.

## Architecture notes

- Workers are started lazily on the first work item for a guild and exit
  automatically when the shutdown event is set and the queue drains.
- `bot.get_channel()` and `bot.get_guild()` are O(1) lookups into discord.py's
  gateway-fed internal cache. The dispatcher closes over `channel_id` integers
  and resolves them at call-time, so there is no stale object concern.
- Content longer than 2000 characters is truncated to 1900 before sending and a
  `WARNING` is logged.
