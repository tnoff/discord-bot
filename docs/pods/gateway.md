# Gateway pod

`discord-gateway` is the only pod with a Discord gateway connection. It receives every event and every command, and it is
the only one that joins voice. It does **not** run the commands: its cogs are stubs that parse a command with discord.py and
forward it to the [commands pod](commands.md). It keeps no database engine and serves no HTTP API of its own beyond the
health server on 8080.

The music cog is where the gateway does real work: the voice players, and the loops that carry out requests other pods leave
for it. What every pod shares is in [What pods share](common.md).

## What it runs

Entry point: `discord_gateway/cli/bot.py`.

| `PodSpec` field | The gateway's |
|---|---|
| `redis_manager` | none |
| `health_server` | `HealthServer` (`discord_gateway/servers/health_server.py`), when enabled |
| `servers` | none |
| `contexts` | the discord.py `Bot` |
| `on_start` | adds the cogs to the bot |
| `workers` | the music cog's jobs (below) and the `bot` connection |
| `after_drain` | unloads the cogs, then closes the bot |
| `closers` | the dispatcher client and each cog's broker and commands clients |
| `advance_running` | **false**: the pod is not ready until the bot is |

The cogs (`discord_gateway/cogs/`) are `general`, `markov`, `role`, `urban` and `music`, plus a command error handler.
`general.include` chooses the optional ones. All of them forward through `HttpCommandsClient`, with one attempt and a short
accept timeout, because a command is not idempotent. The music cog contributes the pod's own workers:
- **`cleanup_players`** checks the guild players and leaves a voice channel with no members.
- **`process_gateway_intents`** polls the broker for **gateway intents**, the inbox through which other pods ask the
  gateway to do something only it can: join voice, stop, move the status messages, wake a player. The gateway never receives
  a call from another pod, so the pod graph stays acyclic.
- **`resume_player_sessions`** runs once, after the bot is ready, and rejoins and resumes any guild that was playing when the
  bot went down. It is unwatched and not essential: a session that cannot be resumed is logged and does not take the live
  connection down.
- **`bot`** is the Discord connection itself. It is watched like any worker: healthy while the bot is connected and ready, so
  a reconnect that drags on goes stale instead of reading healthy.

## Lifecycle

| Phase | What happens here |
|---|---|
| STARTING | the bot connects; the cogs are added; the loops start |
| RUNNING | moved by `on_ready`, not by the runner: `/ready` is false until the bot is connected. It advances only from STARTING, because `on_ready` fires again on every reconnect |
| DRAINING | the loops stop first, each finishing the run it is on, with the connection still up (an intent being carried out joins a voice channel through it) |
| after the drain | the cogs unload (players are cleaned up through the broker; at most 45 s), then the bot closes, which ends the connection |
| CLOSING | the clients close |

If the connection ends without being asked to, the `bot` worker raises, the pod drains and closes, and the process exits
non-zero so the kubelet restarts it.

## Health

`HealthServer` checks the Discord connection (`is_ready` and not closed) for both probes, plus loop health, and it asks no
peer: a readiness probe that fails when a peer is down would take the gateway out of service for a problem it cannot fix. A
peer being down shows up where it matters instead. The music loops re-arm instead of stalling on an unreachable peer
([Peer outages](../monitoring/loop_health.md#peer-outages)), and a command forwarded to an unreachable commands pod is answered
with "Commands are unavailable right now". See [Health server](../monitoring/health_server.md).

## Configuration

| Key | Meaning |
|---|---|
| `general.discord_token` | required |
| `general.dispatch_http_url`, `general.commands_http_url` | required: the pod refuses to start without either |
| `general.include` | which optional cogs load |
| `general.intents` | extra discord.py intents beyond the defaults |
| `general.rejectlist_guilds` | guilds the bot leaves on sight |
| `music.*` | the music cog, see [Music](../cogs/music.md) |

## Scaling

**Today:** one replica, and a **Recreate** rollout. That is deliberate: two gateway pods would connect to Discord twice and
double-join voice, so a roll is a short outage rather than an overlap. The termination grace period is 75 s, long enough for
the cogs to unload and for the pod to leave voice and close its session.

**Why it does not scale like the others.** The gateway's work is the Discord connection and the voice players, and neither is
split by replica. More gateway pods would need Discord's own gateway sharding, which the pod does not use: it builds a plain
`Bot`, with no shard count or ids. Gateway sharding is a later item in #1431, and separate from the dispatcher's and the
db's guild sharding.

**What this means for the rest.** Everything the gateway used to do that could be moved has moved: commands to the commands
pod, message sends to the dispatcher, play records and download hand-off to the broker. What is left is the connection and
voice. A better restart story (the pod holds the only voice connections) is tracked in
[#1264](https://github.com/tnoff/discord-bot/issues/1264).

## Telemetry

[Gateway telemetry](../monitoring/telemetry/gateway.md) lists the spans, metrics and logs the pod emits.
