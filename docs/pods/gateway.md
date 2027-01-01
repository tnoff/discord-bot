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
| after the drain | the cogs unload, then the bot closes, which ends the connection. The music cog cleans up every active guild first (it stops the state machine, sends a shutdown message and cancels the player task; each guild's play queue stays in the broker for the next gateway), cancels its own loops, and removes its temporary directories. This is at most 45 s. A cog that fails to unload is logged and does not stop the others |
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

Every key the pod reads, required or optional, with its default, generated from the module docstring of `discord_gateway/cli/bot.py`. What every pod reads is in [What pods share](common.md#configuration-every-pod-reads).

<!-- BEGIN GENERATED(config-reference) by tests/checks/test_config_reference.py. Do not edit this block by hand.
     Regenerate with: UPDATE_CONFIG_REFERENCE=1 pytest tests/checks/test_config_reference.py -->

```
Configure with:
    general.discord_token     — Discord bot token (required; see
                                require_discord_token)
    general.dispatch_http_url — Dispatcher pod URL; cogs route all outbound
                                messages through it (required — raises
                                DiscordBotException if missing)
    general.commands_http_url — Commands pod URL; the command stubs forward to it (required —
                                raises DiscordBotException if missing)
    general.include           — which optional cogs to load (markov, urban, music, role;
                                default and message_dispatcher default on) — see IncludeConfig.
                                delete_messages has no cog here: the dispatcher runs it
    general.intents           — extra discord.py Intents to enable beyond
                                Intents.default()
    general.rejectlist_guilds — guild IDs the bot leaves on sight (on_ready)
    general.monitoring        — optional OTLP / health-server config
    music.*                   — Music cog, see docs/cogs/music.md
    markov.*                  — Markov cog (read by the commands pod), see docs/cogs/markov.md
    role.*                    — RoleAssignment cog (read by the commands pod), see docs/cogs/role.md
    urban.*                   — UrbanDictionary cog, see docs/cogs/urban.md
    delete_messages.*         — read by the dispatcher pod, see docs/cogs/delete_messages.md
```

<!-- END GENERATED(config-reference) -->

### Example

```yaml
general:
  discord_token: "YOUR_TOKEN"      # gateway connection
  dispatch_http_url: "http://dispatcher:8082"   # all dispatch calls go here
  commands_http_url: "http://commands:8086"     # forwarded commands go here
  include:
    default: true
    markov: true
    music: true
    role: true
music:
  broker_client: {url: "http://broker:8081"}    # the only music client the gateway holds
```

The gateway's `include` decides which command stubs it loads; the commands pod's
`include` decides which loops run. `delete_messages` is not a cog any more, and
not a commands-pod loop either: the dispatcher runs it, switched on by its own
`delete_messages` section.

`dispatch_http_url` activates `HttpDispatchClient`, and `discord_gateway/cli/bot.py`
refuses to start without it — equally for `commands_http_url`, which
activates `HttpCommandsClient`. The gateway takes no `database_http_url`. There is no longer an
in-process fallback to fall back *to*: the single-process entrypoint that
built a local `MessageDispatcher` was retired, and the bot's own database
engine went with the same migration, so a missing URL is a startup
error rather than a quiet mode switch. `message_dispatcher` is not a valid
`include` key on this pod — `MessageDispatcher` is the separate dispatcher
pod's own worker, not one of `POSSIBLE_COGS`.

### Running it

```bash
discord-gateway /path/to/config.yml
```

`discord_token` alone is not enough to start: `run()` also requires `dispatch_http_url` and `commands_http_url` (the
`discord-dispatcher` and `discord-commands` pods) and raises `DiscordBotException` if either is missing. There is no
standalone mode. The gateway holds no database client, so it takes no `database_http_url`.

```yaml
general:
  discord_token: YOUR_TOKEN_HERE
  dispatch_http_url: "http://dispatcher:8082"
  commands_http_url: "http://commands:8086"
```

### Include cogs

The other six pods have no cogs. The "common" cog with some
basic functions will be included by default, the rest are opt-in
```
---
general:
  discord_token: blah-blah-blah-discord-token
  include:
    music: true
    markov: true
    urban: true
    role: true
```

### Intents

Intents govern the Discord gateway connection, which only
the bot pod opens. Certain cogs and functions will require different
"intents" to be setup in the config, and enabled in your developer portal. You can read more about
that [here](https://discordpy.readthedocs.io/en/stable/intents.html).

You can find a list of intents
[here](https://discordpy.readthedocs.io/en/stable/api.html?highlight=intents#discord.Intents)
as well.

You can set intents in the config like so

```
intents:
  - members
```

### Removing the bot from a server

`rejectlist_guilds` is a shared config field every pod's schema accepts, but only the gateway's connection enforces it,
on `on_ready`. Setting it on another pod's config has no effect. Use it to remove the bot from a server if you cannot
remove it yourself; it takes effect on the gateway's next restart.

```yaml
general:
  rejectlist_guilds:
    - 123450501850  # Guild ID as integer (unquoted)
```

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
