# Commands: flow and queue

How a command gets from the gateway to the commands pod and is run. The pod's lifecycle, health and configuration are in [Commands pod](commands.md).

`discord-commands` (`discord_commands`) runs the logic behind the gateway's
commands (#1030). It has no Discord connection and no Discord token: the
gateway parses a command with discord.py, forwards it, and the commands pod
runs it and replies through the dispatcher.

1. A command stub in `discord_gateway/cogs/` builds a `CommandEnvelope` (who
   sent it, from which channel, in which voice channel, holding which roles)
   and the command's typed arguments, and calls
   `CogHelperBase.forward_command`.
2. `HttpCommandsClient` POSTs `POST /commands/{command}` to the commands pod
   (`general.commands_http_url`) — **one attempt**, with a 3 s accept timeout.
   A command is not idempotent (`play` twice queues twice), so nothing
   retries it.
3. The pod validates the arguments against the command's model
   (`discord_core/types/command_args.py`), puts the command on its guild's
   Redis list and answers **202** — durably queued, not run. If Redis cannot
   take it the pod answers 5xx, so the gateway tells the user "Commands are
   unavailable right now" and nothing is left half-queued.
4. `CommandExecutor` runs each guild's commands one at a time, in arrival
   order, with one worker task per guild, so a slow command in one guild holds
   up no other. A command that raises is logged and its span marked as an
   error; the guild's next command still runs.
5. The command replies through the dispatcher
   (`POST /dispatch/send`), exactly as a gateway cog would.

## The command queue

The accepted commands live in Redis (`discord_commands/workers/command_claims.py`,
#1427), not in the pod's memory, so a pod that dies with commands in hand does
not lose them. The shape is the one the broker's download-result worker uses:

- A guild's commands are a list, `discord_bot:commands:queue:{guild_id}`. Accepting
  is one atomic step (Lua): the `request_id` dedup key, the push onto the list and
  the guild's entry in the `guilds` set, so a retry of the same request is dropped
  as a duplicate and a pod that dies mid-accept leaves nothing a retry would
  wrongly skip.
- A worker **claims** the oldest command with `LMOVE` onto its own processing
  list, runs it, and **acks** with `LREM`. The worker's lease key
  (`worker:{id}`, 60 s, refreshed every 5 s) says it is alive. Any pod's reaper
  puts back what a worker with a lapsed lease was holding.
- The queue is at-least-once, and a command is not idempotent, so the executor
  records that a command *started* just before it runs. A claim that finds the mark
  is a repeat, and `discord_commands/workers/redelivery.py` decides: commands that
  only read and answer (`RERUN`) run again; everything else is dropped and the user
  is told "The bot restarted while it was running your command. Please send it
  again." A command that is not in the table is not repeated, and a command claimed
  more than three times is dropped.
- Guild teardowns are recorded in a Redis set until they finish, so a restarted
  pod redoes the ones it was in the middle of.
- `queue_depth{queue="commands", state="waiting"|"held"}` says how much is waiting and
  held; see the [metrics reference](../monitoring/metrics_reference.md). What the
  executor decides is on the `commands.run` span: `command.delivery` (`rerun` for a
  repeat that was safe to run again) and, for a command it did not run,
  `command.outcome` (`unreadable`, `no_handler`, `interrupted`, `given_up`), which is
  an ERROR unless a restart interrupted it and the user was told.

There is no per-guild lock in Redis: with one replica the guild's worker task is
what serializes it. During a rolling update the old and new pod overlap, and both
can run commands for the same guild until the old one has drained. Making every pod
safe past one replica is tracked in #1431.

If the pod cannot take a command (unreachable, refusing connections, timing
out) the gateway tells the user "Commands are unavailable right now" and drops
it. A 4xx means the stub sent something the pod does not accept, which is a
bug in the stub, and surfaces through `on_command_error`.

The seam is protected by a NetworkPolicy in the deployment repo rather than a
shared secret: only the gateway may reach the commands port.

Command groups move to the pod one at a time, in the same change that makes
the gateway forward them, so a command is never served by neither pod. Every
command has now moved:

| Group | Where it runs |
|---|---|
| `hello`, `roll`, `meta`, `urban` | commands pod |
| `markov on / off / list-channels / speak` | commands pod |
| `playlist create / list / show / delete / rename / item-remove / merge` | commands pod |
| `play`, `join`, `stop`, `skip`, `clear`, `shuffle`, `remove`, `bump`, `move-messages`, `history`, `random-play`, `music-stats`, `playlist item-add / queue / save-queue / save-history` | commands pod |
| `role list / users / available / add / remove` | commands pod (reads and changes roles through the dispatcher's REST fetches) |
| music download-result worker (`download_result_worker`) | broker pod |
| cache check and download submit for each track, including resolved searches | search pod (`SearchTrackWorker`) |
| markov history loop | db pod (`general.include.markov`), through the dispatcher's history and emoji fetches |

The commands pod answers 501 for a known command it has no handler for, and
the gateway never asks it for one.

Two small things cross the boundary that the commands pod cannot look up
itself. `markov on` sends `channel_is_text_or_voice`, because the gateway
knows the type of the channel the command was typed in. The gateway also
polls the broker for **gateway intents**, the inbox through which other pods
ask it to do something only it can (join voice, stop, move the status
messages, wake a player); the gateway never receives a call from the commands
pod, so the pod graph stays acyclic.

The music commands have no player in the commands pod, so they reach it
through `BrokerPlayerGateway`, the pod's implementation of the
`PlayerGateway` Protocol (`discord_core/interfaces/player_gateway.py`):

- **Reading the player.** A guild has a player when the broker holds an open
  play queue for it (`GuildQueueSnapshot`: a text channel and not closed). It
  is playing when the broker has a playing track, and has pending downloads
  when the downloader reports a queue.
- **Asking it to act.** `join` submits a `join` intent and waits for the
  gateway to complete it (up to 35 s, past the 30 s an intent lives
  unclaimed), then reports its error to the channel. `stop`, `move_messages`
  and `wake` are asked and not awaited.
- **Cache hits.** A track found in the cache is registered and queued on the
  broker by the pod (`TrackQueuer`), then the player is woken.

The pod runs no background loops for music. A finished download is the broker's to hand on:
its `DownloadResultWorker` claims each result from the shared list, queues the track for the
guild's player (or adds the playlist item, or reports the failure) and wakes the player with an
intent, so a commands pod that is down or rolling holds nothing up (#1396). Resolved searches do
not pass through this pod either: the search pod's track worker cache-checks them and submits the
download.

The pod also does a guild's **teardown** (`discord_commands/workers/guild_teardown.py`),
so the gateway need not reach the downloader or the search pod. When a guild's
player goes away the gateway's `cleanup()` calls
`POST /guilds/{guild_id}/teardown`, which answers 202 once the pod has taken the
job. The pod then clears the guild's queued downloads and searches, marks each
dropped request `DISCARDED`, blocks both queues for the guild and deletes its
bundles, keeping those of playlist adds still queued. It runs outside the
guild's command FIFO, so a `play` still enqueuing does not hold it up. The
gateway tries twice; if the pod stays unreachable it logs a warning and goes on
(queued work is then left to the broker's result worker, bundles to their 24h TTL). A bot
restart skips the teardown: the queues are parked, not drained.

**Shutdown.** Every background job in the pod follows the rule the queue-consumer
pods get from the shared pod runner (`run_pod`): on SIGTERM it stops taking work, finishes
what it holds within a budget, and only what is still running after that is
cancelled, logged at WARNING (`discord_core.workers.drain.drain_tasks`). That covers
teardowns in flight and the command executor, which runs the commands it already answered 202 for
once the HTTP server has stopped accepting. A command the budget cuts off goes back on the front
of its guild's list, and anything not yet claimed is still there, for the next pod. The jobs drain side by side, so the
shutdown is a few budgets long, not their sum.

The **markov history loop** does not run here: it moved to the db pod
(#1358), see [The db pod's markov loop](db.md#the-markov-loop). The delete-messages loop
runs in the dispatcher, see [docs/cogs/delete_messages.md](../cogs/delete_messages.md).

The `role` commands read the `role` section of this pod's config and ask
Discord for roles and members through the dispatcher (see [Awaitable
fetches](message_dispatcher.md#awaitable-fetches-channel-history-guild-emojis-guild-roles)), since the
pod has no guild cache.

Because the executor runs a guild's commands one at a time, a `play` holds that
guild's next command only for the short part: joining voice, making the bundle and
posting one input to the search pod. The search pod expands the input and queues each
track on its own (#1356), so a large playlist no longer holds up a `skip`.
