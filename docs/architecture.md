# Architecture

Describes how the bot runs in multi-pod mode and how the pods talk to each other. What each pod does
inside, and how it is run, configured and scaled, is in [Pods](pods/common.md).

---

## HA is the only mode

There is no single-process mode any more — it was retired by the
discord-bot-ha-only project. The gateway pod holds the Discord connection and
parses commands; Discord API calls are handled exclusively by a dedicated
dispatcher pod, reached over HTTP via `HttpDispatchClient`
(`discord_core/clients/http_dispatch_client.py`), injected into every cog
via `CogHelperBase.__init__`. There is no `CogHelper._dispatcher` property
and no in-process fallback: `discord_gateway/cli/bot.py::run()` raises
`DiscordBotException` at startup if `general.dispatch_http_url` is missing.

The gateway pod separately requires `general.commands_http_url`, pointing at the
`discord-commands` pod — equally hard-required, equally no fallback (see [The
commands pod](pods/command_queue.md)). It takes no `database_http_url`: the gateway
holds no database client (see [Database](pods/db.md#database)).

There are seven pods: `discord-gateway`, `discord-commands`,
`discord-dispatcher`, `discord-broker`, `discord-db`, `discord-downloader`
and `discord-search`.

---

## Components

Verified against each pod's own `Http*Client` construction, not reconstructed
from prose — see the per-pod notes below the diagram for what backs each
arrow.

```mermaid
flowchart LR
    BOT["Bot<br/>discord_gateway"]
    COMMANDS["Commands<br/>discord_commands"]
    DISPATCHER["Dispatcher<br/>discord_dispatcher"]
    BROKER["Broker<br/>discord_broker"]
    DB["DB<br/>discord_db"]
    DOWNLOADER["Downloader<br/>discord_downloader"]
    SEARCH["Search<br/>discord_search"]
    REDIS["Redis"]
    DATABASE["Postgres or SQLite"]

    BOT -->|"dispatch (cog messages)"| DISPATCHER
    BOT -->|forward commands| COMMANDS
    BOT -->|"player queue, gateway intents, sessions"| BROKER
    COMMANDS -->|"replies, history / emoji / role fetches, deletes"| DISPATCHER
    COMMANDS -->|"markov / playlists / analytics"| DB
    COMMANDS -->|"play queue, results, gateway intents"| BROKER
    COMMANDS -->|"!play inputs, search queue"| SEARCH
    COMMANDS -->|"download queue, teardown"| DOWNLOADER
    DOWNLOADER -->|upload files| BROKER
    SEARCH -->|lifecycle updates| BROKER
    SEARCH -->|"track routing"| DOWNLOADER
    BROKER -.->|"bundle UI updates (optional)"| DISPATCHER
    BROKER -.->|"video cache catalog (optional)"| DB
    DB -.->|"markov loop: history / emoji fetches (optional)"| DISPATCHER

    DISPATCHER -.-> REDIS
    BROKER -.-> REDIS
    DOWNLOADER -.-> REDIS
    SEARCH -.-> REDIS
    COMMANDS -.-> REDIS
    DB -.-> DATABASE
```

The gateway talks only to the dispatcher, the broker and the commands pod: it
holds no client for the downloader, the search pod or the db pod. Those, with
the markov, playlist and analytics stores, belong to the commands pod (the
broker has its own narrower db clients). The db pod makes one outbound call of
its own, to the dispatcher, for the markov loop it runs.

Every solid arrow is an unconditional `Http*Client` the source pod always
constructs when the relevant cog/feature is enabled; every dashed arrow is
config-gated and silently skipped (with a warning) if the required URL is
missing:

- **Bot → Dispatcher** (`HttpDispatchClient`): hard-required — `bot.py::run()`
  raises at startup if `dispatch_http_url` is missing.
- **Bot → Commands** (`HttpCommandsClient`): hard-required — `bot.py::run()`
  raises at startup if `commands_http_url` is missing. One attempt per
  command, no retry; see [The commands pod](pods/command_queue.md).
- **Bot → Broker** (`HttpBrokerClient`): constructed by the music cog. The gateway
  reads the broker's play queue and gateway intents, and plays what is queued.
- **Commands → Dispatcher** (`HttpGuildRolesClient`, a subclass of
  `HttpDispatchClient`) and **Commands → DB**
  (`HttpMarkovStore` / `HttpPlaylistStore` / `HttpGuildAnalyticsStore`): both
  hard-required — the commands pod raises at startup if `dispatch_http_url`
  or `database_http_url` is missing. Every reply a command makes goes out
  through the dispatcher, and so do the `role` commands' reads and changes of
  roles and members.
- **DB → Dispatcher** (`HttpDispatchClient`): only when `general.include.markov`
  is set in the db pod, which then requires `general.dispatch_http_url`. The
  markov loop fetches guild emojis and channel history through it and writes the
  result through the pod's own store.
- **Commands → Broker / Search / Downloader** (`HttpBrokerClient`,
  `HttpMediaSearchClient` + `HttpYoutubeMusicSearchClient`,
  `HttpDownloadClient`): the music commands. All four
  `music.*_client.url` keys are hard-required by the commands pod. The broker
  is how the pod sees a guild's player and how it asks the gateway to act on
  it.
- **Bot → DB**: none. The gateway used to make one call, creating a guild's
  history playlist when its player started; the broker does that now, when the
  gateway opens the guild's queue (best-effort, off the request). The markov,
  playlist and music-stats *commands* use the commands pod's own stores.
- **Downloader → Broker**, **Search → Broker** (`HttpBrokerClient`):
  unconditional in both pods' `run()`.
- **Broker → Dispatcher** (`HttpDispatchClient`): only if
  `general.dispatch_http_url` is set; otherwise the broker tracks bundle
  state but never pushes a Discord message update.
- **Broker → DB** (`HttpVideoCacheStore`): only if
  `music.download.cache.enable_cache_files`, `general.database_http_url`,
  and `music.storage.bucket_name` are all set; otherwise the video cache is
  disabled for that broker instance.
- **Dispatcher, Broker, Downloader, Search, Commands → Redis**: each holds its own
  `RedisManager`; the gateway and the db pod do not connect to Redis at all.
  The commands pod keeps the commands it has accepted there until they have
  run (see [The commands pod](pods/command_queue.md)). The gateway talks to the
  commands pod over HTTP and to the rest through the broker and the dispatcher,
  never through Redis directly.
- **DB → Postgres or SQLite**: the only pod with a database engine; every other pod's
  `[database]` extra was removed along with its SQLAlchemy/asyncpg imports.
  Its writes take turns: the stores share one `WriteGate`
  (`discord_db/utils/write_gate.py`), and a write method holds it from its first read to its
  commit. SQLite lets one writer in at a time anyway, but a read-check-write is several
  statements, and without the gate a second request ran its read between the first one's read
  and write (a playlist capped at 5 took 19 items; one guild got 15 rows). Reads do not take it.
  The gate is a lock in the one db process, so it relies on `replicas: 1`; the unique indexes on
  `guild.server_id` and `server_video_analytics.guild_id` cover the seconds a rolling update runs
  two pods on the file.

This is the only pod-to-pod picture — it's hand-drawn, but every edge on it
was checked against the code above, and it adds Redis, the database and the
solid/dashed unconditional-vs-config-gated distinction that a measurement
can't see. The measured detail behind it — exact route counts per edge,
straight from the `SEAM`/`ROUTES_CALLED` registries, so it cannot drift, not
a second diagram, a table — follows below, and it was cross-checked against
this diagram while writing it: the two agree on every edge.

### Which pod calls which

<!-- BEGIN GENERATED(seam-topology) by tests/checks/test_seam_topology.py. Do not edit this block by hand.
     Regenerate with: UPDATE_SEAM_TOPOLOGY=1 pytest tests/checks/test_seam_topology.py -->

The pod-to-pod HTTP topology, derived from the `SEAM` / `ROUTES_CALLED`
declarations on each client and from the registry each
server module imports. Measured by importing each image entrypoint in a clean
interpreter. Nothing here is hand-maintained and there is no prefix-to-pod map
written down anywhere, so it cannot drift from the registries.

A client class being reachable by import (what this measures) is not the same
as the call actually firing under some config, so an edge listed here as
unconditional may still be config-gated in practice at runtime — cross-check
the diagram above's solid/dashed distinction for that. What this adds beyond
the diagram is the exact route count behind each edge, broken out by prefix
where one seam is served by more than one pod.

**A seam is a route shape, not a pod.** Four of the five are served by exactly
one pod, but `queue_worker` is an abstract base subclassed twice -- at
`/downloads` on the downloader and `/search/ytmusic` on the search pod -- so
`discord-commands` has two separate dependencies there, not one. The search pod also
answers two different seams, `media_search` and `queue_worker`, behind one
composite app.

#### Edges

| caller | peer | seam | prefix | client | routes |
|---|---|---|---|---|---|
| `discord-broker` | `discord-db` | database | `/v4/database/playlist` | `HttpHistoryPlaylistStore` | 16 |
| `discord-broker` | `discord-db` | database | `/v4/database/guild_analytics` | `HttpPlayAnalyticsStore` | 2 |
| `discord-broker` | `discord-db` | database | `/v4/database/playlist` | `HttpResultPlaylistStore` | 16 |
| `discord-broker` | `discord-db` | database | `/v4/database/video_cache` | `HttpVideoCacheStore` | 4 |
| `discord-broker` | `discord-dispatcher` | dispatch | — | `HttpDispatchClient` | 12 |
| `discord-commands` | `discord-broker` | broker | — | `HttpBrokerClient` | 35 |
| `discord-commands` | `discord-db` | database | `/v4/database/guild_analytics` | `HttpGuildAnalyticsStore` | 2 |
| `discord-commands` | `discord-db` | database | `/v4/database/markov` | `HttpMarkovStore` | 5 |
| `discord-commands` | `discord-db` | database | `/v4/database/playlist` | `HttpPlaylistStore` | 16 |
| `discord-commands` | `discord-dispatcher` | dispatch | — | `HttpDispatchClient` | 12 |
| `discord-commands` | `discord-dispatcher` | dispatch | — | `HttpGuildRolesClient` | 12 |
| `discord-commands` | `discord-search` | media_search | — | `HttpMediaSearchClient` | 1 |
| `discord-commands` | `discord-downloader` | queue_worker | `/v2/downloads` | `HttpDownloadClient` | 3 |
| `discord-commands` | `discord-search` | queue_worker | `/v4/search/ytmusic` | `HttpYoutubeMusicSearchClient` | 2 |
| `discord-db` | `discord-dispatcher` | dispatch | — | `HttpDispatchClient` | 12 |
| `discord-downloader` | `discord-broker` | broker | — | `HttpBrokerClient` | 35 |
| `discord-gateway` | `discord-broker` | broker | — | `HttpBrokerClient` | 35 |
| `discord-gateway` | `discord-commands` | commands | — | `HttpCommandsClient` | 2 |
| `discord-gateway` | `discord-dispatcher` | dispatch | — | `HttpDispatchClient` | 12 |
| `discord-search` | `discord-broker` | broker | — | `HttpBrokerClient` | 35 |
| `discord-search` | `discord-downloader` | queue_worker | `/v2/downloads` | `HttpDownloadClient` | 3 |

#### Seams

| seam | served by | called by | routes |
|---|---|---|---|
| broker | `discord-broker` | `discord-commands`, `discord-downloader`, `discord-gateway`, `discord-search` | 35 |
| commands | `discord-commands` | `discord-gateway` | 2 |
| database | `discord-db` | `discord-broker`, `discord-commands` | 27 |
| dispatch | `discord-dispatcher` | `discord-broker`, `discord-commands`, `discord-db`, `discord-gateway` | 12 |
| media_search | `discord-search` | `discord-commands` | 1 |
| queue_worker | `discord-downloader`, `discord-search` | `discord-commands`, `discord-search` | 5 |

#### API versions

The version each pod serves its routes under (`/v<major>/...`), from core's
`routes/versions.py`. `unversioned` is a pod that has not moved yet. A pod that has
moved may still answer the old paths until the core release in the last column, and
may serve older majors beside its current one until their traffic is gone and they
are retired.

| pod | API | older majors also served | unversioned paths served until core |
|---|---|---|---|
| `discord-broker` | v3 | — | — |
| `discord-commands` | v1 | — | — |
| `discord-db` | v4 | v3 | — |
| `discord-dispatcher` | v1 | — | — |
| `discord-downloader` | v2 | — | — |
| `discord-search` | v4 | — | — |

#### Images that call no seam

`discord-dispatcher`.

Serve-only pods. An image appearing here that should be calling something is the failure this doc makes visible.

<!-- END GENERATED(seam-topology) -->

---

## Where the rest is

| What | Where |
|---|---|
| Each pod: what it runs, lifecycle, health, configuration, scaling | [Pods](pods/common.md) and one page per pod |
| How a command is queued and run | [Commands: flow and queue](pods/command_queue.md) |
| How a message reaches Discord: request flow, Redis keys, priorities | [Message dispatcher](pods/message_dispatcher.md) |
| The db pod's markov loop and its backup | [Db pod](pods/db.md#the-markov-loop), [Database backup](pods/db_backup.md) |
| Redis: direct URL or Sentinel | [What pods share](pods/common.md#redis-connection-direct-url-or-sentinel) |
| Docker Compose, container runtime, volume permissions | [Setup](setup.md) |
| Traces, spans and metrics | [Monitoring](monitoring/index.md) |
