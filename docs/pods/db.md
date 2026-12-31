# Db pod

`discord-db` is the only pod that holds a database engine. Markov, playlists, guild analytics and the video-cache catalog
are reached over HTTP by the other pods (`HttpDatabaseClient` and the stores built on it), which is why SQLAlchemy,
asyncpg and alembic are installed in this image and no other. It has **no Redis**, and its stores have no consumer loop: a
store call is request and response.

The markov history loop it can run is described in [Architecture: the db pod's markov loop](../architecture.md#the-db-pods-markov-loop)
and [Markov](../cogs/markov.md), and the backup worker in [Database backup](../db_backup.md). What every pod shares is in
[What pods share](common.md).

## What it runs

Entry point: `discord_db/cli/database.py`.

Before anything else, `run` applies the schema (`run_pending_migrations`, when `general.run_migrations` is true, as it is
in prod): migrate, then build the engine, then serve. The order is pinned by a test. This pod owns the schema, so
`alembic upgrade head` runs here, against the database this process serves.

| `PodSpec` field | The db pod's |
|---|---|
| `redis_manager` | none |
| `health_server` | `DatabasePingHealthServer`, when enabled |
| `servers` | `DatabaseHttpServer` on 8085 (`general.database_server`) |
| `workers` | the markov loop pair (`general.include.markov`) and the backup worker (`backup.enabled`), both off by default |
| `closers` | the dispatcher client (only when the markov loop is on), then the engine is disposed |

All the stores share one `WriteGate`, a fair lock in the process, so the pod's writes take turns whichever store they come
through. The stores (`PlaylistClient`, `MarkovClient`, `GuildAnalyticsClient` and the video-cache store) sit behind the
server's routes. The video-cache routes are registered only when `music.download.cache` is enabled; otherwise they answer 404.

The two optional jobs own their own tasks and register their own loop health (`watched=False`):
- **The markov loop** (`general.include.markov`) reads the dispatcher's history and emoji fetches, so the pod gains
  one outbound dependency, `general.dispatch_http_url`. It takes a **lease row** (`loop_lease`) before each scan, since
  there is no Redis lock. It gates the pod's probes: a stalled loop is a wedged process, which a restart fixes.
- **The backup worker** (`backup.enabled`) copies the SQLite file to object storage under a lease of its own. It is
  **non-gating**: a bucket that is down is an alert on its heartbeat, never a failed probe.

## Lifecycle

| Phase | What happens here |
|---|---|
| STARTING | migrations; the engine and stores are built; the servers bind; the loops start |
| RUNNING | the database HTTP server and the health server are accepting |
| DRAINING | the HTTP server refuses new requests and the loops stop taking work in one step; a request in flight finishes |
| CLOSING | the dispatcher client closes, then the engine is disposed on the loop that owns its pooled connections |

## Health

`DatabasePingHealthServer` runs `SELECT 1` for both probes, which makes this the one pod whose liveness rests on its
database alone ([Health server](../monitoring/health_server.md#discord-db-health-server)). The markov loop gates the probes;
the backup worker does not.

## Configuration

| Key | Meaning |
|---|---|
| `general.sql_connection_statement` | required: a `postgresql://` or `sqlite:///` DSN. No engine means no pod, so this raises |
| `general.run_migrations` | run `alembic upgrade head` at startup |
| `general.database_server` | `{host, port}`; default `0.0.0.0:8085` |
| `general.include.markov`, `general.dispatch_http_url`, `markov.*` | the markov loop, and the dispatcher it needs |
| `backup.*` | `enabled`, `bucket`, `interval_seconds`, `retry_seconds`, `staging_dir`, `key` |
| `music.download.cache` | the video-cache catalog and its eviction policy |

## Scaling

**Today:** one replica, on SQLite (`/data/discord.db` on a single `ReadWriteOnce` volume). Raising the replica count is not
a capacity change: the deployment keeps one replica, and keeps the pod pinned to the volume's node, because of the file.

**Why not more replicas now.** The `WriteGate` is a lock inside one process. The read-check-write paths (the playlist
store's serialized calls, markov, the video cache, analytics) rely on it, and, as of the #1431 audit, the database enforces uniqueness on only two
columns, so two pods sharing a database could both pass a check and both write. The backup worker refuses Postgres. During a
rolling update two pods do overlap on the same node and the same file; that is safe because the file is opened in WAL mode
with a 30 s busy timeout, so the writers wait on the lock. The markov loop and the backup worker are safe across replicas
because each takes a lease row first.

**Roll forward only.** Once a migration has applied, an older image cannot resolve the revision it does not ship, and the
pod crash-loops rather than serving a schema it cannot verify. Revert-pinning this image after a schema change is not a
safe rollback.

**Sharding by guild** is the plan for going wide, and it is a **work in progress**: each guild's rows live on one shard,
found by `(guild_id >> 22) % count` (the same function as the dispatcher), with one pod and one database per shard. What is
in the code today:
- Every playlist call keyed by a row id names its guild, and the db treats a row of another guild as not there. This is
  the check a shard guard builds on.

What is not built yet, and is described in [#1431](https://github.com/tnoff/discord-bot/issues/1431): client routing across a
list of db URLs, a server guard that answers 421 for a guild that is not its own, a per-shard backup key, and a refusal to
start with a cache from an unsharded database. Resharding (changing the count) is out of scope.

## Telemetry

[Db telemetry](../monitoring/telemetry/db.md) lists the spans, metrics and logs the pod emits.
