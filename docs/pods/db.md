# Db pod

`discord-db` is the only pod that holds a database engine. Markov, playlists, guild analytics and the video-cache catalog
are reached over HTTP by the other pods (`HttpDatabaseClient` and the stores built on it), which is why SQLAlchemy,
asyncpg and alembic are installed in this image and no other. It has **no Redis**, and its stores have no consumer loop: a
store call is request and response.

The markov history loop it can run is described in [The markov loop](#the-markov-loop)
and [Markov](../cogs/markov.md), and the backup worker in [Database backup](db_backup.md). What every pod shares is in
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

Every key the pod reads, required or optional, with its default, generated from the module docstring of `discord_db/cli/database.py`. What every pod reads is in [What pods share](common.md#configuration-every-pod-reads).

<!-- BEGIN GENERATED(config-reference) by tests/checks/test_config_reference.py. Do not edit this block by hand.
     Regenerate with: UPDATE_CONFIG_REFERENCE=1 pytest tests/checks/test_config_reference.py -->

```
Configure with:
    general.sql_connection_statement — postgresql:// or sqlite:/// DSN (required; no
                                       engine means no pod, so this raises
                                       rather than warns)
    general.database_server          — {host, port} for the HTTP server
                                       (default 0.0.0.0:8085)
    general.database_shard_id/_count — this pod's shard of a sharded db (default 0 of 1: unsharded); see docs/pods/db.md
    general.monitoring               — optional OTLP / health-server config
    general.include.markov           — run the markov history loop in this pod
    general.dispatch_http_url        — dispatcher URL; required when the loop is on
    markov.*                         — loop_sleep_interval, message_check_limit,
                                       history_retention_days (see docs/cogs/markov.md)
    backup.*                         — enabled, bucket, interval_seconds, retry_seconds,
                                       staging_dir, key: back the SQLite file up to object
                                       storage on a timer (see docs/pods/db_backup.md)
    music.download.cache             — cache link config. Disabled or
                                       absent means the video_cache routes are
                                       not registered at all and answer 404,
                                       which is the server's designed behaviour
                                       for a group with no store.
```

<!-- END GENERATED(config-reference) -->

### Example

```yaml
general:
  sql_connection_statement: "postgresql://..."
  include:
    markov: true                                # run the markov history loop here
  dispatch_http_url: "http://dispatcher:8082"   # required only with include.markov
markov:
  loop_sleep_interval: 300
  message_check_limit: 16
  history_retention_days: 365
```

Without `general.include.markov` the pod starts and serves exactly as before and needs no
dispatcher URL.

## Database

Certain cogs, such as markov or music, have functions that require database
support, but no pod except `discord-db` has a direct database connection. The
commands pod, the broker (for the history worker and the video cache) and the
db pod's other clients reach it over HTTP with `general.database_http_url`; the
gateway holds no database client and takes none:

```
---
general:
  discord_token: blah-blah-blah-discord-token
  dispatch_http_url: http://dispatcher:8082
  database_http_url: http://db:8085   # the commands pod's (and the broker's), not the gateway's
```

`discord-db` is the pod that actually opens a database connection, and it
is configured separately, in its own config file. It doesn't require a real
Discord token — only the bot and dispatcher pods do:

```
---
general:
  sql_connection_statement: postgresql://user:pass@host:5432/discord_bot
```

PostgreSQL and SQLite are both supported. For SQLite, point the DSN at a file
and nothing else needs to run:

```
---
general:
  sql_connection_statement: sqlite:////var/lib/discord/discord.db
  run_migrations: true
```

`discord-db` rewrites the URL to the async driver at startup
(`postgresql+asyncpg://` or `sqlite+aiosqlite://`), so the config uses the
standard `postgresql://` / `sqlite:///` form. Any other backend is rejected at
boot.

SQLite notes:

- **Schema.** With `run_migrations: true`, a SQLite file that has never been
  migrated is built directly from the current models and stamped at the latest
  revision, rather than replaying the alembic chain (which was written for
  postgres and uses `ALTER COLUMN`, which SQLite cannot do). Later migrations
  run against that file as usual, so they must be written to work on SQLite
  (use `op.batch_alter_table`). `run_migrations` cannot be used with an
  in-memory database.
- **One pod, one file.** SQLite is a single-writer file database. Run a single
  `discord-db` replica against a persistent volume; the file is opened in WAL
  mode with foreign keys enforced and a 30s busy timeout.
- **Moving from postgres to SQLite.** `discord-db <config> --copy-to-sqlite
  <path>` copies a postgres database into a new SQLite file instead of serving.
  The source is the config's own `sql_connection_statement`, so the password
  stays in whatever that config already reads it from. Stop the `discord-db`
  pod first: the copy takes no lock, and it fails if any table's row count
  changed under it (it cannot see a row edited in place). It then:
  - refuses to run if `<path>` already exists, and builds the copy at
    `<path>.partial`, renaming it into place only after everything below passes;
  - refuses if any table or column differs from the models (rows are copied
    through the models, so a column they do not know would be lost), and if the
    source has tables the models do not know, unless `--allow-extra-tables`;
  - copies `alembic_version` verbatim, so the file is stamped at the revision
    the data was written at and the next `alembic upgrade head` carries on;
  - reads every table back from the file and compares row count and a SHA-256
    over the rows in primary-key order with what it read from the source.

  Point `sql_connection_statement` at the new file afterwards. Postgres is left
  untouched, so keep it until the SQLite pod has served for a while. Going the
  other way (SQLite to postgres) is not supported.

The database uses [alembic](https://alembic.sqlalchemy.org/en/latest/) to run
the migrations. To upgrade to the latest changes use:

```
$ alembic upgrade head
```

**Important**: If upgrading from version 2.4.x or earlier to 2.5.0+, a
database migration is required to convert Discord IDs from strings to
integers. Make sure to run the migration command above before starting the
bot with the new version.

Alembic assumes you have an environment variable with `DATABASE_URL` set
that is an sqlalchemy driver connection string.

For local dev, run the following to generate migrations after editing the
`discord_db/database.py` schema file:

```
$ alembic revision --autogenerate -m "we changed some things, it was neat"
```

## The markov loop

With `general.include.markov` set, the db pod runs the markov history loop
(`discord_db/workers/dispatch_loops.py`, logic in `discord_db/loop_logic/markov.py`),
moved from the commands pod by #1358. It is a producer that asks the dispatcher for
channel history and guild emojis on a timer, and a consumer of the per-cog result queue
the dispatch client keeps; it writes the messages through the pod's own `MarkovClient`,
with no HTTP hop to itself. `general.dispatch_http_url` is required in the db pod only
when the loop is on.

- **One scan at a time.** The pod has no Redis, so before each scan a replica takes a
  `loop_lease` row (`LoopLeaseClient`) that expires after about the sleep interval. It
  saves several replicas fetching the same history; it does not guard correctness.
- **It never fails the pod's probes.** Commands and the broker depend on this pod. The
  loop's `worker_healthy` and queue-depth series go through `LOOP_HEALTH`, which this pod's health
  server does not read, and a dispatcher that cannot be reached counts as a peer outage, not
  an error. On SIGTERM the producer is cancelled, the consumer finishes the result it holds
  within its budget, and the loop stops before the HTTP server drains.
- **Run it in one pod only.** Two loops fetching after the same `last_message_id` would
  both write relations and count the same words twice. To move it: turn it off where it
  runs, then on in the new place; a gap is fine, the next scan resumes from
  `last_message_id`.

## No database driver outside the db image

The bot image (`docker/Dockerfile.gateway`) and the commands image
(`docker/Dockerfile.commands`) carry no database driver
(PostgreSQL or SQLite) — SQLAlchemy, asyncpg and aiosqlite are not among
`discord_core`'s, `discord_gateway`'s or `discord_commands`'s dependencies, since neither pod talks to the database any other way than over HTTP (see
[Database](db.md#database)). The driver is installed only in
the `discord-db` image (`docker/Dockerfile.db`), the sole image that opens a
real database connection and runs the alembic migrations.

## Writing code in the db pod

No cog in `discord_gateway` holds a database session or a database client: that pod has no DB
engine and does not call the db pod at all. The commands pod reaches data through the HTTP store
wrappers in `discord_commands/clients/` (`HttpMarkovStore`, `HttpPlaylistStore`,
`HttpGuildAnalyticsStore`), and the broker through its own narrower ones, all of which call the
`discord-db` pod over HTTP.

The only package with a real SQLAlchemy engine is `discord_db` itself.
SQLAlchemy 2.x, fully async (`AsyncEngine`; asyncpg or aiosqlite). PostgreSQL
and SQLite are both supported backends, so anything written inside `discord_db`
has to behave the same on both: no `FOR UPDATE` for correctness (SQLite drops
it; use an atomic `UPDATE`), no dialect-specific SQL, and use `UTCDateTime`
(not `DateTime`) for timestamps so SQLite reads back aware UTC like postgres. Code that runs inside `discord_db` opens a session via
`with_db_session()` (`discord_db/cli/database.py`):

```python
from sqlalchemy import select, delete

async with with_db_session() as db:
    row  = (await db.execute(select(Model).where(Model.id == x))).scalars().first()
    rows = (await db.execute(select(Model).where(...))).scalars().all()
    n    = (await db.execute(select(func.count()).select_from(Model).where(...))).scalar()
    await db.execute(delete(Model).where(Model.id == x))
    await db.commit()
```

`session.query()` is **not** supported on `AsyncSession`.

### Retrying a command

`async_retry_database_commands` (`discord_db/utils/sql_retry.py`) retries on
`OperationalError` (rollback + sleep) and `PendingRollbackError` (rollback),
up to 3 attempts:

```python
from discord_db.utils.sql_retry import async_retry_database_commands

result = await async_retry_database_commands(
    db_session,
    lambda: database_functions.get_x(db_session, ...),
)
await async_retry_database_commands(db_session, db_session.commit)
```

This helper, like the session it wraps, is `discord_db`-internal — nothing
outside that pod opens a database connection to retry against.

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

**Sharding by guild.** Each guild's rows live on one shard, found by `(guild_id >> 22) % count` (the same function as the
dispatcher), with one pod and one database per shard. It is built and not in use: production runs one shard. How it works:
- **Config.** A shard pod sets `general.database_shard_id` and `general.database_shard_count` (default 0 of 1). The callers
  list the pods, in shard order, as `general.database_http_urls` instead of `general.database_http_url` (setting both is
  refused); the position of a URL is its shard, and the count is the length of the list.
- **Routing.** A store client sends each call to the pod holding its guild. A route whose body names no guild is refused,
  except the video-cache routes keyed by a cache key (`evict_links`, `links_exist`, `remove_links`), which go to every
  shard and are merged. With one URL nothing is routed.
- **The guard.** A pod of a sharded db answers a request for a guild of another shard with a 200 whose envelope carries
  `wrong_shard`, which the client raises as `WrongDatabaseShard` (not an outage, and not retried). It is a 200 for the same
  reason every answer is: the client discards the body of any other status. The request span is marked as an error, since it
  means the caller's list of pods differs from the one the pods were started for. A request that names no guild (the fan-out
  routes, and a `/v3` row-id route that left it out) passes the guard, because there is no guild to judge.
- **Start-up.** A shard refuses to start on a database holding a guild of another shard, so a shard cannot be started from a
  copy of the whole unsharded database. Give each shard a database of its own.
- **Backups.** Each backup key, fixed or timestamped, starts with `shard-<id>-of-<count>-`, so shards sharing a bucket never
  write the same key. An unsharded db's keys are unchanged.

**`guild_id` on the row-id routes.** The ten playlist routes keyed by a row id (`get_playlist`, `delete_playlist`,
`rename_playlist`, `mark_queued`, `get_playlist_size`, `list_items`, `add_items`, `delete_item`, `delete_item_by_index`,
`record_history_item`) require `guild_id` at `/v4`, since a row id alone does not say which shard holds the row, and a row of
another guild is treated as not there. Requiring it broke `/v3`, so `/v3` still answers them as routes of their own, where a
request that names no guild is served as for a row that is not there (None, false, 0 or nothing) and nothing is read or
written. `/v3` goes once no client calls it ([API versions](../api_versions.md)).

Not built yet ([#1431](https://github.com/tnoff/discord-bot/issues/1431)): the per-shard layout in the deployment. Resharding
(changing the count) is out of scope.

## Telemetry

[Db telemetry](../monitoring/telemetry/db.md) lists the spans, metrics and logs the pod emits.
