'''
Standalone persistence process — the discord-db pod.

One process owns the database (SQLite, a file on this pod's volume). The bot and the broker reach markov, playlists, guild
analytics and the video-cache catalog through HttpDatabaseClient instead of
holding an engine of their own, which is what lets `database` leave `[bot]` and
`[broker]` at the cutover. MR 3 of projects/discord-db-tier-extraction.

**This pod owns the schema**, as of 2026-09-06. `run()` calls
`run_pending_migrations` before it builds anything, so `alembic upgrade head`
runs here, on this process, against the database this process serves — gated on
`general.run_migrations`, which is `true` in prod. See
projects/alembic-migration-ownership.

`cli/_lib/db.setup_db` no longer calls `BASE.metadata.create_all`. It could
create missing tables and never `ALTER` anything, which is why every schema
change before the runner was applied by hand; the chain does that job now, and
`setup_db` opens no connection at all. The ordering is load-bearing and pinned
by `test_migrations_run_before_anything_is_built`: migrate, then build the
engine, then serve.

This pod has **no Redis**, and its stores have no consumer loop: a store call
is request/response by definition, so there is nothing to queue and nothing to
drive. Two background tasks run here, both off by default. The main one is
the markov history loop (#1358), which lives
here because everything it reads and writes is this pod's data. It is off unless
`general.include.markov` is set, and then the pod gains one outbound dependency,
the dispatcher (`general.dispatch_http_url`, required only in that case). A
replica takes a lease row (`loop_lease`) before each scan, since there is no
Redis lock. The loop gates the pod's probes, as a core service: see workers/dispatch_loops.py.

The other is the SQLite backup worker (#1321, `backup.enabled`, workers/backup_loop.py): it copies the
database to object storage every few hours, under a lease of its own, and is the one place this pod
reaches an object store. A failing bucket is an alert on its heartbeat and its spans, never a failed probe:
the worker registers as non-gating.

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
'''
import logging
from contextlib import asynccontextmanager
from functools import partial

import click
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from discord_core.cli._lib.common import run_loop, setup_observability
from discord_core.cli._lib.pod_runner import PodSpec, Worker, run_pod
from discord_core.cli._lib.pod_setup import enabled_health_server_config, load_pod_config, server_bind
from discord_core.clients.http_dispatch_client import HttpDispatchClient
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig, resolve_tracing_config
from discord_core.utils.pod_lifecycle import PodName

from discord_core.types.video_cache import MusicCacheConfig

from discord_db.cli._lib.copy_data import copy_from_config
from discord_db.cli._lib.db import instrument_sqlalchemy, managed_db
from discord_db.cli._lib.migrations import run_pending_migrations
from discord_db.clients.guild_analytics_client import GuildAnalyticsClient
from discord_db.clients.loop_lease_client import LoopLeaseClient
from discord_db.clients.markov_client import MarkovClient
from discord_db.clients.playlist_client import PlaylistClient
from discord_db.cogs.music_helpers.video_cache_client import VideoCacheClient
from discord_db.servers.database_health_server import DatabasePingHealthServer
from discord_db.servers.database_server import DEFAULT_PORT, DatabaseHttpServer
from discord_db.sharding import refuse_foreign_guilds
from discord_db.utils.write_gate import WriteGate
from discord_db.workers.backup_loop import LOOP_BACKUP, BackupWorker, build_backup_worker
from discord_db.workers.dispatch_loops import DispatchLoopPair, build_dispatch_loops

# 'main', not __name__: the OTLP log handler hangs off the 'main' logger (every other pod's entrypoint
# logs through it), so a logger named after this module never reaches Loki. That hid every "Main ::"
# line here, and, since #1358 hands this logger to the markov loop, would hide the loop's own logs.
logger = logging.getLogger('main')


@click.command()
@click.argument('config_file', type=click.Path(dir_okay=False))
@click.option('--copy-to-sqlite', 'copy_to', type=click.Path(dir_okay=False), default=None,
              help='Instead of serving, copy the configured database into a NEW SQLite file at '
                   'this path, verify it, and exit. Stop the db pod first.')
@click.option('--allow-extra-tables', is_flag=True,
              help='With --copy-to-sqlite: leave behind source tables the models do not '
                   'describe instead of refusing.')
def main(config_file, copy_to, allow_extra_tables):
    '''Run the standalone persistence process (HTTP server over SQLite).'''
    if allow_extra_tables and not copy_to:
        raise click.UsageError('--allow-extra-tables only applies with --copy-to-sqlite')
    settings, general_config = load_pod_config(config_file)
    if copy_to:
        copy_to_sqlite(general_config, copy_to, allow_extra_tables)
        return
    run(settings, general_config)


def copy_to_sqlite(general_config: GeneralConfig, dest: str, allow_extra_tables: bool) -> None:
    '''Run the one-off copy and print what it verified; used in place of serving.

    A refusal or a mismatch becomes a one-line error and a non-zero exit, not a
    traceback: this runs once, by hand, in the middle of a cutover.
    '''
    try:
        report = copy_from_config(general_config, dest, allow_extra_tables)
    except DiscordBotException as error:
        raise click.ClickException(str(error)) from error
    for name, (rows, digest) in report.items():
        click.echo(f'{name}: {rows} rows, sha256 {digest[:16]}')
    click.echo(f'Verified and wrote {dest}')


def build_session_generator(db_engine):
    '''
    Return a callable yielding an AsyncSession context manager over db_engine.

    Every store takes this rather than the engine, which is the seam that made
    the Protocols implementable in the first place: a store that owns a session
    generator can be swapped for one that owns an HTTP client without its callers
    seeing a difference.
    '''
    @asynccontextmanager
    async def with_db_session():
        factory = async_sessionmaker(bind=db_engine, class_=AsyncSession, expire_on_commit=False)
        async with factory() as session:
            yield session

    return partial(with_db_session)


def build_markov_loop(settings: dict, markov_store, session_generator):
    '''
    The dispatcher client and loops for ``general.include.markov``; (None, []) when it is off.

    ``general.dispatch_http_url`` is required only when the loop is on, so a pod without it starts
    exactly as before, with no outbound call and no extra dependency.
    '''
    if not settings.get('general', {}).get('include', {}).get('markov', False):
        return None, []
    dispatch_http_url = settings.get('general', {}).get('dispatch_http_url')
    if not dispatch_http_url:
        raise DiscordBotException('general.dispatch_http_url required for the database pod when include.markov is set')
    dispatcher = HttpDispatchClient(dispatch_http_url)
    return dispatcher, build_dispatch_loops(settings, dispatcher, markov_store,
                                            LoopLeaseClient(session_generator), logger)


def build_video_cache_store(cache_cfg: dict, session_generator, write_gate=None):
    '''
    Construct a VideoCacheClient if the cache is enabled, else None.

    Validated through MusicCacheConfig for the same reason the broker does it: a
    bare .get('max_cache_files') yields None and crashes the eviction's
    subtraction.

    **max_cache_files and the size ceiling are the pod's, not the caller's.** They
    describe the links this tier owns, so they are read here rather than sent
    over the wire on every request -- sending them would let two callers disagree
    about one catalog's policy. That asymmetry with the playlist group's
    max_size, which genuinely belongs to the guild making the request, is
    deliberate and is spelled out in servers/database_server.py.
    '''
    cache = MusicCacheConfig(**cache_cfg)
    if not cache.enable_cache_files:
        return None
    max_mb = cache.max_cache_size_mb
    return VideoCacheClient(
        cache.max_cache_files,
        session_generator,
        max_cache_size_bytes=(max_mb * 1024 * 1024 if max_mb else None),
        write_gate=write_gate,
    )


def _owning_its_tasks(name: str, job) -> Worker:
    '''A worker for a job with ``start(stop_event)`` and ``stop()``: it registers its own health and runs its own tasks.'''
    def start(stop_event, _health):
        job.start(stop_event)
    return Worker(name, start, watched=False, stop=job.stop)


async def main_loop(database_server: DatabaseHttpServer, health_server,
                    dispatch_loops: list[DispatchLoopPair] | None = None, dispatcher=None,
                    backup_worker: BackupWorker | None = None, db_engine=None,
                    start_checks: list | None = None):
    '''
    Run the persistence pod until SIGTERM/SIGINT, then drain the loops and the HTTP server.

    dispatch_loops : the markov loop (general.include), if on. Registered in LOOP_HEALTH, so its heartbeat
        gauge and this pod's probes both read it: it is a core service, and a stalled loop is a wedged
        process, which a restart fixes.
    dispatcher : the dispatcher client the loops fetch through, closed in CLOSING.
    db_engine : the database engine, disposed in CLOSING after the dispatcher client, on the event loop that owns
        its pooled connections, so they close cleanly. ``managed_db`` disposes it again once the loop has returned,
        which is then a no-op on an empty pool; it stays for a start that fails before the runner gets this far.
    start_checks : awaited, in order, before the HTTP server accepts a request; one that raises stops the pod
        (a shard refuses a database that holds another shard's guilds).
    backup_worker : the SQLite backup loop (``backup.enabled``), if on. Registered as a non-gating loop: it
        has its heartbeat gauge and shows in the probe payload, but never fails a probe, since a bucket that is
        down is an alert, not a reason to drop the database.

    The loops and the HTTP server drain together: requests are refused and the loops stop taking work in
    one step. The database engine and the dispatcher client stay open until CLOSING, since the loops still
    use them as they finish.

    The loops register their own loop health and heartbeat gauge (``watched=False``), and own their tasks, so
    each is started with ``start`` and stopped with its own ``stop``.
    '''
    workers = [_owning_its_tasks(loop.check_job, loop) for loop in dispatch_loops or []]
    if backup_worker:
        workers.append(_owning_its_tasks(LOOP_BACKUP, backup_worker))
    await run_pod(PodSpec(
        PodName.DB.value,
        health_server=health_server,
        servers=[database_server],
        workers=workers,
        on_start=list(start_checks or []),
        closers=[*([dispatcher.close] if dispatcher else []), *([db_engine.dispose] if db_engine else [])],
    ))


def run_database(database_server: DatabaseHttpServer, health_server,
                 dispatch_loops: list[DispatchLoopPair] | None = None, dispatcher=None,
                 backup_worker: BackupWorker | None = None, db_engine=None, start_checks: list | None = None):
    '''Schedule main_loop on an event loop.'''
    run_loop(main_loop(database_server, health_server, dispatch_loops, dispatcher, backup_worker, db_engine,
                       start_checks))


def run(settings: dict, general_config: GeneralConfig):
    '''Entry point for the standalone persistence process.'''
    setup_observability(general_config, PodName.DB)

    # Before the engine, and long before anything binds a port. Two reasons, and
    # the second is the one that bites: a schema this process is about to serve
    # should be at head before it serves it, and alembic/env.py calls
    # asyncio.run() at module scope, so this cannot move inside run_loop.
    if run_pending_migrations(general_config):
        logger.info('Main :: Database migrations applied')

    with managed_db(general_config) as db_engine:
        # managed_db returns None when no DSN is configured. Every other pod can
        # degrade without a database; this one IS the database, so a missing DSN
        # is a startup failure rather than a warning and a pod that serves 404s.
        if db_engine is None:
            raise DiscordBotException(
                'general.sql_connection_statement required for the database pod'
            )
        instrument_sqlalchemy(db_engine)

        session_generator = build_session_generator(db_engine)
        download_cfg = settings.get('music', {}).get('download', {})

        host, port = server_bind(settings, 'database_server', DEFAULT_PORT)

        # One gate for every store: the pod's writes take turns, whichever store they come through.
        write_gate = WriteGate()
        markov_store = MarkovClient(session_generator, write_gate)
        database_server = DatabaseHttpServer(
            guild_analytics_store=GuildAnalyticsClient(session_generator, write_gate),
            markov_store=markov_store,
            playlist_store=PlaylistClient(session_generator, write_gate),
            video_cache_store=build_video_cache_store(
                download_cfg.get('cache', {}), session_generator, write_gate),
            host=host,
            port=port,
            shard_index=general_config.database_shard_id,
            shard_count=general_config.database_shard_count,
        )

        health_server = None
        health_config = enabled_health_server_config(general_config)
        if health_config is not None:
            health_server = DatabasePingHealthServer(
                db_engine,
                port=health_config.port,
                bind_address=health_config.bind_address,
                suppress_db_probe_auto_instrumentation=resolve_tracing_config(
                    general_config).suppress_db_probe_auto_instrumentation,
            )

        dispatcher, dispatch_loops = build_markov_loop(settings, markov_store, session_generator)

        backup_worker = build_backup_worker(settings, general_config, LoopLeaseClient(session_generator), logger)

        run_database(database_server, health_server, dispatch_loops, dispatcher, backup_worker, db_engine=db_engine,
                     start_checks=[partial(refuse_foreign_guilds, session_generator,
                                           general_config.database_shard_id, general_config.database_shard_count)])


if __name__ == '__main__':  # pragma: no cover
    main()  # pylint: disable=no-value-for-parameter
