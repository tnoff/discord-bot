'''Database setup helpers for CLI entry points that include SQLAlchemy.

Kept separate from cli/_lib/common.py so that the dispatcher process,
which has no database, does not import SQLAlchemy at all.
'''
import asyncio
import contextlib
import sys

from opentelemetry import trace
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from sqlalchemy import event
from sqlalchemy.ext.asyncio import create_async_engine

from discord_core.utils.common import GeneralConfig

from discord_db.cli._lib.db_url import SQLITE, async_url, backend_name, is_in_memory_sqlite


def setup_db(general_config: GeneralConfig):
    '''Create the async DB engine and return it, or None when no DSN is set.

    PostgreSQL and SQLite are supported; any other drivername raises.

    **It does not build a schema, and the docstring said it did for a long
    time.** This used to run BASE.metadata.create_all in a throwaway thread --
    which creates missing tables and never ALTERs anything, so it could stand up
    a fresh database but never migrate one, and every schema change to date was
    applied by hand. The alembic chain now owns that job: cli/_lib/migrations.py
    runs `alembic upgrade head` on this same entrypoint, before this function is
    called, gated on general.run_migrations. See
    projects/alembic-migration-ownership.md (docs).

    Removing the bootstrap also removed a hazard rather than just a call. The
    old version opened connections on a throwaway event loop and had to dispose
    them explicitly, because a pooled connection surviving into the serving loop
    fails with "got Future attached to a different loop" at pod start, in
    production, nowhere near this code. No connection is opened here at all now,
    so that cannot recur -- test_setup_db_opens_no_connection pins it.

    One consequence worth stating: an unreachable database no longer fails here.
    It surfaces on the readiness probe instead, which is what
    database_ready_check{outcome="unavailable"} already alerts on.
    '''
    if not general_config.sql_connection_statement:
        print('Unable to find sql statement in settings, assuming no db', file=sys.stderr)
        return None
    backend = backend_name(general_config.sql_connection_statement)
    url = async_url(general_config.sql_connection_statement)
    if backend == SQLITE:
        return _sqlite_engine(url)
    # Pooled. This was poolclass=NullPool, which opened and closed a physical
    # connection for every session -- prod span metrics show `connect` and
    # `SELECT` at the same rate on all three pods, one dial per statement.
    # Measured means, from the spanmetrics counters:
    #
    #   discord-bot     33.9ms connect vs  4.0ms SELECT   (n=150,500)
    #   discord-broker  71.5ms connect vs  6.8ms SELECT   (n=288)
    #   discord-db      48.0ms connect vs  5.3ms SELECT   (n=154, probe only)
    #
    # So setup was ~8.5x the query it existed to serve on the best-sampled pod,
    # across ~23,000 connections a day fleetwide. The markov batching in
    # clients/markov_client.py exists to hold that cost to one connection per
    # message rather than one per word; pooling is the other half of the same
    # problem, and it matters more after the MR 4 cutover, when every store call
    # from the bot and the broker funnels through one pod.
    #
    # pool_pre_ping is not optional now that connections are held. discord-pg is
    # a single instance, so a restart or failover leaves every pooled connection
    # stale, and without the ping the next checkout raises instead of
    # reconnecting -- trading a slow path for a broken one. pool_recycle caps how
    # long a connection can sit before it is replaced regardless.
    #
    # 5 + 10 are SQLAlchemy's own defaults, stated rather than inherited because
    # they now bound something NullPool did not. A pool refuses work once it is
    # exhausted -- 15 concurrent sessions here, then a 30s wait and a TimeoutError
    # -- where NullPool simply dialled again every time and was bounded only by
    # postgres' max_connections. That trade is the right way round, and it is not
    # close: db_client_connections_usage{state="used"} peaks at 1 over 24h on both
    # the bot and the broker, so the headroom is 15x measured peak.
    #
    # The other side of the ceiling is shared: three processes against one
    # postgres instance caps the fleet at 45 backends. After the MR 4 cutover only
    # the db pod holds any of them.
    engine = create_async_engine(
        url,
        pool_pre_ping=True,
        pool_recycle=1800,
        pool_size=5,
        max_overflow=10,
    )
    return engine


def _sqlite_engine(url):
    '''Build the engine for a SQLite file (or in-memory) database.

    None of the postgres pool tuning applies. SQLAlchemy gives an in-memory
    database a single shared connection and rejects pool_size/max_overflow for
    it outright, and a file needs no pre-ping or recycle -- there is no server
    to restart underneath a held connection.

    Two things SQLite does not do by default, both set per connection:
    foreign keys are not enforced until `PRAGMA foreign_keys=ON`, and a writer
    that meets another writer fails at once instead of waiting. The db pod
    serves requests concurrently, so the 30s busy timeout is what turns a brief
    write overlap into a short wait rather than "database is locked". WAL lets
    readers proceed during a write; it is meaningless for in-memory.

    url : Async SQLite URL
    '''
    engine = create_async_engine(url)
    in_memory = is_in_memory_sqlite(url)

    @event.listens_for(engine.sync_engine, 'connect')
    def _set_pragmas(dbapi_connection, _record):
        cursor = dbapi_connection.cursor()
        cursor.execute('PRAGMA foreign_keys=ON')
        cursor.execute('PRAGMA busy_timeout=30000')
        if not in_memory:
            cursor.execute('PRAGMA journal_mode=WAL')
        cursor.close()

    return engine


def dispose_db_engine(db_engine) -> None:
    '''Dispose the async DB engine, scheduling a task if a loop is already running.

    The no-running-loop branch passes close=False on purpose. managed_db's finally
    runs after run_loop's asyncio.run has returned, so the loop that owns every
    pooled connection is already closed; asyncio.run here starts a *different*
    one. Closing from it makes asyncpg schedule a cancel on the dead loop, which
    raises inside SQLAlchemy's pool and gets logged as "Exception closing
    connection" with a traceback -- on every pod roll, once per pooled
    connection, looking exactly like a crash on the way out. Under NullPool the
    pool was always empty so this never came up.

    close=False is SQLAlchemy's documented answer for a pool whose connections
    belong to another loop or process: release them without touching them and
    let process exit close the sockets, which is the next thing that happens.
    Nothing is in flight by then -- main_loop has already drained the server.

    The pod's normal exit no longer reaches the branch above with anything in the
    pool: main_loop disposes the engine itself in CLOSING, on the loop that owns
    the connections, and this call then finds an empty pool. It remains for a
    start that fails before the pod runner gets that far.
    '''
    if not db_engine:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    if loop and loop.is_running():
        loop.create_task(db_engine.dispose())
    else:
        asyncio.run(db_engine.dispose(close=False))


@contextlib.contextmanager
def managed_db(general_config):
    '''Context manager: set up DB engine, yield it, then dispose on exit.'''
    db_engine = setup_db(general_config)
    try:
        yield db_engine
    finally:
        dispose_db_engine(db_engine)


def instrument_sqlalchemy(db_engine=None) -> None:
    '''Instrument SQLAlchemy with the active OpenTelemetry tracer.

    skip_dep_check: the instrumentor's own version gate caps SQLAlchemy at < 2.1.0
    (opentelemetry-python-contrib#5118), so on 2.1.x it logs an error and
    instruments nothing -- the db pod emitted no SQL spans from the 2.1.4 bump on.
    The cap is lifted upstream but not yet released; 0.66b1 produces spans on
    2.1.6 (test_instrument_sqlalchemy.py asserts it). Drop the flag once an
    instrumentor release carries the wider range.
    '''
    kwargs = {
        'skip_dep_check': True,
        'tracer_provider': trace.get_tracer_provider(),
        'enable_commenter': True,
        'commenter_options': {},
    }
    if db_engine is not None:
        kwargs['engine'] = db_engine.sync_engine
    SQLAlchemyInstrumentor().instrument(**kwargs)
