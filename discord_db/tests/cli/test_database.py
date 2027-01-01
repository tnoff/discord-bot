'''Tests for the standalone persistence CLI entrypoint.

The construction tests here deliberately patch as little as possible. On
media_search MR 3 both suites patched the same factory, so `diff-cover` read
100% while nothing exercised the real construction at all — the failure this
file is written against. `test_run_builds_stores_that_serve` patches only the
process-level collaborators (observability, the engine context manager, and the
blocking run) and lets every store, the server and the wiring be real, then
drives a route through the object `run()` actually built.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails the secrets scan.
import asyncio
import contextlib

import pytest
from aiohttp.test_utils import TestClient, TestServer
from click.testing import CliRunner
from sqlalchemy import text

from discord_core.cli._lib import pod_setup
from discord_core.exceptions import DiscordBotException
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase

from discord_db.cli import database as database_cli
from discord_db.clients.guild_analytics_client import GuildAnalyticsClient
from discord_db.clients.markov_client import MarkovClient
from discord_db.clients.playlist_client import PlaylistClient
from discord_db.cogs.music_helpers.video_cache_client import VideoCacheClient

from testing.db_helpers import fake_engine  # pylint: disable=unused-import
from testing.signal_support import capture_signals, fire_sigterm
from testing.api_paths import under
from testing.loop_lag_support import runs_beside_the_loop_lag_monitor

GUILD_ID = 8675


class _HealthServerConfig:
    def __init__(self, enabled):
        self.enabled = enabled
        self.port = 18080
        self.bind_address = '127.0.0.1'


class _Monitoring:
    def __init__(self, enabled, tracing=None):
        self.health_server = _HealthServerConfig(enabled)
        # run() resolves the span-suppression toggles off this; None means
        # "no tracing block configured", which resolves to the defaults.
        self.tracing = tracing


class _GeneralConfig:
    '''Stand-in for GeneralConfig with the fields run() reads.'''
    def __init__(self, *, monitoring=None, run_migrations=False,
                 sql_connection_statement='postgresql://u:p@db:5432/discord',
                 database_shard_id=0, database_shard_count=1):
        self.monitoring = monitoring
        # Defaults to off, like the real model. run() calls the migration runner
        # before it builds anything, so a stand-in missing these attributes
        # fails every test in this file rather than the one that added them.
        self.run_migrations = run_migrations
        self.sql_connection_statement = sql_connection_statement
        self.database_shard_id = database_shard_id
        self.database_shard_count = database_shard_count


def _settings(*, cache=None, server=None):
    '''Build a minimal raw settings dict for run().'''
    return {
        'general': {'database_server': server or {}},
        'music': {'download': {'cache': cache if cache is not None else {}}},
    }


def _patch_process_collaborators(mocker, engine):
    '''Patch only what would talk to the outside world; leave construction real.'''
    mocker.patch.object(database_cli, 'setup_observability')
    mocker.patch.object(database_cli, 'instrument_sqlalchemy')
    mocker.patch.object(database_cli, 'run_pending_migrations', return_value=False)
    managed = mocker.patch.object(database_cli, 'managed_db')
    managed.return_value.__enter__.return_value = engine
    return mocker.patch.object(database_cli, 'run_database')


def test_run_wires_all_four_store_groups(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    '''All four Protocol groups are served, each by its real in-process store.'''
    run_database = _patch_process_collaborators(mocker, fake_engine)

    database_cli.run(_settings(cache={'enable_cache_files': True, 'max_cache_files': 10}),
                     _GeneralConfig())

    server = run_database.call_args.args[0]
    assert isinstance(server._guild_analytics_store, GuildAnalyticsClient)  # pylint: disable=protected-access
    assert isinstance(server._markov_store, MarkovClient)  # pylint: disable=protected-access
    assert isinstance(server._playlist_store, PlaylistClient)  # pylint: disable=protected-access
    assert isinstance(server._video_cache_store, VideoCacheClient)  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_run_builds_stores_that_serve(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    '''
    The server `run()` builds answers a real request against real postgres.

    This is the test that would have caught the media_search MR 3 gap: every
    store, the session generator and the route table are the real ones, and the
    only things patched are the process-level collaborators. A wiring mistake --
    a store built on the wrong generator, a group left unregistered -- fails
    here rather than at pod start.
    '''
    run_database = _patch_process_collaborators(mocker, fake_engine)
    database_cli.run(_settings(), _GeneralConfig())
    server = run_database.call_args.args[0]

    async with TestClient(TestServer(server.build_app())) as client:
        created = await client.post(under('discord_db', '/database/playlist/create_playlist'),
                                    json={'guild_id': GUILD_ID, 'name': 'road trip'})
        listed = await client.post(under('discord_db', '/database/playlist/list_playlists'),
                                   json={'guild_id': GUILD_ID})
        assert created.status == 200
        assert listed.status == 200
        names = [item['name'] for item in (await listed.json())['result']]

    assert 'road trip' in names


@pytest.mark.asyncio
async def test_disabled_cache_leaves_routes_off(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    '''
    With the catalog disabled the video_cache routes are not registered at all.

    404 rather than a 500 or an empty answer is the designed behaviour for a
    group with no store: `async_retry_broker_command` propagates it immediately
    instead of laddering, so a misconfigured pod fails loudly and fast.
    '''
    run_database = _patch_process_collaborators(mocker, fake_engine)
    database_cli.run(_settings(cache={'enable_cache_files': False}), _GeneralConfig())
    server = run_database.call_args.args[0]
    assert server._video_cache_store is None  # pylint: disable=protected-access

    async with TestClient(TestServer(server.build_app())) as client:
        response = await client.post(under('discord_db', '/database/video_cache/get_cache_count'), json={})

    assert response.status == 404


def test_run_raises_when_no_dsn_is_set(mocker):
    '''No DSN is fatal here, not a warning.

    Every other pod can degrade without a database. This one IS the database, so
    coming up and serving 404s would present a configuration error as an empty
    catalog -- the bot would render "no playlists" rather than fail.
    '''
    run_database = _patch_process_collaborators(mocker, None)

    with pytest.raises(DiscordBotException) as exc:
        database_cli.run(_settings(), _GeneralConfig())

    assert 'sql_connection_statement' in str(exc.value)
    run_database.assert_not_called()


def test_video_cache_policy_is_pod_side(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    '''max_cache_files and the size ceiling come from this pod's config, not the wire.

    They describe the catalog the persistence tier owns. Sending them per request
    would let two callers disagree about one catalog's policy, which is why the
    Protocol does not carry them.
    '''
    run_database = _patch_process_collaborators(mocker, fake_engine)

    database_cli.run(
        _settings(cache={'enable_cache_files': True, 'max_cache_files': 42,
                         'max_cache_size_mb': 8}),
        _GeneralConfig())

    store = run_database.call_args.args[0]._video_cache_store  # pylint: disable=protected-access
    assert store.max_cache_files == 42
    assert store.max_cache_size_bytes == 8 * 1024 * 1024


def test_build_video_cache_store_defaults_max_cache_files_when_absent(mocker):
    '''
    Caching on with max_cache_files omitted falls back to the shared default.

    Migrated from tests/test_cli_broker.py with MR 4a rather than deleted: the
    broker used to construct this client and carried this guard, and it now
    constructs an HTTP store that holds no eviction policy at all. The crash it
    protects against did not move with the caller -- a None here still breaks
    ready_remove's `cache_count - self.max_cache_files` subtraction, just on this
    pod now. Deleting a regression test because its subject changed address is
    how the regression comes back.
    '''
    store = database_cli.build_video_cache_store({'enable_cache_files': True}, mocker.MagicMock())
    assert store.max_cache_files == 2048


def test_run_binds_the_configured_host_port(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    '''An explicit general.database_server overrides the 0.0.0.0:8085 default.'''
    run_database = _patch_process_collaborators(mocker, fake_engine)

    database_cli.run(_settings(server={'host': '127.0.0.1', 'port': 9999}), _GeneralConfig())

    server = run_database.call_args.args[0]
    assert server._host == '127.0.0.1'  # pylint: disable=protected-access
    assert server._port == 9999  # pylint: disable=protected-access


def test_a_shard_of_a_sharded_db_is_told_which_one_and_checks_its_guilds_at_start(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    '''The server guards its shard, and the start check refuses another shard's guilds before anything is served.'''
    run_database = _patch_process_collaborators(mocker, fake_engine)
    refuse = mocker.patch.object(database_cli, 'refuse_foreign_guilds', new=mocker.AsyncMock())

    database_cli.run(_settings(), _GeneralConfig(database_shard_id=1, database_shard_count=3))

    server = run_database.call_args.args[0]
    assert (server._shard_index, server._shard_count) == (1, 3)  # pylint: disable=protected-access
    (check,) = run_database.call_args.kwargs['start_checks']
    await_result = check()
    assert refuse.call_args.args[1:] == (1, 3)
    await_result.close()


def test_default_port_is_the_servers_own(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    '''The default comes from database_server.DEFAULT_PORT, not a second copy.'''
    run_database = _patch_process_collaborators(mocker, fake_engine)

    database_cli.run(_settings(), _GeneralConfig())

    server = run_database.call_args.args[0]
    assert server._port == database_cli.DEFAULT_PORT  # pylint: disable=protected-access
    assert server._host == '0.0.0.0'  # pylint: disable=protected-access


def test_health_server_built_when_enabled(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    '''An enabled health_server gets the pod's engine, which is what it probes.'''
    run_database = _patch_process_collaborators(mocker, fake_engine)

    database_cli.run(_settings(), _GeneralConfig(monitoring=_Monitoring(True)))

    health_server = run_database.call_args.args[1]
    assert health_server._db_engine is fake_engine  # pylint: disable=protected-access
    assert health_server.port == 18080
    assert health_server.bind_address == '127.0.0.1'


@pytest.mark.parametrize('monitoring', [None, _Monitoring(False)],
                         ids=['no-monitoring', 'disabled'])
def test_health_server_skipped_when_off(mocker, fake_engine, monitoring):  # pylint: disable=redefined-outer-name
    '''No health server when monitoring is absent or the server is disabled.'''
    run_database = _patch_process_collaborators(mocker, fake_engine)

    database_cli.run(_settings(), _GeneralConfig(monitoring=monitoring))

    assert run_database.call_args.args[1] is None


@pytest.mark.asyncio
async def test_session_generator_opens_a_session(fake_engine):  # pylint: disable=redefined-outer-name
    '''The generator yields a usable AsyncSession bound to the pod's engine.'''

    generator = database_cli.build_session_generator(fake_engine)
    async with generator() as session:
        result = await session.execute(text('SELECT 1'))

    assert result.scalar() == 1


def _shutdown_collaborators(mocker):
    '''Build the async collaborator mocks main_loop drives.'''
    server = mocker.Mock()
    server.serve = mocker.AsyncMock()
    server.drain_and_stop = mocker.AsyncMock()
    return server


@pytest.mark.asyncio
async def test_main_loop_drains_on_shutdown(mocker):
    '''SIGTERM sets the stop event and the server is drained in the finally.'''
    server = _shutdown_collaborators(mocker)
    health_server = mocker.Mock()
    health_server.serve = mocker.AsyncMock()
    captured = capture_signals(mocker)

    await asyncio.gather(database_cli.main_loop(server, health_server),
                         fire_sigterm(captured))

    server.serve.assert_awaited_once()
    health_server.serve.assert_awaited_once()
    server.drain_and_stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_runs_without_health(mocker):
    '''A pod with no health server still serves and still drains.'''
    server = _shutdown_collaborators(mocker)
    captured = capture_signals(mocker)

    await asyncio.gather(database_cli.main_loop(server, None), fire_sigterm(captured))

    server.serve.assert_awaited_once()
    server.drain_and_stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_server_drains_even_if_serve_dies(mocker):
    '''
    A serve() that raises still reaches drain_and_stop.

    The drain lives in a finally for this reason: a bind failure on 8085 that
    skipped the drain would leave the aiohttp runner holding the port while the
    process lingers, and the restart then fails on address-in-use rather than on
    the original error.
    '''
    server = _shutdown_collaborators(mocker)
    server.serve.side_effect = OSError('address already in use')
    captured = capture_signals(mocker)

    # The runner now raises the failure once the pod has drained (core 3.75); older cores swallowed it. The drain
    # is what this is about, and it must hold under both.
    with contextlib.suppress(OSError):
        await asyncio.gather(database_cli.main_loop(server, None), fire_sigterm(captured))

    server.drain_and_stop.assert_awaited_once()


def test_run_database_schedules_the_loop(mocker):
    '''run_database hands main_loop to run_loop rather than driving it itself.'''
    run_loop = mocker.patch.object(database_cli, 'run_loop')
    # MagicMock, not the AsyncMock autospec would give: patching a coroutine
    # function with an AsyncMock makes every call return a fresh coroutine, so
    # the identity assertion below would compare two different objects and the
    # unawaited coroutine would warn.
    main_loop = mocker.patch.object(database_cli, 'main_loop', new=mocker.MagicMock())

    database_cli.run_database('server', 'health')

    main_loop.assert_called_once_with('server', 'health', None, None, None, None, None)
    run_loop.assert_called_once_with(main_loop.return_value)


def test_main_reads_config_then_runs(mocker):
    '''The click command parses the config file and hands both halves to run().'''
    parse = mocker.patch.object(pod_setup, 'parse_and_validate_config',
                                return_value=({'general': {}}, 'general-config'))
    run = mocker.patch.object(database_cli, 'run')

    database_cli.main.callback('/etc/discord.cnf', None, False)

    parse.assert_called_once_with('/etc/discord.cnf')
    run.assert_called_once_with({'general': {}}, 'general-config')


def test_migrations_run_before_anything_is_built(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    """The schema is brought to head before the engine, and long before a port.

    Order is the whole point and it is invisible at the call site. Two reasons
    it cannot move: a process should not serve a schema it has not verified, and
    alembic/env.py calls asyncio.run() at module scope, so running this inside
    run_loop raises "asyncio.run() cannot be called from a running event loop"
    at pod start rather than in CI.
    """
    order = []
    mocker.patch.object(database_cli, 'setup_observability')
    mocker.patch.object(database_cli, 'instrument_sqlalchemy')
    mocker.patch.object(database_cli, 'run_pending_migrations',
                        side_effect=lambda _config: order.append('migrations') or True)
    managed = mocker.patch.object(database_cli, 'managed_db')
    managed.return_value.__enter__.side_effect = (
        lambda: order.append('engine') or fake_engine
    )
    mocker.patch.object(database_cli, 'run_database',
                        side_effect=lambda *_args, **_kwargs: order.append('serve'))

    database_cli.run(_settings(), _GeneralConfig(run_migrations=True))

    assert order == ['migrations', 'engine', 'serve']


def test_migration_failure_stops_the_pod_starting(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    """A chain that will not apply must not become a pod that serves anyway.

    The runner raising here is what makes a bad schema a CrashLoop -- visible,
    and caught by the rollout's progressDeadlineSeconds -- rather than a healthy
    pod answering queries against a database in an unknown state.
    """
    mocker.patch.object(database_cli, 'setup_observability')
    mocker.patch.object(database_cli, 'instrument_sqlalchemy')
    mocker.patch.object(database_cli, 'run_pending_migrations',
                        side_effect=DiscordBotException('chain is broken'))
    managed = mocker.patch.object(database_cli, 'managed_db')
    managed.return_value.__enter__.return_value = fake_engine
    run_database = mocker.patch.object(database_cli, 'run_database')

    with pytest.raises(DiscordBotException):
        database_cli.run(_settings(), _GeneralConfig(run_migrations=True))

    run_database.assert_not_called()
    managed.assert_not_called()


def test_copy_to_sqlite_replaces_serving(mocker):
    '''--copy-to-sqlite runs the copy and never starts the server.'''
    mocker.patch.object(pod_setup, 'parse_and_validate_config',
                        return_value=({'general': {}}, 'general-config'))
    run = mocker.patch.object(database_cli, 'run')
    copy = mocker.patch.object(database_cli, 'copy_from_config',
                               return_value={'guild': (3, 'ab' * 32)})
    result = CliRunner().invoke(database_cli.main, ['/etc/discord.cnf', '--copy-to-sqlite',
                                                    '/data/discord.db', '--allow-extra-tables'])
    assert result.exit_code == 0, result.output
    copy.assert_called_once_with('general-config', '/data/discord.db', True)
    run.assert_not_called()
    assert 'guild: 3 rows, sha256 abababababababab' in result.output
    assert 'Verified and wrote /data/discord.db' in result.output


def test_copy_to_sqlite_failure_is_a_clean_error(mocker):
    '''A refusal prints one line and exits non-zero instead of a traceback.'''
    mocker.patch.object(pod_setup, 'parse_and_validate_config',
                        return_value=({'general': {}}, 'general-config'))
    mocker.patch.object(database_cli, 'copy_from_config',
                        side_effect=DiscordBotException('/data/discord.db already exists'))
    result = CliRunner().invoke(database_cli.main, ['/etc/discord.cnf', '--copy-to-sqlite',
                                                    '/data/discord.db'])
    assert result.exit_code == 1
    assert 'Error: /data/discord.db already exists' in result.output
    assert 'Traceback' not in result.output


def test_allow_extra_tables_needs_the_copy_flag(mocker):
    '''The modifier alone is a usage error, so it cannot be mistaken for doing something.'''
    parse = mocker.patch.object(pod_setup, 'parse_and_validate_config')
    result = CliRunner().invoke(database_cli.main, ['/etc/discord.cnf', '--allow-extra-tables'])
    assert result.exit_code == 2
    assert 'only applies with --copy-to-sqlite' in result.output
    parse.assert_not_called()


def _markov_settings(**general):
    settings = _settings()
    settings['general'] = {**settings['general'], 'include': {'markov': True}, **general}
    return settings


def test_the_markov_loop_is_off_unless_included(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    run_database = _patch_process_collaborators(mocker, fake_engine)
    database_cli.run(_settings(), _GeneralConfig())
    assert run_database.call_args.args[2:] == ([], None, None)


def test_the_markov_loop_needs_the_dispatcher_url(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    run_database = _patch_process_collaborators(mocker, fake_engine)
    with pytest.raises(DiscordBotException, match='dispatch_http_url'):
        database_cli.run(_markov_settings(), _GeneralConfig())
    run_database.assert_not_called()


def test_the_engine_is_handed_to_the_runner_to_dispose(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    '''The pod disposes its engine in CLOSING, so the runner is given the engine run() built.'''
    run_database = _patch_process_collaborators(mocker, fake_engine)
    database_cli.run(_settings(), _GeneralConfig())
    assert run_database.call_args.kwargs['db_engine'] is fake_engine


def test_the_markov_loop_is_built_on_the_local_store(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    run_database = _patch_process_collaborators(mocker, fake_engine)
    settings = _markov_settings(dispatch_http_url='http://dispatcher:8084')
    settings['markov'] = {'loop_sleep_interval': 5}
    database_cli.run(settings, _GeneralConfig())
    server, _, loops, dispatcher, _ = run_database.call_args.args
    assert dispatcher._base_url == 'http://dispatcher:8084'  # pylint: disable=protected-access
    assert [pair.cog_name for pair in loops] == ['markov']
    assert loops[0].sleep_interval == 5
    # The loop writes through the very store the routes serve: no HTTP hop to itself.
    assert loops[0].request.__self__.markov_store is server._markov_store  # pylint: disable=protected-access


@pytest.mark.asyncio
async def test_main_loop_walks_the_pod_lifecycle_and_stops_the_loops_with_the_server(mocker):
    '''Draining from the first step, so loops read as stopped while they go; the dispatcher client closes later.'''
    seen = {}
    server = _shutdown_collaborators(mocker)
    server.drain_and_stop.side_effect = lambda: seen.setdefault('server drain', POD_LIFECYCLE.phase)
    loop = mocker.Mock()
    loop.check_job = 'markov_check'
    loop.start = mocker.Mock(side_effect=lambda event: seen.setdefault('loop start', POD_LIFECYCLE.phase))
    loop.stop = mocker.AsyncMock(side_effect=lambda: seen.setdefault('loop stop', POD_LIFECYCLE.phase))
    worker = mocker.Mock()
    worker.start = mocker.Mock()
    worker.stop = mocker.AsyncMock(side_effect=lambda: seen.setdefault('backup stop', POD_LIFECYCLE.phase))
    dispatcher = mocker.Mock()
    dispatcher.close = mocker.AsyncMock(side_effect=lambda: seen.setdefault('dispatcher close', POD_LIFECYCLE.phase))
    engine = mocker.Mock()
    engine.dispose = mocker.AsyncMock(side_effect=lambda: seen.setdefault('engine dispose', POD_LIFECYCLE.phase))
    captured = capture_signals(mocker)

    await asyncio.gather(database_cli.main_loop(server, None, [loop], dispatcher, worker, engine),
                         fire_sigterm(captured))

    # The engine goes in CLOSING, after the loops and the server have drained, on the loop that owns its connections.
    assert seen == {'loop start': Phase.STARTING, 'loop stop': Phase.DRAINING, 'backup stop': Phase.DRAINING,
                    'server drain': Phase.DRAINING, 'dispatcher close': Phase.CLOSING,
                    'engine dispose': Phase.CLOSING}
    engine.dispose.assert_awaited_once_with()
    assert POD_LIFECYCLE.phase == Phase.STOPPED
    # Filed under the name its health server files the pod under, which is the pod's service name
    # without the discord- prefix: it was 'database' until the pod label was made to match the job label.
    assert [observation.attributes['pod'] for observation in POD_LIFECYCLE.observations()] == ['db']


@pytest.mark.asyncio
async def test_main_loop_runs_the_loops_between_start_and_drain(mocker):
    order = []
    server = _shutdown_collaborators(mocker)
    server.drain_and_stop.side_effect = lambda: order.append('drain')
    loop = mocker.Mock()
    loop.check_job = 'markov_check'
    loop.start = mocker.Mock(side_effect=lambda event: order.append('start'))
    loop.stop = mocker.AsyncMock(side_effect=lambda: order.append('stop'))
    dispatcher = mocker.Mock()
    dispatcher.close = mocker.AsyncMock(side_effect=lambda: order.append('close'))
    captured = capture_signals(mocker)

    await asyncio.gather(database_cli.main_loop(server, None, [loop], dispatcher), fire_sigterm(captured))

    # The server refuses requests and the loop stops in the same step; neither waits for the other.
    assert order[0] == 'start'
    assert sorted(order[1:3]) == ['drain', 'stop']
    assert order[3] == 'close'


def test_the_entrypoint_logs_through_the_main_logger():
    '''Only the 'main' logger has the OTLP handler, so a module-named logger ships nothing to Loki.

    The markov loop is handed this logger (#1358); under __name__ its errors never left the pod.'''
    assert database_cli.logger.name == 'main'


def test_the_markov_loop_logs_through_the_main_logger(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    run_database = _patch_process_collaborators(mocker, fake_engine)
    database_cli.run(_markov_settings(dispatch_http_url='http://dispatcher:8082'), _GeneralConfig())
    loops = run_database.call_args.args[2]
    assert loops[0].logger.name == 'main'


def test_the_backup_worker_is_off_unless_enabled(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    run_database = _patch_process_collaborators(mocker, fake_engine)
    database_cli.run(_settings(), _GeneralConfig())
    assert run_database.call_args.args[4] is None


def test_the_backup_worker_is_built_when_enabled(mocker, fake_engine):  # pylint: disable=redefined-outer-name
    run_database = _patch_process_collaborators(mocker, fake_engine)
    mocker.patch.object(database_cli, 'build_backup_worker', return_value='worker')
    settings = _settings()
    settings['backup'] = {'enabled': True, 'bucket': 'b'}
    database_cli.run(settings, _GeneralConfig())
    assert run_database.call_args.args[4] == 'worker'


@pytest.mark.asyncio
async def test_main_loop_runs_the_backup_worker_between_start_and_drain(mocker):
    order = []
    server = _shutdown_collaborators(mocker)
    server.drain_and_stop.side_effect = lambda: order.append('drain')
    worker = mocker.Mock()
    worker.start = mocker.Mock(side_effect=lambda event: order.append('start'))
    worker.stop = mocker.AsyncMock(side_effect=lambda: order.append('stop'))
    captured = capture_signals(mocker)

    await asyncio.gather(database_cli.main_loop(server, None, backup_worker=worker), fire_sigterm(captured))

    assert order[0] == 'start'
    assert sorted(order[1:]) == ['drain', 'stop']


def test_database_entrypoint_runs_its_loop_beside_the_lag_monitor():
    '''The db pod's own run_loop exports event_loop_lag_seconds, so its manifest documents it.'''
    assert runs_beside_the_loop_lag_monitor(database_cli.run_loop)
