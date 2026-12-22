'''Tests for the gateway's CLI entrypoint (discord_gateway.cli.bot).'''
import logging as stdlib_logging
import asyncio
from tempfile import NamedTemporaryFile
from unittest.mock import MagicMock, AsyncMock, patch

from click.testing import CliRunner
import pytest
from yaml import dump


from discord_core.cli._lib.gateway import build_bot
from discord_core.cli._lib.pod_runner import Worker
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase

from discord_gateway.cli import bot as bot_cli
from discord_gateway.cli.bot import cog_client_closers, main, main_loop, register_lifecycle_ready

from testing.helpers import fake_bot_yielder, FakeGuild
from testing.pod_cli_support import invoke_main_with_health_server, invoke_with_config


def test_run_with_no_args():
    '''
    Throw error with no config options
    '''
    runner = CliRunner()
    result = runner.invoke(main, [])
    assert "Error: Missing argument 'CONFIG_FILE'" in result.output


def test_run_no_file():
    '''
    Test with no config file
    '''
    with NamedTemporaryFile() as temp_config:
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        assert 'General config section required' in str(result.exception)


def test_run_config_but_no_data():
    '''
    An empty general config is now schema-valid (discord_token is optional so
    gateway-less broker/downloader don't need it), but the bot CLI still refuses to
    run without its required HA wiring / token.
    '''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {},
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        assert result.exit_code == 1
        assert 'required' in str(result.exception)


@pytest.mark.asyncio
async def test_run_config_only_token(mocker):
    '''
    Run with only token
    '''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
            },
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        await asyncio.sleep(.01)
        assert result.exception is None


@pytest.mark.asyncio
async def test_run_config_reject_list(mocker):
    '''
    Leave server within rejectlist
    '''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        fake_guild = FakeGuild()
        guilds = [fake_guild]
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
                'rejectlist_guilds': [
                    fake_guild.id,
                ],
            }
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)

        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=guilds))
        runner = CliRunner()
        runner.invoke(main, [temp_config.name])
        await asyncio.sleep(.01)
        assert guilds[0].left_guild is True


@pytest.mark.asyncio
async def test_run_config_no_reject_list(mocker):
    '''
    Run config with no checklist
    '''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
            }
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        guilds = [FakeGuild()]
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=guilds))
        runner = CliRunner()
        runner.invoke(main, [temp_config.name])
        await asyncio.sleep(.01)
        assert guilds[0].left_guild is False


@pytest.mark.asyncio
async def test_run_config_with_intents(mocker):
    '''
    Run config with intents
    '''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
                'intents': [
                    'members',
                ]
            },
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        await asyncio.sleep(.01)
        assert result.exception is None


pytestmark = pytest.mark.usefixtures('quiet_pod_lifecycle')


@pytest.fixture(autouse=True, name='pod_failures')
def _pod_failures(mocker):
    '''
    What the pod ends with. The fake bot's connection returns at once, so the pod ends on it and run_pod raises; in
    the process that is the exit code, here it is collected, so no task is left holding an exception nobody read.
    '''
    failures = []
    real_run_loop = bot_cli.run_loop

    def run_loop(coro):
        async def collect():
            try:
                await coro
            except DiscordBotException as failure:
                failures.append(failure)
        real_run_loop(collect())
    mocker.patch.object(bot_cli, 'run_loop', run_loop)
    return failures


class _Bot:
    '''A bot that notes what the pod does with it and connects until it is closed, as discord.py's does.'''
    def __init__(self, events, on_start=None, fail=None, ready=False):
        self.events = events
        self.on_start = on_start
        self.fail = fail
        self.ready = ready
        self._closed = asyncio.Event()

    def is_closed(self):
        return self._closed.is_set()

    def is_ready(self):
        return self.ready

    async def start(self, token):
        self.events.append(f'start {token}')
        if self.on_start:
            await self.on_start()
        if self.fail:
            raise self.fail
        await self._closed.wait()

    async def add_cog(self, cog):
        self.events.append(f'add {cog.name}')

    async def close(self):
        self.events.append('close')
        self._closed.set()

    async def __aenter__(self):
        self.events.append('bot entered')
        return self

    async def __aexit__(self, *_args):
        self.events.append('bot left')


class _Cog:
    '''A cog that notes when it is unloaded.'''
    def __init__(self, events, name='cog', fail=None):
        self.events = events
        self.name = name
        self.fail = fail

    async def cog_unload(self):
        self.events.append(f'unload {self.name}')
        if self.fail:
            raise self.fail


@pytest.mark.asyncio(loop_scope="session")
async def test_sigterm_unloads_every_cog_then_closes_the_bot_then_the_clients(sigterm):
    '''Cogs are added before the connection starts, unloaded while it is up, and the clients close last.'''
    events = []
    bot = _Bot(events, on_start=lambda: _deliver(sigterm))
    client_close = AsyncMock(side_effect=lambda: events.append('client closed'))

    await main_loop(bot, [_Cog(events, 'one'), _Cog(events, 'two')], 'tok', closers=[client_close])

    assert events == ['bot entered', 'add one', 'add two', 'start tok', 'unload one', 'unload two', 'close',
                      'client closed', 'bot left']
    assert POD_LIFECYCLE.phase == Phase.STOPPED


async def _deliver(sigterm):
    sigterm()


class _LoopCog(_Cog):
    '''A cog that runs a loop for the pod, as the music cog does.'''
    def pod_workers(self):
        def start(stop, _health):
            async def run():
                self.events.append('loop running')
                await stop.wait()
                await asyncio.sleep(0)  # the run it was on
                self.events.append('loop stopped')
            return [run()]
        return [Worker('loop', start, watched=False)]


@pytest.mark.asyncio(loop_scope="session")
async def test_the_cogs_loops_stop_before_the_cogs_unload_and_the_bot_closes(sigterm):
    '''DRAINING stops what claims work first, with the connection up; only then are the players torn down.'''
    events = []

    async def terminate():
        await asyncio.sleep(0.01)  # after the loops have started
        sigterm()

    bot = _Bot(events, on_start=terminate)
    await main_loop(bot, [_LoopCog(events)], 'tok')
    assert events == ['bot entered', 'add cog', 'loop running', 'start tok', 'loop stopped', 'unload cog', 'close',
                      'bot left']


class _HungCog(_Cog):
    async def cog_unload(self):
        await asyncio.Event().wait()


@pytest.mark.asyncio(loop_scope="session")
async def test_a_cog_that_hangs_in_unload_is_given_up_on_and_the_bot_still_closes(sigterm, mocker, caplog):
    '''The budget is inside the pod's grace period: past it the bot is closed regardless, and it is logged.'''
    mocker.patch('discord_gateway.cli.bot.UNLOAD_SECONDS', 0.01)
    events = []
    bot = _Bot(events, on_start=lambda: _deliver(sigterm))
    await main_loop(bot, [_HungCog(events)], 'tok')
    assert events[-2:] == ['close', 'bot left']
    assert 'still unloading' in caplog.text


@pytest.mark.asyncio(loop_scope="session")
async def test_a_cog_that_fails_to_unload_does_not_stop_the_drain(sigterm):
    '''The failure is logged and the next cog, the bot close and the clients still go.'''
    events = []
    bot = _Bot(events, on_start=lambda: _deliver(sigterm))
    await main_loop(bot, [_Cog(events, 'bad', fail=ValueError('unload error')), _Cog(events, 'good')], 'tok')
    assert events[-4:] == ['unload bad', 'unload good', 'close', 'bot left']


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.usefixtures('sigterm')
async def test_a_connection_that_ends_on_its_own_drains_the_pod_and_raises():
    '''A bot that dies for any reason but being closed ends the pod, cleanly drained, and the process exits non-zero.'''
    events = []
    bot = _Bot(events, fail=RuntimeError('unexpected error'))
    closer = AsyncMock()
    with pytest.raises(RuntimeError, match='unexpected error'):
        await main_loop(bot, [_Cog(events)], 'tok', closers=[closer])
    assert events[-3:] == ['unload cog', 'close', 'bot left']
    closer.assert_awaited_once()
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.usefixtures('sigterm')
async def test_a_connection_that_returns_without_being_asked_also_ends_the_pod():
    '''bot.start returning is the connection gone; the pod does not sit there with nothing to serve.'''
    events = []
    bot = _Bot(events)
    bot._closed.set()  # pylint: disable=protected-access
    with pytest.raises(DiscordBotException, match='ended without being asked'):
        await main_loop(bot, [], 'tok')
    assert events == ['bot entered', 'start tok', 'bot left']
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.usefixtures('sigterm')
async def test_a_connection_that_is_cancelled_also_ends_the_pod():
    '''A cancelled bot.start is a connection gone like any other, not a quiet exit.'''
    events = []
    bot = _Bot(events, fail=asyncio.CancelledError())
    with pytest.raises(DiscordBotException, match='was cancelled'):
        await main_loop(bot, [], 'tok')
    assert POD_LIFECYCLE.phase == Phase.STOPPED


@pytest.mark.asyncio(loop_scope="session")
async def test_the_connection_is_a_watched_worker_that_is_healthy_while_the_bot_is_ready(sigterm):
    '''worker_healthy has a series for the connection: it records success each check while the bot is ready.'''
    events = []
    seen = {}

    async def look():
        await asyncio.sleep(0.02)
        health = LOOP_HEALTH.get('bot')
        seen['registered'] = health is not None
        seen['seconds since success'] = health.seconds_since_success
        sigterm()

    bot = _Bot(events, ready=True, on_start=look)
    with patch('discord_gateway.cli.bot.CONNECTION_CHECK_SECONDS', 0.005):
        await main_loop(bot, [], 'tok')
    assert seen['registered']
    assert seen['seconds since success'] < 0.5


def test_every_client_a_cog_built_is_closed_by_the_pod():
    '''The commands pod's client and the music cog's broker client each own a session; the pod closes them.'''
    commands, broker, other = MagicMock(), MagicMock(), MagicMock()
    music = MagicMock(commands_client=commands, broker_client=broker)
    role = MagicMock(commands_client=other, spec=['commands_client'])
    bare = MagicMock(spec=[])
    stub = MagicMock(commands_client=MagicMock(spec=[]), spec=['commands_client'])

    assert cog_client_closers([music, role, bare, stub]) == [commands.close, broker.close, other.close]


@pytest.mark.asyncio(loop_scope="session")
async def test_main_loop_serves_the_health_server():
    '''The health server is served for the life of the pod.'''
    health = MagicMock()
    health.serve = AsyncMock()
    bot = _Bot([])
    bot._closed.set()  # pylint: disable=protected-access
    with pytest.raises(DiscordBotException):
        await main_loop(bot, [], 'token', health_server=health)
    health.serve.assert_called_once()


@pytest.mark.asyncio(loop_scope="session")
async def test_a_second_signal_closes_the_bot_only_once(sigterm):
    '''A second SIGTERM while draining changes nothing: the bot is closed once.'''
    events = []

    async def twice():
        sigterm()
        await asyncio.sleep(0)
        sigterm()
    await main_loop(_Bot(events, on_start=twice), [], 'token')
    assert events.count('close') == 1


def _assert_connection_ended(pod_failures):
    '''The fake bot's connection returns at once, which ends the pod: the process would exit non-zero with that.'''
    [failure] = pod_failures
    assert isinstance(failure, DiscordBotException)
    assert 'ended without being asked' in str(failure)


def test_main_runner_no_event_loop(mocker, pod_failures):
    '''main_runner falls through to asyncio.run (lines 318-319, 325-326) when no loop is running'''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {'general': {'discord_token': 'foo', 'dispatch_http_url': 'http://localhost:8082',
                                   'commands_http_url': 'http://localhost:8086',
                                      'database_http_url': 'http://localhost:8085'}}
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        assert result.exception is None
        _assert_connection_ended(pod_failures)


def _patch_otlp(mocker):
    '''Patch all OpenTelemetry symbols to avoid real network connections'''
    for name in [
        'TracerProvider', 'RequestsInstrumentor', 'RedisInstrumentor',
        'OTLPSpanExporter', 'BatchSpanProcessor', 'get_aggregated_resources',
        'OTELResourceDetector', 'OTLPMetricExporter', 'PeriodicExportingMetricReader',
        'MeterProvider', 'set_meter_provider', 'LoggerProvider', 'set_logger_provider',
        'OTLPLogExporter', 'BatchLogRecordProcessor',
    ]:
        mocker.patch(f'discord_core.cli._lib.common.{name}')
    mocker.patch('discord_core.cli._lib.common.trace')
    # LoggingHandler mock is added to the root logger; .level must be an int or
    # callHandlers() raises TypeError on "record.levelno >= hdlr.level"
    mock_handler = MagicMock(spec=stdlib_logging.Handler)
    mock_handler.level = stdlib_logging.NOTSET
    mocker.patch('discord_core.cli._lib.common.LoggingHandler', return_value=mock_handler)


@pytest.mark.asyncio
async def test_main_with_otlp_enabled(mocker):
    '''setup_otlp wires the exporters and attaches the batch span processor'''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
                'monitoring': {'otlp': {'enabled': True}},
            }
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        _patch_otlp(mocker)
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        await asyncio.sleep(.01)
        assert result.exception is None


@pytest.mark.asyncio
async def test_main_with_otlp_retired_filter_keys_ignored(mocker):
    '''
    A ConfigMap still carrying the retired filter_high_volume_spans /
    high_volume_span_patterns keys must start clean. The collector-side filter
    deploys before those keys are removed from docker-apps, so this is the
    state every pod runs in during that window.
    '''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
                'monitoring': {
                    'otlp': {
                        'enabled': True,
                        'filter_high_volume_spans': True,
                        'high_volume_span_patterns': [r'^utils\.retry_command_async$'],
                    },
                },
            }
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        _patch_otlp(mocker)
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        await asyncio.sleep(.01)
        assert result.exception is None


@pytest.mark.asyncio
async def test_main_with_tracing_block(mocker):
    '''
    A ConfigMap carrying the monitoring.tracing block starts clean.

    The counterpart to the retired-keys test above, over the same yaml -> click ->
    pydantic path the deployed ConfigMap actually takes. tests/checks/test_tracing_wiring.py
    proves the values reach the objects that read them; this proves the block
    parses where it is really written, with every toggle in its non-default
    position so a typo in any field name would fail here.
    '''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
                'monitoring': {
                    'otlp': {'enabled': True},
                    'tracing': {
                        'suppress_db_probe_auto_instrumentation': False,
                        'suppress_egress_probe_auto_instrumentation': False,
                        'suppress_download_readiness_auto_instrumentation': False,
                        'trace_queue_worker_status_poll': True,
                    },
                },
            }
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        _patch_otlp(mocker)
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        await asyncio.sleep(.01)
        assert result.exception is None


@pytest.mark.asyncio
async def test_main_with_memory_profiling(mocker):
    '''Memory profiling block executes when enabled (lines 240-245)'''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
                'monitoring': {
                    'otlp': {'enabled': False},
                    'memory_profiling': {'enabled': True},
                },
            }
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        mocker.patch('discord_core.cli._lib.common.MemoryProfiler')
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        await asyncio.sleep(.01)
        assert result.exception is None


@pytest.mark.asyncio
async def test_main_with_process_metrics(mocker):
    '''Process metrics block executes when enabled (lines 249-253)'''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
                'monitoring': {
                    'otlp': {'enabled': False},
                    'process_metrics': {'enabled': True},
                },
            }
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        mocker.patch('discord_core.cli._lib.common.ProcessMetricsProfiler')
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        await asyncio.sleep(.01)
        assert result.exception is None


@pytest.mark.asyncio
async def test_main_with_health_server_monitoring(mocker):
    '''Health server is created and passed to main_loop when monitoring.health_server.enabled=True
    (lines 138, 296-297)'''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'dispatch_http_url': 'http://localhost:8082',
                'commands_http_url': 'http://localhost:8086',
                'database_http_url': 'http://localhost:8085',
                'monitoring': {
                    'otlp': {'enabled': False},
                    'health_server': {'enabled': True},
                },
            }
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        result = await invoke_main_with_health_server(
            mocker, main, temp_config.name, 'discord_gateway.cli.health.HealthServer')
        assert result.exception is None


def test_bot_run_raises_when_dispatch_http_url_missing():
    '''cli/bot.py run() raises DiscordBotException when dispatch_http_url is absent.'''
    result = invoke_with_config(main, {'general': {'discord_token': 'foo'}})
    assert 'dispatch_http_url required' in str(result.exception)


def test_bot_run_needs_no_database_url(mocker, pod_failures):
    '''cli/bot.py run() starts without database_http_url.

    The gateway holds no database client: the history playlist is the broker's to create when it
    opens a guild, and every other playlist, markov and analytics call is the commands pod's.
    '''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {'general': {'discord_token': 'foo',
                                   'dispatch_http_url': 'http://localhost:8082',
                                   'commands_http_url': 'http://localhost:8086'}}
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
        load_cogs = mocker.patch('discord_gateway.cli.bot.load_cogs', return_value=[])
        runner = CliRunner()
        result = runner.invoke(main, [temp_config.name])
        assert result.exception is None
        _assert_connection_ended(pod_failures)
        load_cogs.assert_called_once()


def test_bot_run_raises_when_commands_http_url_missing():
    '''cli/bot.py run() refuses to start without the commands pod's URL.

    The command stubs only forward, so a bot with nowhere to forward to would come up and answer
    every command with "unavailable"; better to fail at startup.
    '''
    result = invoke_with_config(main, {'general': {'discord_token': 'foo',
                                                   'dispatch_http_url': 'http://localhost:8082'}})
    assert 'commands_http_url required' in str(result.exception)


@pytest.mark.asyncio(loop_scope="session")
async def test_gateway_is_not_ready_until_on_ready_and_never_flips_back_once_draining(sigterm):
    '''
    /ready is the kubelet's readiness probe for this pod, so the pod must reach RUNNING on the gateway's
    on_ready (a listener on a real Bot, under the event name discord.py fires) and stay out of RUNNING once
    it drains, even though on_ready fires again on every reconnect.
    '''
    seen = {}
    real = build_bot(GeneralConfig())
    register_lifecycle_ready(real)

    async def fire_ready():
        # Not dispatch(): a Bot that never logged in has no loop to schedule the listeners on
        for listener in real.extra_events['on_ready']:
            await listener()

    async def connect():
        seen['at start'] = (POD_LIFECYCLE.phase, POD_LIFECYCLE.ready)
        await fire_ready()
        seen['after ready'] = (POD_LIFECYCLE.phase, POD_LIFECYCLE.ready)
        await fire_ready()  # a reconnect
        sigterm()
        await asyncio.sleep(0.01)  # the pod is DRAINING once the signal is handled
        await fire_ready()  # a reconnect during the drain
        seen['draining'] = (POD_LIFECYCLE.phase, POD_LIFECYCLE.ready)

    await main_loop(_Bot([], on_start=connect), [], 'token')

    assert seen == {'at start': (Phase.STARTING, False), 'after ready': (Phase.RUNNING, True),
                    'draining': (Phase.DRAINING, False)}
    assert POD_LIFECYCLE.phase == Phase.STOPPED
    # The same name the health server files pod_ready_check under, and the job label's suffix (discord-gateway)
    assert [observation.attributes['pod'] for observation in POD_LIFECYCLE.observations()] == ['gateway']
