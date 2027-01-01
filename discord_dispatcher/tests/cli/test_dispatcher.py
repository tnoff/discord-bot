'''Tests for the dispatcher's CLI entrypoint (discord_dispatcher.cli.dispatcher).'''
import asyncio
from tempfile import NamedTemporaryFile
from unittest.mock import MagicMock, AsyncMock

import pytest
from pydantic import ValidationError
from yaml import dump


from discord_dispatcher.cli.dispatcher import main as dispatcher_main
from discord_dispatcher.cli.dispatcher import main_loop as dispatcher_main_loop
from discord_dispatcher.cli.dispatcher import run as dispatcher_run
from discord_dispatcher.cli.dispatcher import run_dispatcher as dispatcher_run_bot
from discord_dispatcher.cli.dispatcher import run_loop as dispatcher_run_loop
from discord_dispatcher.workers.delete_messages import RedisScanLock
from discord_dispatcher.workers.dispatch_metrics import DEFAULT_POLL_INTERVAL_SECONDS, DispatchMetrics, LOOP_DISPATCH_METRICS

from discord_core.utils.common import GeneralConfig
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import publish_worker_health
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase

from testing.helpers import fake_bot_yielder
from testing.pod_cli_support import invoke_main_with_health_server, invoke_with_config
from testing.loop_lag_support import runs_beside_the_loop_lag_monitor
from testing.pod_state_support import worker_healthy_of


pytestmark = pytest.mark.usefixtures('quiet_pod_lifecycle')


class _FakeBot:
    '''A bot that notes what the pod does with it. It is a context manager, as discord.py's is.'''
    def __init__(self, events):
        self.events = events

    async def login(self, token):
        self.events.append(f'login {token}')

    async def __aenter__(self):
        self.events.append('bot entered')
        return self

    async def __aexit__(self, *_args):
        self.events.append('bot left')


class _FakeDispatcher:
    '''The MessageDispatcher's lifecycle, noted in order. ``start`` delivers SIGTERM, so the pod runs and drains.'''
    def __init__(self, events, sigterm, phases=None):
        self.events = events
        self.sigterm = sigterm
        self.phases = phases if phases is not None else {}

    async def start(self):
        self.events.append('dispatcher start')
        self.phases['dispatcher start'] = POD_LIFECYCLE.phase
        self.sigterm()

    def start_draining(self):
        self.events.append('dispatcher refuses work')

    async def stop(self):
        self.events.append('dispatcher stop')
        self.phases['dispatcher stop'] = POD_LIFECYCLE.phase


def _redis(events):
    manager = MagicMock()
    manager.start = AsyncMock(side_effect=lambda: events.append('redis start'))
    manager.close = AsyncMock(side_effect=lambda: events.append('redis close'))
    return manager


def _http_server(events):
    server = MagicMock()
    server.serve = AsyncMock(side_effect=lambda: events.append('serving'))
    server.start_draining = MagicMock(side_effect=lambda: events.append('server refuses'))
    server.drain_and_stop = AsyncMock(side_effect=lambda: events.append('server drained'))
    return server


@pytest.mark.asyncio
async def test_main_loop_logs_in_between_redis_and_the_dispatcher_and_closes_in_reverse(sigterm):
    '''Redis, the bot, the login, the dispatcher; and on SIGTERM the same in reverse, the bot after the dispatcher.'''
    events = []
    await dispatcher_main_loop(_FakeBot(events), 'token', _redis(events), _FakeDispatcher(events, sigterm),
                               dispatch_http_server=_http_server(events))
    assert events[:5] == ['redis start', 'bot entered', 'login token', 'dispatcher start', 'serving']
    assert events[-2:] == ['bot left', 'redis close']


@pytest.mark.asyncio
async def test_main_loop_without_an_http_server_still_runs_and_closes_redis(sigterm):
    '''No dispatch server (a test double): the pod starts, drains the dispatcher and closes Redis.'''
    events = []
    await dispatcher_main_loop(_FakeBot(events), 'token', _redis(events), _FakeDispatcher(events, sigterm))
    assert events == ['redis start', 'bot entered', 'login token', 'dispatcher start',
                      'dispatcher refuses work', 'dispatcher stop', 'bot left', 'redis close']


@pytest.mark.asyncio
async def test_main_loop_drains_the_http_server_before_the_dispatcher_stops_and_redis_closes(sigterm):
    '''
    On shutdown the dispatch server stops accepting BEFORE the dispatcher flushes and Redis closes.

    The reverse order left port 8082 listening through dispatcher.stop() and redis_manager.close(), so a POST
    landing in that window got a 202 for work that was never queued: send_message() fires its enqueue into a
    detached task, so the failure never reached the caller.
    '''
    events = []
    await dispatcher_main_loop(_FakeBot(events), 'token', _redis(events), _FakeDispatcher(events, sigterm),
                               dispatch_http_server=_http_server(events))
    shutdown = events[events.index('server refuses'):]
    # Both refuse new work at once; then the server's in-flight requests finish, so everything they enqueue is
    # flushed by stop(); only then does the bot leave (it stays logged in for the drain) and Redis close.
    assert shutdown == ['server refuses', 'dispatcher refuses work', 'server drained', 'dispatcher stop',
                        'bot left', 'redis close']


@pytest.mark.asyncio
async def test_main_loop_runs_the_depth_poller_as_a_watched_worker(sigterm):
    '''The metrics poller runs for the life of the pod, and is a loop the pod's health watches.'''
    events = []
    ran = asyncio.Event()

    async def run(stop, health):
        assert health is not None
        assert LOOP_HEALTH.get(LOOP_DISPATCH_METRICS) is not None
        ran.set()
        await stop.wait()

    metrics = MagicMock()
    metrics.run = run
    await dispatcher_main_loop(_FakeBot(events), 'token', _redis(events), _FakeDispatcher(events, sigterm),
                               metrics=metrics)
    assert ran.is_set()
    assert LOOP_DISPATCH_METRICS == 'dispatch_metrics'


def test_the_depth_poller_reports_worker_healthy_under_its_own_name():
    '''worker_healthy carries a series per worker the pod runs; the poller's is `dispatch_metrics`.'''
    LOOP_HEALTH.register_for_interval(LOOP_DISPATCH_METRICS, DEFAULT_POLL_INTERVAL_SECONDS)
    publish_worker_health()
    assert worker_healthy_of(LOOP_DISPATCH_METRICS) is not None


@pytest.mark.asyncio
async def test_main_loop_walks_the_pod_lifecycle(sigterm):
    '''STARTING while it logs in, RUNNING once up, DRAINING while the dispatcher stops, STOPPED at the end.'''
    events = []
    phases = {}
    seen = {}
    server = _http_server(events)
    server.drain_and_stop.side_effect = lambda: seen.setdefault('http drain', POD_LIFECYCLE.phase)
    manager = _redis(events)
    manager.close.side_effect = lambda: seen.setdefault('redis close', POD_LIFECYCLE.phase)
    bot = _FakeBot(events)
    bot.login = AsyncMock(side_effect=lambda _t: seen.setdefault('login', POD_LIFECYCLE.phase))

    await dispatcher_main_loop(bot, 'token', manager, _FakeDispatcher(events, sigterm, phases),
                               dispatch_http_server=server)

    assert seen == {'login': Phase.STARTING, 'http drain': Phase.DRAINING, 'redis close': Phase.CLOSING}
    assert phases == {'dispatcher start': Phase.STARTING, 'dispatcher stop': Phase.DRAINING}
    assert POD_LIFECYCLE.phase == Phase.STOPPED
    assert [observation.attributes['pod'] for observation in POD_LIFECYCLE.observations()] == ['dispatcher']


def test_dispatcher_run_bot_schedules_main_loop(mocker):
    '''dispatcher.run_dispatcher schedules main_loop on the event loop via run_loop().'''
    mock_run_loop = mocker.patch('discord_dispatcher.cli.dispatcher.run_loop')

    general_config = MagicMock()
    general_config.discord_token = 'token'
    bot = MagicMock()
    redis_manager = MagicMock()
    dispatcher = MagicMock()

    dispatcher_run_bot(general_config, bot, redis_manager, dispatcher)
    mock_run_loop.assert_called_once()
    # Ensure run_loop was passed the awaitable from main_loop
    coro = mock_run_loop.call_args[0][0]
    assert asyncio.iscoroutine(coro)
    coro.close()


@pytest.mark.asyncio
async def test_dispatcher_main_with_health_server(mocker):
    '''The health server is built by the dispatcher entry-point when health_server.enabled is true.'''
    with NamedTemporaryFile(suffix='.yml') as temp_config:
        config_data = {
            'general': {
                'discord_token': 'foo',
                'redis_url': 'redis://localhost:6379/0',
                'monitoring': {
                    'otlp': {'enabled': False},
                    'health_server': {'enabled': True},
                },
            }
        }
        with open(temp_config.name, 'w', encoding='utf-8') as writer:
            dump(config_data, writer)
        result = await invoke_main_with_health_server(
            mocker, dispatcher_main, temp_config.name, 'discord_core.cli._lib.pod_setup.RedisPingHealthServer',
            extra_patches=('discord_dispatcher.cli.dispatcher.run_dispatcher',))
        assert result.exception is None


def test_dispatcher_run_raises_when_redis_url_missing():
    '''cli/dispatcher.py run() raises DiscordBotException when redis_url is absent.'''
    result = invoke_with_config(dispatcher_main, {'general': {'discord_token': 'foo'}})
    assert 'Redis required' in str(result.exception)


def _run_with_delete_messages(mocker, section):
    '''Run the entrypoint's `run` on a config with the given delete_messages section (None: no section).'''
    mocker.patch('discord_dispatcher.cli.dispatcher.run_dispatcher')
    mocker.patch('discord_dispatcher.cli.dispatcher.setup_observability')
    mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
    message_dispatcher = mocker.patch('discord_dispatcher.cli.dispatcher.MessageDispatcher')
    settings = {'general': {'discord_token': 'foo', 'redis_url': 'redis://localhost:6379/0'}}
    if section is not None:
        settings['delete_messages'] = section
    dispatcher_run(settings, GeneralConfig.model_validate(settings['general']))
    return message_dispatcher.call_args.kwargs


def test_dispatcher_run_has_no_delete_messages_loop_without_the_section(mocker):
    '''No delete_messages section: the loop is not configured, whatever general.include says.'''
    kwargs = _run_with_delete_messages(mocker, None)
    assert kwargs['delete_messages'] is None


def test_dispatcher_run_validates_the_delete_messages_section(mocker):
    '''The section's presence turns the loop on, and its channels are validated.'''
    kwargs = _run_with_delete_messages(mocker, {
        'loop_sleep_interval': 30, 'discord_channels': [{'server_id': 1, 'channel_id': 2, 'delete_after': 3}]})
    config = kwargs['delete_messages']
    assert config.loop_sleep_interval == 30
    assert [(c.server_id, c.channel_id, c.delete_after) for c in config.discord_channels] == [(1, 2, 3)]
    assert isinstance(kwargs['delete_messages_lock'], RedisScanLock)


def test_dispatcher_run_refuses_a_delete_messages_section_without_channels(mocker):
    '''A section that does not validate stops the pod at startup rather than running with no channels.'''
    with pytest.raises(ValidationError):
        _run_with_delete_messages(mocker, {'loop_sleep_interval': 30})


def test_dispatcher_run_hands_the_pod_its_depth_poller(mocker):
    '''run() builds the metrics over the pod's own queue and delete schedule.'''
    run_dispatcher = mocker.patch('discord_dispatcher.cli.dispatcher.run_dispatcher')
    mocker.patch('discord_dispatcher.cli.dispatcher.setup_observability')
    mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
    mocker.patch('discord_dispatcher.cli.dispatcher.MessageDispatcher')
    settings = {'general': {'discord_token': 'foo', 'redis_url': 'redis://localhost:6379/0'}}
    dispatcher_run(settings, GeneralConfig.model_validate(settings['general']))
    assert isinstance(run_dispatcher.call_args.kwargs['metrics'], DispatchMetrics)


def test_dispatcher_entrypoint_runs_its_loop_beside_the_lag_monitor():
    '''The dispatcher's own run_loop exports event_loop_lag_seconds, so its manifest documents it.'''
    assert runs_beside_the_loop_lag_monitor(dispatcher_run_loop)


def _work_queue_call_of_run(mocker, general):
    '''Run the entrypoint's `run` with the general section and return how it built its RedisWorkQueue.'''
    mocker.patch('discord_dispatcher.cli.dispatcher.run_dispatcher')
    mocker.patch('discord_dispatcher.cli.dispatcher.setup_observability')
    mocker.patch('discord_core.cli._lib.gateway.Bot', side_effect=fake_bot_yielder(guilds=[]))
    mocker.patch('discord_dispatcher.cli.dispatcher.MessageDispatcher')
    work_queue = mocker.patch('discord_dispatcher.cli.dispatcher.RedisWorkQueue')
    settings = {'general': {'discord_token': 'foo', 'redis_url': 'redis://localhost:6379/0', **general}}
    dispatcher_run(settings, GeneralConfig.model_validate(settings['general']))
    return work_queue.call_args


def test_dispatcher_run_serves_one_shard_unless_told_otherwise(mocker):
    '''No shard settings: shard 0 of 1, as before sharding existed.'''
    call = _work_queue_call_of_run(mocker, {})
    assert call.args[1] == 0
    assert call.kwargs['shard_count'] == 1


def test_dispatcher_run_hands_its_queue_the_configured_shard_and_count(mocker):
    '''The pod serves dispatch_shard_id of dispatch_shard_count shards.'''
    call = _work_queue_call_of_run(mocker, {'dispatch_shard_id': 1, 'dispatch_shard_count': 3})
    assert call.args[1] == 1
    assert call.kwargs['shard_count'] == 3


def test_dispatcher_run_refuses_a_shard_outside_the_count():
    '''A pod that is shard 2 of 2 would serve nothing: the config does not load.'''
    with pytest.raises(ValidationError):
        GeneralConfig.model_validate({'dispatch_shard_id': 2, 'dispatch_shard_count': 2})
