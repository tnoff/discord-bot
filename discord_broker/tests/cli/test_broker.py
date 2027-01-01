'''Tests for the standalone broker CLI entrypoint.'''
import asyncio
import signal

import click
import pytest
from click.testing import CliRunner

from discord_core.cli._lib import pod_setup
from discord_core.exceptions import DiscordBotException
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.music_limits import DEFAULT_MESSAGE_DELETE_AFTER
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase

from discord_broker.cli import broker as broker_cli
from discord_broker.clients.http_video_cache_store import HttpVideoCacheStore
from discord_broker.workers.download_result_worker import LOOP_DOWNLOAD_RESULT_WORKER
from discord_broker.workers.history_worker import LOOP_HISTORY_WORKER

from testing.pod_state_support import clean_pod_state  # pylint: disable=unused-import
from testing.loop_lag_support import runs_beside_the_loop_lag_monitor


def _settings(*, dispatch_http_url=None, bucket='media-bucket', music_general=None,
              database_http_url=None, cache_bucket=None):
    '''Build a minimal raw settings dict for run().'''
    general = {}
    if dispatch_http_url is not None:
        general['dispatch_http_url'] = dispatch_http_url
    if database_http_url is not None:
        general['database_http_url'] = database_http_url
    music = {'storage': {'bucket_name': bucket}, 'download': {}}
    if cache_bucket is not None:
        music['storage']['cache_bucket_name'] = cache_bucket
    if music_general is not None:
        music['general'] = music_general
    return {
        'general': general,
        'music': music,
    }


class _GeneralConfig:
    '''Stand-in for GeneralConfig with the fields run() reads.'''
    def __init__(self, *, monitoring=None):
        self.monitoring = monitoring
        self.redis_url = 'redis://redis:6379/0'
        self.redis_sentinel = None


def _patch_collaborators(mocker):
    '''Patch every constructor/helper run() touches; return the mocks.'''
    return {
        'setup_observability': mocker.patch.object(broker_cli, 'setup_observability'),
        'RedisManager': mocker.patch.object(pod_setup, 'RedisManager'),
        'RedisBrokerRegistry': mocker.patch.object(broker_cli, 'RedisBrokerRegistry'),
        '_build_video_cache': mocker.patch.object(broker_cli, '_build_video_cache', return_value=None),
        'HttpDispatchClient': mocker.patch.object(broker_cli, 'HttpDispatchClient'),
        'RedisBroker': mocker.patch.object(broker_cli, 'RedisBroker'),
        'RedisDownloadResultQueue': mocker.patch.object(broker_cli, 'RedisDownloadResultQueue'),
        'BrokerMetrics': mocker.patch.object(broker_cli, 'BrokerMetrics'),
        'BrokerHttpServer': mocker.patch.object(broker_cli, 'BrokerHttpServer'),
        'RedisPingHealthServer': mocker.patch.object(pod_setup, 'RedisPingHealthServer'),
        'run_broker': mocker.patch.object(broker_cli, 'run_broker'),
    }


def test_run_wires_dispatcher_when_configured(mocker):
    '''A configured general.dispatch_http_url builds an HttpDispatchClient and
    forwards it to the broker so bundle UI reaches the dispatcher pod.'''
    mocks = _patch_collaborators(mocker)
    settings = _settings(dispatch_http_url='http://dispatcher:8082')

    broker_cli.run(settings, _GeneralConfig())

    mocks['HttpDispatchClient'].assert_called_once_with(
        'http://dispatcher:8082')
    _, broker_kwargs = mocks['RedisBroker'].call_args
    assert broker_kwargs['dispatcher'] is mocks['HttpDispatchClient'].return_value


def test_run_without_redis_fails_with_a_clear_message(mocker):
    '''The broker, like every other Redis pod, says so when neither redis_url nor redis_sentinel is set, instead of
    failing later inside RedisManager.'''
    _patch_collaborators(mocker)
    general_config = _GeneralConfig()
    general_config.redis_url = None

    with pytest.raises(DiscordBotException, match='Redis required for broker HA mode'):
        broker_cli.run(_settings(), general_config)


def test_run_warns_and_skips_dispatcher_when_unset(mocker):
    '''With no general.dispatch_http_url the broker gets dispatcher=None and a
    warning is logged — otherwise all bundle UI is silently dropped.'''
    mocks = _patch_collaborators(mocker)
    warn = mocker.patch.object(broker_cli.logger, 'warning')

    broker_cli.run(_settings(), _GeneralConfig())

    mocks['HttpDispatchClient'].assert_not_called()
    _, broker_kwargs = mocks['RedisBroker'].call_args
    assert broker_kwargs['dispatcher'] is None
    # Other settings may warn too (no db pod, say); the dispatcher one is the point here.
    assert [call.args[0] for call in warn.call_args_list if 'dispatch_http_url' in call.args[0]]


def test_run_passes_default_message_delete_after(mocker):
    '''An unconfigured music.general still hands the broker a concrete
    message_delete_after.

    This is the regression guard: the base class defaults the kwarg to None, and
    a None reaches Discord as "never expire". The failure summary goes out via a
    one-shot send_message, so once it is sent with no delete_after nothing holds
    a reference to it and "Error Details for Failed Downloads" stays in the
    channel permanently. Assert the value, not just that the kwarg was passed.
    '''
    mocks = _patch_collaborators(mocker)

    broker_cli.run(_settings(), _GeneralConfig())

    _, broker_kwargs = mocks['RedisBroker'].call_args
    assert broker_kwargs['message_delete_after'] == DEFAULT_MESSAGE_DELETE_AFTER
    assert broker_kwargs['message_delete_after'] is not None


def test_run_honours_configured_message_delete_after(mocker):
    '''music.general.message_delete_after overrides the default, mirroring how
    the in-process broker reads it off MusicGeneralConfig.'''
    mocks = _patch_collaborators(mocker)

    broker_cli.run(_settings(music_general={'message_delete_after': 45}), _GeneralConfig())

    _, broker_kwargs = mocks['RedisBroker'].call_args
    assert broker_kwargs['message_delete_after'] == 45


# --- MR 4a: the catalog is remote -------------------------------------------

def test_build_video_cache_returns_http_store_when_configured():
    '''Cache enabled + a db pod url + a bucket yields the HTTP store, pointed at the pod.'''
    store = broker_cli._build_video_cache(  # pylint: disable=protected-access
        {'enable_cache_files': True}, 'http://discord-db:8085', 'media-bucket')
    assert isinstance(store, HttpVideoCacheStore)
    assert store._base_url == 'http://discord-db:8085'  # pylint: disable=protected-access


def test_build_video_cache_sends_no_eviction_policy():
    '''
    max_cache_files / max_cache_size_mb stay with the pod that owns the catalog.

    The in-process client took them as constructor arguments. Passing them over
    the wire instead would let the broker and the db pod disagree about one
    catalog's eviction policy, so the HTTP store must not carry them at all --
    asserted on the built object rather than on the call, because the whole point
    is that there is nowhere for them to go.
    '''
    store = broker_cli._build_video_cache(  # pylint: disable=protected-access
        {'enable_cache_files': True, 'max_cache_files': 17, 'max_cache_size_mb': 5},
        'http://discord-db:8085', 'media-bucket')
    assert not hasattr(store, 'max_cache_files')
    assert not hasattr(store, 'max_cache_size_bytes')


def test_build_video_cache_returns_none_when_cache_disabled(caplog):
    '''Cache off is not a misconfiguration, so it must not warn.'''
    assert broker_cli._build_video_cache({}, 'http://discord-db:8085', 'b') is None  # pylint: disable=protected-access
    assert 'video cache disabled' not in caplog.text


@pytest.mark.parametrize('url,bucket,missing', [
    (None, 'media-bucket', 'general.database_http_url'),
    ('http://discord-db:8085', None, 'music.storage.bucket_name'),
])
def test_build_video_cache_warns_when_enabled_but_unreachable(url, bucket, missing, caplog):
    '''
    Cache asked for and not delivered is loud, and names the key that is missing.

    Under the in-process client a missing engine disabled the cache silently. The
    catalog now sits behind a URL, which is one more thing to fat-finger, and a
    typo there would otherwise read exactly like "caching intentionally off".
    '''
    with caplog.at_level('WARNING'):
        result = broker_cli._build_video_cache(  # pylint: disable=protected-access
            {'enable_cache_files': True}, url, bucket)
    assert result is None
    assert missing in caplog.text


@pytest.fixture(name='sigterm')
def _sigterm(mocker):
    '''Capture the shutdown signal handlers instead of installing them, and return a function that delivers SIGTERM.'''
    handlers = {}
    mocker.patch('discord_core.cli._lib.common.signal.signal', side_effect=handlers.__setitem__)
    return lambda: handlers[signal.SIGTERM](signal.SIGTERM, None)


def _server(mocker):
    '''A fake HTTP server: serve and drain_and_stop are coroutines, start_draining is not.'''
    server = mocker.MagicMock()
    server.serve = mocker.AsyncMock()
    server.drain_and_stop = mocker.AsyncMock()
    return server


def _poller_that_shuts_down(mocker, sigterm, then=None):
    '''A broker_metrics whose poller delivers SIGTERM as soon as the pod is running, and then does ``then``.'''
    broker_metrics = mocker.MagicMock()

    async def run(_stop_event, **_kwargs):
        sigterm()
        if then is not None:
            await then()
    broker_metrics.run = run
    return broker_metrics


@pytest.fixture(autouse=True, name='quiet_lifecycle')
def _quiet_lifecycle(mocker):
    '''The pod names itself on the lifecycle, which registers a gauge: keep the real meter out of these tests.'''
    mocker.patch('discord_core.utils.pod_lifecycle.create_observable_gauge')
    mocker.patch('discord_core.cli._lib.pod_runner.publish_worker_health')


@pytest.mark.asyncio
async def test_main_loop_closes_the_catalog_client(mocker, sigterm):
    '''
    The catalog owns an aiohttp session now, so shutdown has to close it.

    Without this the process exits holding an open session and aiohttp logs
    "Unclosed client session" on every roll -- the same class of shutdown noise
    the pooled engine produced before dispose(close=False).
    '''
    video_cache = mocker.AsyncMock()

    await broker_cli.main_loop(_server(mocker), None, mocker.AsyncMock(), _poller_that_shuts_down(mocker, sigterm),
                               video_cache=video_cache)

    video_cache.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_closes_the_dispatch_client_after_the_drain(mocker, sigterm):
    '''Its sends are fire-and-forget: the client closes in CLOSING, so the ones in flight land before the session goes.'''
    seen = {}
    dispatcher = mocker.AsyncMock()
    dispatcher.close.side_effect = lambda: seen.setdefault('closed in', POD_LIFECYCLE.phase)

    await broker_cli.main_loop(_server(mocker), None, mocker.AsyncMock(), _poller_that_shuts_down(mocker, sigterm),
                               dispatcher=dispatcher)

    assert seen == {'closed in': Phase.CLOSING}


@pytest.mark.asyncio
async def test_main_loop_waits_for_queue_bucket_cleanups_before_closing_redis(mocker, sigterm):
    '''A promotion in flight at shutdown finishes while Redis and the catalog client are still open.'''
    order = []
    redis_manager = mocker.AsyncMock()
    redis_manager.close.side_effect = lambda: order.append('redis closed')
    guild_queue = mocker.AsyncMock()
    guild_queue.wait_for_retired.side_effect = lambda: order.append('cleanups done')

    await broker_cli.main_loop(_server(mocker), None, redis_manager, _poller_that_shuts_down(mocker, sigterm),
                               guild_queue=guild_queue)

    assert order == ['cleanups done', 'redis closed']


@pytest.mark.asyncio
async def test_main_loop_gives_up_on_cleanups_that_outlast_the_drain_window(mocker, sigterm, caplog):
    '''Shutdown is not held past the grace period by a clean-up that hangs.'''
    redis_manager = mocker.AsyncMock()
    guild_queue = mocker.AsyncMock()
    guild_queue.wait_for_retired.side_effect = asyncio.TimeoutError

    with caplog.at_level('WARNING'):
        await broker_cli.main_loop(_server(mocker), None, redis_manager, _poller_that_shuts_down(mocker, sigterm),
                                   guild_queue=guild_queue)

    assert 'still running' in caplog.text
    redis_manager.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_lets_the_history_worker_finish_before_closing_redis(mocker, sigterm):
    '''A play record popped at SIGTERM is written while Redis and the db clients are still open, and Redis closes last.'''
    order = []
    redis_manager = mocker.AsyncMock()
    redis_manager.close.side_effect = lambda: order.append('redis closed')
    seen = {}

    async def finish_record(stop_event, health):
        seen['health'] = health
        await stop_event.wait()
        await asyncio.sleep(0.01)
        order.append('record written')
    history_worker = mocker.MagicMock()
    history_worker.run = finish_record
    history_worker.close = mocker.AsyncMock(side_effect=lambda: order.append('db clients closed'))

    await broker_cli.main_loop(_server(mocker), None, redis_manager, _poller_that_shuts_down(mocker, sigterm),
                               history_worker=history_worker)

    # The db clients close before Redis, the reverse of startup
    assert order == ['record written', 'db clients closed', 'redis closed']
    # The pod registered the worker's health, which the worker no longer does itself
    assert seen['health'] is LOOP_HEALTH.get(LOOP_HISTORY_WORKER)


@pytest.mark.asyncio
async def test_main_loop_registers_the_download_result_worker_and_closes_it(mocker, sigterm):
    '''The result worker is given its loop-health entry by the pod, and its clients close after it has stopped.'''
    order = []
    seen = {}

    async def hand_off(stop_event, health):
        seen['health'] = health
        await stop_event.wait()
        order.append('result handed on')
    result_worker = mocker.MagicMock()
    result_worker.run = hand_off
    result_worker.close = mocker.AsyncMock(side_effect=lambda: order.append('result worker closed'))

    await broker_cli.main_loop(_server(mocker), None, mocker.AsyncMock(), _poller_that_shuts_down(mocker, sigterm),
                               result_worker=result_worker)

    assert order == ['result handed on', 'result worker closed']
    assert seen['health'] is LOOP_HEALTH.get(LOOP_DOWNLOAD_RESULT_WORKER)


@pytest.mark.asyncio
async def test_main_loop_cancels_a_background_job_that_outlasts_the_budget(mocker, sigterm, caplog):
    '''Shutdown is not held past the grace period by a job that hangs.'''
    redis_manager = mocker.AsyncMock()

    async def hang():
        await asyncio.sleep(60)
    mocker.patch.object(broker_cli, 'TASK_DRAIN_SECONDS', 0.01)

    with caplog.at_level('WARNING'):
        await broker_cli.main_loop(_server(mocker), None, redis_manager,
                                   _poller_that_shuts_down(mocker, sigterm, then=hang))

    assert 'cancelling 1 task(s) mid-work' in caplog.text
    redis_manager.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_main_loop_walks_the_pod_lifecycle_in_order(mocker, sigterm):
    '''Starting while Redis comes up, draining while jobs finish, closing while the clients and Redis go.'''
    seen = {}
    broker_server = _server(mocker)
    broker_server.drain_and_stop.side_effect = lambda: seen.setdefault('http drain', POD_LIFECYCLE.phase)
    redis_manager = mocker.AsyncMock()
    redis_manager.start.side_effect = lambda: seen.setdefault('redis start', POD_LIFECYCLE.phase)
    redis_manager.close.side_effect = lambda: seen.setdefault('redis close', POD_LIFECYCLE.phase)
    video_cache = mocker.AsyncMock()
    video_cache.close.side_effect = lambda: seen.setdefault('catalog close', POD_LIFECYCLE.phase)
    guild_queue = mocker.AsyncMock()
    guild_queue.wait_for_retired.side_effect = lambda: seen.setdefault('cleanups', POD_LIFECYCLE.phase)
    broker_metrics = mocker.MagicMock()

    async def run(_stop_event, **_kwargs):
        seen['running'] = POD_LIFECYCLE.phase
        sigterm()
    broker_metrics.run = run

    await broker_cli.main_loop(broker_server, None, redis_manager, broker_metrics,
                               video_cache=video_cache, guild_queue=guild_queue)

    assert seen == {'redis start': Phase.STARTING, 'running': Phase.RUNNING, 'http drain': Phase.DRAINING,
                    'cleanups': Phase.DRAINING, 'catalog close': Phase.CLOSING, 'redis close': Phase.CLOSING}
    assert POD_LIFECYCLE.phase == Phase.STOPPED
    # Filed under the same name its health server files the pod under
    assert [observation.attributes['pod'] for observation in POD_LIFECYCLE.observations()] == ['broker']


@pytest.mark.asyncio
async def test_main_loop_survives_a_catalog_without_close(mocker, sigterm):
    '''A stub catalog with no close() must not take the shutdown path down.'''
    redis_manager = mocker.AsyncMock()

    await broker_cli.main_loop(_server(mocker), None, redis_manager, _poller_that_shuts_down(mocker, sigterm),
                               video_cache=object())

    redis_manager.close.assert_awaited_once()


# ---------------------------------------------------------------------------
# --flush-cache
# ---------------------------------------------------------------------------

FLUSH_SETTINGS = {
    'general': {'database_http_url': 'http://discord-db:8085'},
    'music': {'storage': {'bucket_name': 'media-bucket'},
              'download': {'cache': {'enable_cache_files': True}}},
}


def _patch_flush_collaborators(mocker, *, video_cache, removed=3, counts=(5, 2)):
    redis_manager = mocker.MagicMock()
    redis_manager.start = mocker.AsyncMock()
    redis_manager.close = mocker.AsyncMock()
    mocker.patch.object(broker_cli, 'RedisManager').from_general_config.return_value = redis_manager
    mocker.patch.object(broker_cli, 'RedisBrokerRegistry')
    build = mocker.patch.object(broker_cli, '_build_video_cache', return_value=video_cache)
    broker = mocker.MagicMock()
    broker.get_cache_count = mocker.AsyncMock(side_effect=list(counts))
    broker.evict_cache = mocker.AsyncMock(return_value=removed)
    broker_cls = mocker.patch.object(broker_cli, 'RedisBroker', return_value=broker)
    return redis_manager, build, broker, broker_cls


@pytest.mark.asyncio
async def test_flush_cache_entries_evicts_everything_and_closes_clients(mocker):
    '''--yes evicts with evict_all and closes the db client and Redis afterwards.'''
    video_cache = mocker.AsyncMock()
    redis_manager, build, broker, broker_cls = _patch_flush_collaborators(mocker, video_cache=video_cache)

    removed = await broker_cli.flush_cache_entries(FLUSH_SETTINGS, _GeneralConfig(), assume_yes=True)

    assert removed == 3
    broker.evict_cache.assert_awaited_once_with(evict_all=True)
    assert build.call_args.args[2] == 'media-bucket'
    assert broker_cls.call_args.kwargs == {'video_cache': video_cache, 'bucket_name': 'media-bucket',
                                           'cache_bucket_name': None}
    video_cache.close.assert_awaited_once()
    redis_manager.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_flush_cache_entries_declined_deletes_nothing(mocker):
    '''Answering no at the prompt aborts before anything is evicted, and still closes the clients.'''
    video_cache = mocker.AsyncMock()
    redis_manager, _, broker, _ = _patch_flush_collaborators(mocker, video_cache=video_cache)
    mocker.patch.object(broker_cli.click, 'confirm', side_effect=click.Abort())

    with pytest.raises(click.Abort):
        await broker_cli.flush_cache_entries(FLUSH_SETTINGS, _GeneralConfig(), assume_yes=False)

    broker.evict_cache.assert_not_awaited()
    video_cache.close.assert_awaited_once()
    redis_manager.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_flush_cache_entries_requires_cache_enabled(mocker):
    '''No cache on this pod is an error, not a silent no-op, and Redis is never opened.'''
    redis_manager, _, _, _ = _patch_flush_collaborators(mocker, video_cache=None)

    with pytest.raises(DiscordBotException):
        await broker_cli.flush_cache_entries(FLUSH_SETTINGS, _GeneralConfig(), assume_yes=True)

    redis_manager.start.assert_not_awaited()


def test_main_flush_cache_flag_flushes_instead_of_serving(mocker, tmp_path):
    '''--flush-cache --yes runs the flush and never starts the broker.'''
    config_file = tmp_path / 'discord.cnf'
    config_file.write_text('general: {}\n')
    general_config = _GeneralConfig()
    mocker.patch.object(broker_cli, 'parse_and_validate_config', return_value=(FLUSH_SETTINGS, general_config))
    flush = mocker.patch.object(broker_cli, 'flush_cache_entries', new=mocker.AsyncMock(return_value=0))
    run = mocker.patch.object(broker_cli, 'run')

    result = CliRunner().invoke(broker_cli.main, [str(config_file), '--flush-cache', '--yes'])

    assert result.exit_code == 0
    flush.assert_awaited_once_with(FLUSH_SETTINGS, general_config, assume_yes=True)
    run.assert_not_called()


def test_main_without_flag_still_serves(mocker, tmp_path):
    '''The container's normal invocation is unchanged: no flag runs the broker.'''
    config_file = tmp_path / 'discord.cnf'
    config_file.write_text('general: {}\n')
    general_config = _GeneralConfig()
    mocker.patch.object(broker_cli, 'parse_and_validate_config', return_value=(FLUSH_SETTINGS, general_config))
    flush = mocker.patch.object(broker_cli, 'flush_cache_entries', new=mocker.AsyncMock())
    run = mocker.patch.object(broker_cli, 'run')

    result = CliRunner().invoke(broker_cli.main, [str(config_file)])

    assert result.exit_code == 0
    run.assert_called_once_with(FLUSH_SETTINGS, general_config)
    flush.assert_not_called()


def test_run_passes_the_cache_bucket_and_builds_the_catalog_against_it(mocker):
    """With split buckets the broker gets both names, and the catalog needs the cache bucket to be enabled."""
    mocks = _patch_collaborators(mocker)

    broker_cli.run(_settings(cache_bucket='cache-bucket'), _GeneralConfig())

    _, broker_kwargs = mocks['RedisBroker'].call_args
    assert broker_kwargs['bucket_name'] == 'media-bucket'
    assert broker_kwargs['cache_bucket_name'] == 'cache-bucket'
    assert mocks['_build_video_cache'].call_args.args[2] == 'cache-bucket'


def test_run_without_a_cache_bucket_keeps_one_bucket(mocker):
    """No cache_bucket_name: nothing changes, the single bucket is also the cache's."""
    mocks = _patch_collaborators(mocker)

    broker_cli.run(_settings(), _GeneralConfig())

    _, broker_kwargs = mocks['RedisBroker'].call_args
    assert broker_kwargs['cache_bucket_name'] is None
    assert mocks['_build_video_cache'].call_args.args[2] == 'media-bucket'


@pytest.mark.asyncio
async def test_flush_cache_entries_uses_the_cache_bucket_when_split(mocker):
    """The flush reports and deletes from the cache bucket, never the queue bucket."""
    settings = {
        'general': {'database_http_url': 'http://discord-db:8085'},
        'music': {'storage': {'bucket_name': 'queue-bucket', 'cache_bucket_name': 'cache-bucket'},
                  'download': {'cache': {'enable_cache_files': True}}},
    }
    video_cache = mocker.AsyncMock()
    _, build, _, broker_cls = _patch_flush_collaborators(mocker, video_cache=video_cache)

    await broker_cli.flush_cache_entries(settings, _GeneralConfig(), assume_yes=True)

    assert build.call_args.args[2] == 'cache-bucket'
    assert broker_cls.call_args.kwargs == {'video_cache': video_cache, 'bucket_name': 'queue-bucket',
                                           'cache_bucket_name': 'cache-bucket'}


def test_run_wires_retire_download_only_when_split(mocker):
    """The guild queue is told how to retire a played song only with a cache bucket; otherwise there is nothing to move."""
    mocks = _patch_collaborators(mocker)
    guild_queue = mocker.patch.object(broker_cli, 'GuildQueueBroker')

    broker_cli.run(_settings(cache_bucket='cache-bucket'), _GeneralConfig())
    assert guild_queue.call_args.kwargs['retire_download'] is mocks['RedisBroker'].return_value.retire_download

    broker_cli.run(_settings(), _GeneralConfig())
    assert guild_queue.call_args.kwargs['retire_download'] is None


def test_broker_entrypoint_runs_its_loop_beside_the_lag_monitor():
    '''The broker's own run_loop exports event_loop_lag_seconds, so its manifest documents it.'''
    assert runs_beside_the_loop_lag_monitor(broker_cli.run_loop)
