import asyncio
from logging import getLogger
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import ValidationError

from discord_core.exceptions import DiscordBotException
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase

from testing.fakes.object_store import StubObjectStore
from testing.pod_state_support import worker_healthy_of

from discord_db.loop_logic.backup import BackupError, SqliteBackupLoop
from discord_db.types.loop_config import BackupConfig
from discord_db.workers import backup_loop
from discord_db.workers.backup_loop import (
    LEASE_BACKUP, LOOP_BACKUP, BackupWorker, build_backup_worker, sqlite_path, upload_to_store,
)

LOGGER = getLogger('test')


def general(dsn='sqlite:////data/discord.db', shard=(0, 1)):
    return MagicMock(sql_connection_statement=dsn, database_shard_id=shard[0], database_shard_count=shard[1])


def test_config_defaults_to_off_every_few_hours():
    config = BackupConfig.model_validate({})
    assert (config.enabled, config.interval_seconds, config.retry_seconds) == (False, 21600.0, 300.0)


def test_config_key_is_unset_by_default_and_a_plain_name_when_set():
    assert BackupConfig.model_validate({}).key is None
    assert BackupConfig.model_validate({'key': 'discord.sqlite.gz'}).key == 'discord.sqlite.gz'
    for bad in ('', '/discord.sqlite.gz'):
        with pytest.raises(ValidationError, match='backup.key'):
            BackupConfig.model_validate({'key': bad})


@pytest.mark.asyncio
async def test_build_passes_a_fixed_key_through():
    worker = build_backup_worker({'backup': {'enabled': True, 'bucket': 'b', 'key': 'discord.sqlite.gz'}},
                                 general(), MagicMock(), LOGGER)
    assert worker.loop.key == 'discord.sqlite.gz'


def test_config_needs_a_bucket_only_when_enabled():
    assert BackupConfig.model_validate({'bucket': 'b'}).bucket == 'b'
    with pytest.raises(ValidationError, match='backup.bucket'):
        BackupConfig.model_validate({'enabled': True})


@pytest.mark.parametrize('field', ['interval_seconds', 'retry_seconds'])
def test_config_refuses_a_zero_interval(field):
    with pytest.raises(ValidationError):
        BackupConfig.model_validate({field: 0})


def test_sqlite_path_reads_the_dsn_file():
    assert sqlite_path(general('sqlite:////data/discord.db')) == '/data/discord.db'
    assert sqlite_path(general('sqlite+aiosqlite:///relative.db')) == 'relative.db'


@pytest.mark.parametrize('dsn', ['postgresql://u:p@db/discord', 'sqlite://', None])
def test_sqlite_path_refuses_anything_that_is_not_a_sqlite_file(dsn):
    with pytest.raises(DiscordBotException, match='sqlite'):
        sqlite_path(general(dsn))


def test_build_is_none_unless_enabled():
    assert build_backup_worker({}, general(), MagicMock(), LOGGER) is None
    assert build_backup_worker({'backup': {'bucket': 'b'}}, general(), MagicMock(), LOGGER) is None


def test_build_refuses_a_postgres_pod():
    with pytest.raises(DiscordBotException, match='sqlite'):
        build_backup_worker({'backup': {'enabled': True, 'bucket': 'b'}}, general('postgresql://u:p@db/d'),
                            MagicMock(), LOGGER)


@pytest.mark.asyncio
async def test_build_wires_the_lease_for_one_interval():
    lease = MagicMock()
    lease.acquire = AsyncMock(return_value=True)
    worker = build_backup_worker({'backup': {'enabled': True, 'bucket': 'b', 'interval_seconds': 90,
                                             'retry_seconds': 7, 'staging_dir': '/scratch'}},
                                 general(), lease, LOGGER)
    loop = worker.loop
    assert (loop.source_path, loop.bucket, loop.interval_seconds, loop.retry_seconds, loop.staging_dir) == (
        '/data/discord.db', 'b', 90, 7, '/scratch')
    assert loop.upload is upload_to_store
    assert loop.key is None
    assert await loop.take_lease() is True
    lease.acquire.assert_awaited_once_with(LEASE_BACKUP, 90)


@pytest.mark.asyncio
async def test_upload_reads_the_environment_each_time_and_reads_the_object_back(mocker, tmp_path):
    packed = tmp_path / 'k.gz'
    packed.write_bytes(b'12345')
    config = mocker.patch.object(backup_loop, 'config_from_env', return_value='cfg')
    upload = mocker.patch.object(backup_loop, 'upload_file_async', new=AsyncMock(return_value=True))
    head = mocker.patch.object(backup_loop, 'head_object_async', new=AsyncMock(return_value=MagicMock(size=5)))
    assert await upload_to_store('b', packed, 'k.gz') is True
    upload.assert_awaited_once_with('b', packed, 'k.gz', config='cfg')
    head.assert_awaited_once_with('b', 'k.gz', config='cfg')
    config.assert_called_once_with()


@pytest.mark.asyncio
async def test_a_snapshot_is_uploaded_and_read_back_over_the_real_client(monkeypatch, tmp_path):
    '''The upload and the read-back go through the real s3_client against a stub store, so the spans the library opens
    around them (`s3_client.upload_file_async`, `s3_client.head_object_async`) are ones the pod's manifest declares.'''
    packed = tmp_path / 'k.gz'
    packed.write_bytes(b'12345')
    async with StubObjectStore() as store:
        store.configure(monkeypatch)
        assert await upload_to_store('discord_database_backups', packed, 'k.gz') is True
    assert store.objects == {('discord_database_backups', 'k.gz'): b'12345'}
    assert store.calls == [('PUT', 'discord_database_backups', 'k.gz'), ('HEAD', 'discord_database_backups', 'k.gz')]


@pytest.mark.asyncio
@pytest.mark.parametrize('found,message', [(None, 'no object'), (MagicMock(size=3), '3 bytes')], ids=['missing', 'short'])
async def test_an_upload_that_did_not_land_fails_the_run(mocker, tmp_path, found, message):
    packed = tmp_path / 'k.gz'
    packed.write_bytes(b'12345')
    mocker.patch.object(backup_loop, 'config_from_env', return_value='cfg')
    mocker.patch.object(backup_loop, 'upload_file_async', new=AsyncMock(return_value=True))
    mocker.patch.object(backup_loop, 'head_object_async', new=AsyncMock(return_value=found))
    with pytest.raises(BackupError, match=message):
        await upload_to_store('b', packed, 'k.gz')


def make_worker(run):
    loop = MagicMock(spec=SqliteBackupLoop)
    loop.interval_seconds = 60.0
    loop.run = run
    return BackupWorker(LOGGER, loop)


@pytest.mark.asyncio
async def test_a_stalled_backup_reads_stalled_but_does_not_fail_the_pods_probes():
    '''It alerts through its heartbeat and the probe payload, and the registry's probe answer ignores it.'''
    worker = make_worker(AsyncMock())
    worker.start(asyncio.Event())
    try:
        health = LOOP_HEALTH.get(LOOP_BACKUP)
        health._last_success -= 10 ** 6  # pylint: disable=protected-access
        assert health.status == 'stalled'
        assert worker_healthy_of(LOOP_BACKUP) == 0
        assert LOOP_HEALTH.snapshot()[LOOP_BACKUP] == 'stalled'
        assert LOOP_HEALTH.stalled_names() == []
        assert LOOP_HEALTH.is_healthy
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_start_runs_the_loop_and_registers_its_heartbeat():
    ran_twice = asyncio.Event()
    runs = []

    async def run():
        runs.append(1)
        if len(runs) >= 2:
            ran_twice.set()
        await asyncio.sleep(0)

    worker = make_worker(run)
    worker.start(asyncio.Event())
    await asyncio.wait_for(ran_twice.wait(), 5)
    assert LOOP_HEALTH.get(LOOP_BACKUP) is not None
    # A bucket that is down is its own alert: the backup is never what fails the pod's probes.
    assert not LOOP_HEALTH.get(LOOP_BACKUP).gating
    assert worker_healthy_of(LOOP_BACKUP) is not None
    assert not worker.is_closed()
    await worker.stop()
    assert worker.task is None


@pytest.mark.asyncio
async def test_a_failing_backup_does_not_kill_the_loop():
    retried = asyncio.Event()
    calls = []

    async def run():
        calls.append(1)
        if len(calls) == 1:
            raise OSError('bucket down')
        retried.set()
        await asyncio.sleep(0)

    worker = make_worker(run)
    worker.start(asyncio.Event())
    await asyncio.wait_for(retried.wait(), 5)
    await worker.stop()


@pytest.mark.asyncio
async def test_stop_cancels_a_backup_in_flight_and_the_pods_drain_reads_the_loop_as_stopped():
    started = asyncio.Event()

    async def run():
        started.set()
        await asyncio.sleep(3600)

    worker = make_worker(run)
    worker.start(asyncio.Event())
    await asyncio.wait_for(started.wait(), 5)
    await asyncio.wait_for(worker.stop(), 5)
    assert LOOP_HEALTH.get(LOOP_BACKUP).status == 'ok'
    POD_LIFECYCLE.advance(Phase.DRAINING)
    assert LOOP_HEALTH.get(LOOP_BACKUP).status == 'stopped'


@pytest.mark.asyncio
async def test_is_closed_follows_the_stop_event():
    worker = make_worker(AsyncMock())
    assert not worker.is_closed()
    stop_event = asyncio.Event()
    worker.start(stop_event)
    stop_event.set()
    assert worker.is_closed()
    await worker.stop()


@pytest.mark.asyncio
async def test_stop_before_start_is_harmless():
    await make_worker(AsyncMock()).stop()


def test_an_unsharded_db_keeps_its_backup_keys_as_they_were():
    worker = build_backup_worker({'backup': {'enabled': True, 'bucket': 'b'}}, general(), MagicMock(), LOGGER)
    assert worker.loop.key_prefix == ''


def test_each_shard_of_a_sharded_db_backs_up_under_its_own_prefix():
    '''Two shards sharing a bucket, and a fixed key in a shared config, would otherwise overwrite each other.'''
    prefixes = {build_backup_worker({'backup': {'enabled': True, 'bucket': 'b', 'key': 'discord.sqlite.gz'}},
                                    general(shard=(index, 2)), MagicMock(), LOGGER).loop.key_prefix
                for index in range(2)}
    assert prefixes == {'shard-0-of-2-', 'shard-1-of-2-'}
