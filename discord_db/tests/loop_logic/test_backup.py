import asyncio
import gzip
import sqlite3
from datetime import datetime, timedelta, timezone
from logging import getLogger
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode

from testing.tracing_support import record_spans

from discord_db.loop_logic import backup as backup_module
from discord_db.loop_logic.backup import LOOP_BACKUP, BackupError, SqliteBackupLoop, backup_key, snapshot, snapshot_gzipped

LOGGER = getLogger('test')
NOW = datetime(2026, 12, 16, 11, 30, 5, tzinfo=timezone.utc)


def make_database(path: Path, wal: bool = True, rows: int = 3) -> Path:
    connection = sqlite3.connect(path)
    if wal:
        connection.execute('PRAGMA journal_mode=WAL')
    connection.execute('CREATE TABLE guild (id INTEGER PRIMARY KEY, name TEXT)')
    connection.executemany('INSERT INTO guild (name) VALUES (?)', [(f'g{i}',) for i in range(rows)])
    connection.commit()
    connection.close()
    return path


def read_rows(path: Path) -> list:
    connection = sqlite3.connect(path)
    try:
        return connection.execute('SELECT name FROM guild ORDER BY id').fetchall()
    finally:
        connection.close()


def make_loop(source, upload=None, take_lease=None, staging_dir=None, **kwargs):
    return SqliteBackupLoop(LOGGER, str(source), 'bucket', kwargs.get('interval', 0), kwargs.get('retry', 0),
                            upload or AsyncMock(), take_lease, staging_dir, clock=lambda: NOW)


def test_backup_key_is_the_cronjobs_utc_timestamp_format():
    assert backup_key(NOW) == '2026-12-16-11-30-05.sqlite.gz'
    local = NOW.astimezone(timezone(timedelta(hours=-8)))
    assert backup_key(local) == '2026-12-16-11-30-05.sqlite.gz'


def test_snapshot_copies_a_wal_database_without_sidecar_files(tmp_path):
    source = make_database(tmp_path / 'discord.db')
    destination = tmp_path / 'copy.db'
    snapshot(str(source), str(destination))
    assert read_rows(destination) == [('g0',), ('g1',), ('g2',)]
    assert not (tmp_path / 'copy.db-wal').exists()
    assert not (tmp_path / 'copy.db-shm').exists()


def test_snapshot_is_consistent_while_the_source_is_open_for_writing(tmp_path):
    source = make_database(tmp_path / 'discord.db')
    writer = sqlite3.connect(source)
    writer.execute("INSERT INTO guild (name) VALUES ('uncommitted')")
    try:
        snapshot(str(source), str(tmp_path / 'copy.db'))
    finally:
        writer.rollback()
        writer.close()
    assert ('uncommitted',) not in read_rows(tmp_path / 'copy.db')


def test_snapshot_refuses_a_missing_source_rather_than_creating_one(tmp_path):
    with pytest.raises(BackupError, match='not found'):
        snapshot(str(tmp_path / 'nope.db'), str(tmp_path / 'copy.db'))
    assert not (tmp_path / 'nope.db').exists()


def test_snapshot_refuses_a_database_with_no_tables(tmp_path):
    empty = tmp_path / 'empty.db'
    sqlite3.connect(empty).close()
    with pytest.raises(BackupError, match='no tables'):
        snapshot(str(empty), str(tmp_path / 'copy.db'))


def test_snapshot_refuses_a_copy_that_fails_the_integrity_check(tmp_path, mocker):
    source = make_database(tmp_path / 'discord.db')
    fake = mocker.patch.object(backup_module, 'sqlite3')
    fake.Error = sqlite3.Error
    destination = mocker.Mock()
    destination.execute.return_value.fetchall.return_value = [('row 1 missing from index',)]
    fake.connect.side_effect = [mocker.Mock(), destination]
    with pytest.raises(BackupError, match='integrity_check failed'):
        snapshot(str(source), str(tmp_path / 'copy.db'))
    destination.close.assert_called_once()


def test_snapshot_gzipped_leaves_only_the_gzip(tmp_path):
    source = make_database(tmp_path / 'discord.db')
    staging = tmp_path / 'staging'
    staging.mkdir()
    packed = snapshot_gzipped(str(source), str(staging))
    assert [p.name for p in staging.iterdir()] == ['snapshot.sqlite.gz']
    restored = tmp_path / 'restored.db'
    restored.write_bytes(gzip.decompress(packed.read_bytes()))
    assert read_rows(restored) == [('g0',), ('g1',), ('g2',)]


@pytest.mark.asyncio
async def test_backup_once_uploads_the_gzip_under_the_timestamp_key_and_cleans_up(tmp_path):
    source = make_database(tmp_path / 'discord.db')
    staging = tmp_path / 'staging'
    staging.mkdir()
    seen = {}

    async def upload(bucket, path, key):
        seen['bucket'], seen['key'], seen['rows'] = bucket, key, gzip.decompress(path.read_bytes())
        seen['existed'] = path.exists()

    loop = make_loop(source, upload=upload, staging_dir=str(staging))
    assert await loop.backup_once() == '2026-12-16-11-30-05.sqlite.gz'
    assert (seen['bucket'], seen['key'], seen['existed']) == ('bucket', '2026-12-16-11-30-05.sqlite.gz', True)
    assert seen['rows'].startswith(b'SQLite format 3')
    assert not list(staging.iterdir())


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['discord.sqlite.gz', 'discord-db', 'nested/discord.sqlite.gz'])
async def test_a_fixed_key_is_used_as_is_every_time(tmp_path, key):
    source = make_database(tmp_path / 'discord.db')
    upload = AsyncMock()
    loop = SqliteBackupLoop(LOGGER, str(source), 'bucket', 0, 0, upload, key=key, clock=lambda: NOW)
    assert await loop.backup_once() == key
    assert await loop.backup_once() == key
    assert [call.args[2] for call in upload.await_args_list] == [key, key]
    # Staged under its own fixed name, so a key with no .gz suffix or a slash cannot clash with the copy.
    assert all(call.args[1].name == 'snapshot.sqlite.gz' for call in upload.await_args_list)


@pytest.mark.asyncio
async def test_a_failed_upload_raises_and_leaves_nothing_staged(tmp_path):
    source = make_database(tmp_path / 'discord.db')
    staging = tmp_path / 'staging'
    staging.mkdir()
    loop = make_loop(source, upload=AsyncMock(side_effect=OSError('bucket down')), staging_dir=str(staging))
    with pytest.raises(OSError):
        await loop.backup_once()
    assert not list(staging.iterdir())


@pytest.mark.asyncio
async def test_a_bad_snapshot_is_never_uploaded(tmp_path):
    upload = AsyncMock()
    loop = make_loop(tmp_path / 'missing.db', upload=upload)
    with pytest.raises(BackupError):
        await loop.backup_once()
    upload.assert_not_awaited()


@pytest.mark.asyncio
async def test_run_backs_up_then_waits_the_interval(tmp_path, mocker):
    source = make_database(tmp_path / 'discord.db')
    upload = AsyncMock()
    sleep = mocker.patch.object(backup_module.asyncio, 'sleep', new=AsyncMock())
    loop = make_loop(source, upload=upload, interval=60.0, retry=5.0, take_lease=AsyncMock(return_value=True))
    await loop.run()
    upload.assert_awaited_once()
    sleep.assert_awaited_once_with(60.0)


@pytest.mark.asyncio
async def test_run_without_the_lease_waits_the_short_retry_and_uploads_nothing(tmp_path, mocker):
    source = make_database(tmp_path / 'discord.db')
    upload = AsyncMock()
    sleep = mocker.patch.object(backup_module.asyncio, 'sleep', new=AsyncMock())
    loop = make_loop(source, upload=upload, interval=60.0, retry=5.0, take_lease=AsyncMock(return_value=False))
    await loop.run()
    upload.assert_not_awaited()
    sleep.assert_awaited_once_with(5.0)


@pytest.mark.asyncio
async def test_run_with_no_lease_function_always_backs_up(tmp_path):
    source = make_database(tmp_path / 'discord.db')
    upload = AsyncMock()
    await asyncio.wait_for(make_loop(source, upload=upload).run(), 5)
    upload.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize('upload_fails', [False, True], ids=['uploaded', 'upload-failed'])
async def test_a_backup_is_one_span_with_the_snapshot_and_upload_under_it_and_error_when_it_fails(
        tmp_path, mocker, upload_fails):
    '''The snapshot runs in a thread; it must still be under the run's span, and a failure must end it ERROR.'''
    exporter = record_spans(mocker)
    source = make_database(tmp_path / 'discord.db')
    seen = {}
    original = backup_module.snapshot_gzipped

    def snapshot_in_span(*args):
        seen['span_id'] = trace.get_current_span().get_span_context().span_id
        return original(*args)

    mocker.patch.object(backup_module, 'snapshot_gzipped', snapshot_in_span)
    loop = make_loop(source, upload=AsyncMock(side_effect=OSError('bucket down') if upload_fails else None))
    if upload_fails:
        with pytest.raises(OSError):
            await loop.backup_once()
    else:
        await loop.backup_once()
    (span,) = exporter.get_finished_spans()
    assert span.name == 'db.backup.run'
    assert span.kind is SpanKind.INTERNAL
    # The marker of a pass of a loop: the loop's own name, as `worker_healthy` reports it
    assert span.attributes['worker'] == LOOP_BACKUP
    assert seen['span_id'] == span.context.span_id
    assert (span.status.status_code is StatusCode.ERROR) is upload_fails


@pytest.mark.asyncio
@pytest.mark.parametrize('fixed', ['discord.sqlite.gz', None])
async def test_the_key_prefix_goes_before_a_fixed_and_a_timestamped_key(tmp_path, fixed):
    '''What keeps two shards sharing a bucket apart, whichever way the key is named.'''
    source = make_database(tmp_path / 'discord.db')
    upload = AsyncMock()
    loop = SqliteBackupLoop(LOGGER, str(source), 'bucket', 0, 0, upload, key=fixed, clock=lambda: NOW,
                            key_prefix='shard-1-of-2-')
    assert await loop.backup_once() == f'shard-1-of-2-{fixed or "2026-12-16-11-30-05.sqlite.gz"}'
