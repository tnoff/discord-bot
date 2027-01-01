'''
One backup of the db pod's SQLite database, to object storage (#1321).

Replaces the nightly ``discord-db-sqlite-backup`` CronJob, which had to be scheduled onto the db pod's
node to share its ReadWriteOnce volume. The worker lives in the pod that owns the file, so there is no
second pod to place.

The copy is taken the way ``database_backup`` took it: SQLite's online-backup API from a read-only
connection, so it is consistent while the pod writes (WAL included), written as one self-contained
file with no ``-wal`` or ``-shm``, integrity-checked, and refused if it has no tables. It is gzipped and
uploaded under ``<UTC timestamp>.sqlite.gz``, the key format the CronJob used, so a restore and the
bucket's lifecycle rule do not change. With ``backup.key`` set it is uploaded to that one key instead,
overwriting the last backup: the history is then the bucket's object versions.

Discord-free and clock-free: the upload and the lease are injected, which is the seam the tests use.
'''
import asyncio
import gzip
import os
import shutil
import sqlite3
import tempfile
from datetime import datetime, timezone
from logging import Logger
from pathlib import Path
from typing import Awaitable, Callable
from urllib.parse import quote

from opentelemetry.trace import SpanKind

from discord_core.utils.otel import AttributeNaming, async_otel_span_wrapper

OTEL_SPAN_PREFIX = 'db.backup'

# LoopHealth registry key and heartbeat background_job value; also the `worker` of each pass's span, so a dashboard
# can put the loop's health beside the passes that failed.
LOOP_BACKUP = 'db_backup'

# The key is the file name alone: a key with a leading slash is accepted by Oracle's S3 API and refused
# by S3-compatible gateways in front of it. Same format as the CronJob's `date -u '+%Y-%m-%d-%H-%M-%S'`.
KEY_TIMESTAMP_FORMAT = '%Y-%m-%d-%H-%M-%S'
KEY_SUFFIX = '.sqlite.gz'

# (bucket, file_path, key) -> uploaded. Raises on failure.
Upload = Callable[[str, Path, str], Awaitable[object]]
# () -> bool: claim this interval's backup. False means another db replica already holds it.
TakeLease = Callable[[], Awaitable[bool]]


class BackupError(Exception):
    '''The snapshot was not good enough to upload.'''


def snapshot(source_path: str, destination_path: str) -> None:
    '''
    Copy ``source_path`` to ``destination_path`` and check the copy.

    The source is opened read-only, so a wrong path is an error rather than a new empty database.
    Raises BackupError, or sqlite3.Error, and leaves nothing for the caller to clean up but the
    staging directory.
    '''
    if not os.path.isfile(source_path):
        raise BackupError(f'source database not found: {source_path}')
    source = sqlite3.connect(f'file:{quote(source_path)}?mode=ro', uri=True)
    destination = sqlite3.connect(destination_path)
    try:
        source.backup(destination)
        # One self-contained file: no -wal/-shm to ship or lose on restore.
        destination.execute('PRAGMA journal_mode=DELETE')
        result = destination.execute('PRAGMA integrity_check').fetchall()
        if result != [('ok',)]:
            raise BackupError(f'integrity_check failed on the copy: {result}')
        tables = destination.execute("SELECT count(*) FROM sqlite_master WHERE type='table'").fetchone()[0]
        if tables == 0:
            raise BackupError('the copy has no tables; refusing to treat it as a backup')
    finally:
        source.close()
        destination.close()


def snapshot_gzipped(source_path: str, staging_dir: str) -> Path:
    '''
    Snapshot into ``staging_dir`` and gzip it; the uncompressed copy is removed. The staged names are
    fixed, not the object key, so any key (a timestamp, or one fixed name) stages the same way.
    '''
    raw = Path(staging_dir) / 'snapshot.sqlite'
    packed = Path(staging_dir) / 'snapshot.sqlite.gz'
    snapshot(source_path, str(raw))
    with raw.open('rb') as src, gzip.open(packed, 'wb') as dst:
        shutil.copyfileobj(src, dst)
    raw.unlink()
    return packed


def backup_key(now: datetime) -> str:
    '''The object key for a backup taken at ``now``.'''
    return f'{now.astimezone(timezone.utc).strftime(KEY_TIMESTAMP_FORMAT)}{KEY_SUFFIX}'


class SqliteBackupLoop:
    '''
    One iteration of the backup loop: ``run`` takes and uploads a backup if this replica holds the
    lease, then waits. Raises when the backup fails, so the loop runner records the error and retries
    with backoff; it never raises for a lease held elsewhere.

    The lease is held for ``interval_seconds`` and renews for the same holder, so a failed upload that
    is retried is not blocked by its own claim, while a second replica (the other pod of a rollout)
    waits ``retry_seconds`` at a time until the claim expires.
    '''

    def __init__(self, logger: Logger, source_path: str, bucket: str, interval_seconds: float,
                 retry_seconds: float, upload: Upload, take_lease: TakeLease | None = None,
                 staging_dir: str | None = None, clock: Callable[[], datetime] | None = None,
                 key: str | None = None, key_prefix: str = ''):
        self.logger = logger
        self.source_path = source_path
        self.bucket = bucket
        self.interval_seconds = interval_seconds
        self.retry_seconds = retry_seconds
        self.upload = upload
        self.take_lease = take_lease
        self.staging_dir = staging_dir
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.key = key
        # Put before every key, fixed or timestamped: what keeps two shards sharing a bucket apart.
        self.key_prefix = key_prefix

    async def backup_once(self) -> str:
        '''Take one backup, upload it, and return its key. Nothing is left on disk afterwards.'''
        # A fixed key overwrites the last backup in place (the bucket's versioning keeps the history);
        # without one, every backup is a new object and nothing is ever overwritten.
        key = self.key_prefix + (self.key or backup_key(self.clock()))
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.run', kind=SpanKind.INTERNAL,
                                           attributes={AttributeNaming.WORKER.value: LOOP_BACKUP}):
            # A directory per run, so two runs (the surge pod of a rollout) cannot clobber each other.
            with tempfile.TemporaryDirectory(dir=self.staging_dir, prefix='sqlite-backup-') as staging:
                packed = await asyncio.to_thread(snapshot_gzipped, self.source_path, staging)
                await self.upload(self.bucket, packed, key)
        self.logger.info(f'Backup :: uploaded {key} to {self.bucket}')
        return key

    async def run(self) -> None:
        '''One loop iteration: back up if this replica holds the lease, then sleep until the next one.'''
        if self.take_lease is not None and not await self.take_lease():
            self.logger.debug('Backup :: another replica holds this interval, asking again later')
            await asyncio.sleep(self.retry_seconds)
            return
        await self.backup_once()
        await asyncio.sleep(self.interval_seconds)
