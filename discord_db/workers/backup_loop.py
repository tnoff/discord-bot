'''
The db pod's SQLite backup worker (#1321): runs ``SqliteBackupLoop`` on a timer for the life of the pod.

**It must never fail the pod's probes.** Commands and the broker depend on this pod, and a bucket that is
unreachable is no reason to take the database out of its Service. The worker registers in ``LOOP_HEALTH`` as
a non-gating loop: it is judged and reported like any other (``worker_healthy{worker="db_backup"}`` goes to 0
when it has missed three intervals, and the probe payload names it ``stalled``), but the registry's probe
answers do not count it. A backup that keeps failing is something to alert on (that gauge, and an ERROR
``db.backup.run`` span), not a reason to restart the database or take it out of its Service. That was the
objection to a sidecar, and it does not apply to a task.

The heartbeat only says the loop is completing iterations. It is the uploader's own report: an upload
that fails after the request returns, or a bucket that silently drops it, still looks healthy from
here, so every upload is read back (``upload_to_store``): a HEAD of the key, whose size must be the file's.
A backup that did not land is then an ERROR ``db.backup.run`` span, and one that never ran is the missing
OK span the DB Backup Missing alert watches, so no second pod is needed to check.

Off unless ``backup.enabled``; needs a SQLite DSN, since the copy is SQLite's online-backup API.
'''
from asyncio import CancelledError, Event, Task, create_task
from logging import Logger
from pathlib import Path

from s3_client import config_from_env
from s3_client.aio import head_object_async, upload_file_async
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig, return_loop_runner
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import publish_worker_health

from discord_db.clients.loop_lease_client import LoopLeaseClient
from discord_db.loop_logic.backup import LOOP_BACKUP, BackupError, SqliteBackupLoop
from discord_db.sharding import backup_key_prefix
from discord_db.types.loop_config import BackupConfig

# The lease every replica contends for; one name, so one backup per interval across replicas.
LEASE_BACKUP = 'sqlite_backup'


async def upload_to_store(bucket: str, file_path: Path, key: str) -> bool:
    '''
    Upload through the s3-client package, which the environment configures, then read it back: a HEAD of
    the key must find an object of the size uploaded (the current version, on a versioned bucket). Raises
    ``BackupError`` when it does not, so an accepted upload that did not land fails the run.

    The config is read per upload, not once at start: the OCI resource principal's token is rewritten
    by the rpst sidecar every few minutes and the client should see the current one.
    '''
    config = config_from_env()
    await upload_file_async(bucket, file_path, key, config=config)
    info = await head_object_async(bucket, key, config=config)
    expected = file_path.stat().st_size
    if info is None or info.size != expected:
        found = 'no object' if info is None else f'{info.size} bytes'
        raise BackupError(f'read-back of {key} in {bucket} found {found}, uploaded {expected} bytes')
    return True


class BackupWorker:
    '''Start and stop the backup loop. Same ``start(stop_event)`` / ``stop()`` shape as ``DispatchLoopPair``.'''

    def __init__(self, logger: Logger, loop: SqliteBackupLoop):
        self.logger = logger
        self.loop = loop
        self.task: Task | None = None
        self._stop_event: Event | None = None

    # What ``return_loop_runner`` asks of a bot, for a pod that has none: ready now, closed on stop.
    async def wait_until_ready(self) -> None:
        '''There is no cache to wait for.'''

    def is_closed(self) -> bool:
        '''True once the pod has been asked to stop.'''
        return self._stop_event is not None and self._stop_event.is_set()

    def start(self, stop_event: Event) -> None:
        '''Register health and the heartbeat gauge and start the loop. Needs a running event loop.'''
        self._stop_event = stop_event
        # The loop sleeps a whole interval per iteration, so its staleness window is sized from that
        # rather than the process default, or it would read as stalled between backups.
        health = LOOP_HEALTH.register_for_interval(LOOP_BACKUP, self.loop.interval_seconds, gating=False)
        publish_worker_health()
        self.task = create_task(return_loop_runner(self.loop.run, self, self.logger, health=health)())

    async def stop(self) -> None:
        '''Cancel the loop. A backup in flight is dropped: nothing is half-published, and the next pod redoes it.'''
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except CancelledError:
                pass
        self.task = None


def sqlite_path(general_config: GeneralConfig) -> str:
    '''The file the DSN names, or a DiscordBotException when the pod is not on SQLite.'''
    message = 'backup.enabled needs general.sql_connection_statement to be a sqlite:/// file'
    try:
        url = make_url(general_config.sql_connection_statement or '')
    except ArgumentError as error:
        raise DiscordBotException(message) from error
    if not url.drivername.startswith('sqlite') or not url.database:
        raise DiscordBotException(message)
    return url.database


def build_backup_worker(settings: dict, general_config: GeneralConfig, lease: LoopLeaseClient,
                        logger: Logger) -> BackupWorker | None:
    '''The worker ``backup.enabled`` turns on, validated against its own section; None when it is off.'''
    config = BackupConfig.model_validate(settings.get('backup', {}))
    if not config.enabled:
        return None
    loop = SqliteBackupLoop(logger, sqlite_path(general_config), config.bucket, config.interval_seconds,
                            config.retry_seconds, upload_to_store,
                            # Held for the interval and left to expire, so one replica backs up per interval.
                            lambda: lease.acquire(LEASE_BACKUP, config.interval_seconds),
                            staging_dir=config.staging_dir, key=config.key,
                            key_prefix=backup_key_prefix(general_config.database_shard_id,
                                                         general_config.database_shard_count))
    return BackupWorker(logger, loop)
