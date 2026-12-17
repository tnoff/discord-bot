'''
The db pod's SQLite backup worker (#1321): runs ``SqliteBackupLoop`` on a timer for the life of the pod.

**It must never fail the pod's probes.** Commands and the broker depend on this pod, and a bucket that is
unreachable is no reason to take the database out of its Service. The worker's health lives in
``LOOP_HEALTH`` for the heartbeat gauge, and nothing in this pod's health server reads it: a backup that
keeps failing is something to alert on (``heartbeat{background_job="db_backup"}`` going to 0), not a
reason to restart the database. That was the objection to a sidecar, and it does not apply to a task.

The heartbeat only says the loop is completing iterations. It is the uploader's own report: an upload
that fails after the request returns, or a bucket that silently drops it, still looks healthy from
here, so freshness is also checked from outside, by reading the newest object's age.

Off unless ``backup.enabled``; needs a SQLite DSN, since the copy is SQLite's online-backup API.
'''
from asyncio import CancelledError, Event, Task, create_task
from functools import partial
from logging import Logger
from pathlib import Path

from s3_client import config_from_env
from s3_client.aio import upload_file_async
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig, return_loop_runner
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import METER_PROVIDER, MetricNaming, create_observable_gauge, loop_heartbeat_observations

from discord_db.clients.loop_lease_client import LoopLeaseClient
from discord_db.loop_logic.backup import SqliteBackupLoop
from discord_db.types.loop_config import BackupConfig

# LoopHealth registry key and heartbeat background_job value.
LOOP_BACKUP = 'db_backup'

# The lease every replica contends for; one name, so one backup per interval across replicas.
LEASE_BACKUP = 'sqlite_backup'


async def upload_to_store(bucket: str, file_path: Path, key: str) -> bool:
    '''
    Upload through the s3-client package, which the environment configures.

    The config is read per upload, not once at start: the OCI resource principal's token is rewritten
    by the rpst sidecar every few minutes and the client should see the current one.
    '''
    return await upload_file_async(bucket, file_path, key, config=config_from_env())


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
        health = LOOP_HEALTH.register_for_interval(LOOP_BACKUP, self.loop.interval_seconds)
        create_observable_gauge(METER_PROVIDER, MetricNaming.HEARTBEAT.value,
                                partial(loop_heartbeat_observations, LOOP_BACKUP), 'Database backup loop heartbeat')
        self.task = create_task(return_loop_runner(self.loop.run, self, self.logger, health=health)())

    async def stop(self) -> None:
        '''Cancel the loop. A backup in flight is dropped: nothing is half-published, and the next pod redoes it.'''
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except CancelledError:
                pass
        # A deliberate stop is not a wedge: do not let a draining pod fail its own liveness probe.
        LOOP_HEALTH.mark_stopped(LOOP_BACKUP)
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
                            staging_dir=config.staging_dir, key=config.key)
    return BackupWorker(logger, loop)
