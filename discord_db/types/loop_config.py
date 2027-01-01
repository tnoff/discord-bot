'''
The config the db pod's markov loop reads (docs/cogs/markov.md).
'''
from pydantic import BaseModel, Field, field_validator, model_validator


class MarkovConfig(BaseModel):
    '''Markov chain configuration'''
    loop_sleep_interval: float = 300.0
    message_check_limit: int = 16
    history_retention_days: int = 365


class BackupConfig(BaseModel):
    '''
    The db pod's SQLite backup worker (docs/pods/db_backup.md). Off unless ``enabled``.

    The object store itself is chosen by the environment, through the s3-client package
    (``S3_BACKEND=oci`` and the ``OCI_*`` variables, or the ``AWS_*`` ones), so no credential or
    endpoint is read from this file.
    '''
    enabled: bool = False
    bucket: str | None = None
    # The object key every backup is written to. Unset (the default), each backup is a new object named
    # <UTC timestamp>.sqlite.gz. Set, each backup OVERWRITES this one key, which only keeps history if the
    # bucket is versioned with a lifecycle rule for previous versions: on an unversioned bucket a bad
    # backup would replace the last good one. Restores then pick a version id instead of a timestamp.
    key: str | None = None
    # Seconds between backups. Every few hours, since the worker costs one local copy and one upload.
    interval_seconds: float = Field(default=21600.0, gt=0)
    # Seconds to wait before asking again when another replica holds this interval's lease.
    retry_seconds: float = Field(default=300.0, gt=0)
    # Where the snapshot and its gzip are staged. Defaults to the system temp directory.
    staging_dir: str | None = None

    @model_validator(mode='after')
    def bucket_required_when_enabled(self):
        '''A backup with nowhere to go is a config error, not a loop that fails every interval.'''
        if self.enabled and not self.bucket:
            raise ValueError('backup.bucket is required when backup.enabled is set')
        return self

    @field_validator('key')
    @classmethod
    def key_is_a_plain_name(cls, value):
        '''A key with a leading slash is accepted by Oracle's S3 API and refused by S3-compatible gateways.'''
        if value is not None and (not value or value.startswith('/')):
            raise ValueError('backup.key must be a non-empty object name without a leading slash')
        return value
