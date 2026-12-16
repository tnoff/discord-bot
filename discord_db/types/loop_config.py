'''
The config the db pod's markov loop reads (docs/markov.md).
'''
from pydantic import BaseModel, Field, model_validator


class MarkovConfig(BaseModel):
    '''Markov chain configuration'''
    loop_sleep_interval: float = 300.0
    message_check_limit: int = 16
    history_retention_days: int = 365


class BackupConfig(BaseModel):
    '''
    The db pod's SQLite backup worker (docs/db_backup.md). Off unless ``enabled``.

    The object store itself is chosen by the environment, through the s3-client package
    (``S3_BACKEND=oci`` and the ``OCI_*`` variables, or the ``AWS_*`` ones), so no credential or
    endpoint is read from this file.
    '''
    enabled: bool = False
    bucket: str | None = None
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
