# Database backup

The db pod backs up its own SQLite database (#1321). A worker inside the pod takes a consistent copy on a
timer and uploads it to object storage. It replaces the nightly `discord-db-sqlite-backup` CronJob, which
had to be scheduled onto the db pod's node to share its ReadWriteOnce volume, and sat Pending until its
deadline whenever that pod was down or mid node-cycle.

It is off unless `backup.enabled` is set, and it needs `general.sql_connection_statement` to be a
`sqlite:///` file (a Postgres pod is refused at start).

## What one backup does

1. Takes the `sqlite_backup` lease (a `loop_lease` row, held for one interval). A replica that does not
   get it asks again every `retry_seconds`, so the other pod of a rolling update waits for the claim to
   expire instead of backing up twice, and a pod rolled more often than the interval still gets its turn.
2. Copies the database with SQLite's online-backup API from a read-only connection, so the copy is
   consistent while the pod writes (WAL included). The copy is one self-contained file with no `-wal` or
   `-shm`, is integrity-checked, and is refused if it has no tables. A bad copy is never uploaded.
3. Gzips it and uploads it as `<UTC timestamp>.sqlite.gz` (`%Y-%m-%d-%H-%M-%S`), the key the CronJob used,
   so restores and the bucket's lifecycle rule are unchanged. New keys are never overwrites. With
   `backup.key` set, every backup goes to that one key instead (see [One object, many versions](#one-object-many-versions)).
   A shard of a sharded db ([db pod](db.md)) puts `shard-<id>-of-<count>-` before either kind of key, so shards
   sharing a bucket never write the same one.
4. Removes its staging directory, whether or not the upload worked.

A failed backup raises inside the loop runner, which records the error and retries with backoff. It never
affects the pod's `/health` or `/ready` probes: a bucket that is down is something to alert on, not a
reason to take the database out of its Service.

## Config

```yaml
backup:
  enabled: true
  bucket: discord_database_backups
  interval_seconds: 21600   # default: every 6 hours
  retry_seconds: 300        # default: how long a replica without the lease waits
  staging_dir: /scratch     # default: the system temp directory
  key: discord.sqlite.gz    # default unset: a new <UTC timestamp>.sqlite.gz object per backup
```

The object store is chosen by the environment, through the
[s3-client](https://github.com/tnoff/s3-client) package, and not by this file. In the cluster that is
`S3_BACKEND=oci`, `OCI_NAMESPACE`, `OCI_RESOURCE_PRINCIPAL_REGION`, `OCI_RESOURCE_PRINCIPAL_RPST` and
`OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM`, with the `rpst` sidecar writing the token. Elsewhere it is the usual
`AWS_ENDPOINT_URL_S3`, `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. The snapshot is staged on local
disk, so a pod with a read-only root filesystem needs a writable `staging_dir`.

**The db process now holds a credential.** The pod used to have none; with the worker it carries an
identity that can write to the backup bucket. The OCI policy should allow no more than `manage objects`
in that one bucket.

## One object, many versions

With `backup.key` set, each backup overwrites that one key and the bucket's **object versioning** is the
history. That is only safe on a versioned bucket with a lifecycle rule for previous versions
(`versioning_enabled` and `delete_previous_versions_after` in the terraform bucket module): on an unversioned
bucket a bad backup would replace the last good one, so turn versioning on **before** setting the key. The
bucket should not expire current objects either (`delete_after = 0`), or a worker that stays down would let
the lifecycle delete the only copy.

The write is a plain PUT through the OCI native API, so the bucket creates the version; no gateway sits in
between to drop an overwrite. Restoring picks a version id (OCI console or CLI, `--version-id`) instead of
a timestamp, since s3-client lists and heads objects but does not list versions. A freshness check reads
the key's modification time with a head request, and a delete marker or a 404 counts as stale.

## Monitoring

`heartbeat{background_job="db_backup"}` is 1 while the loop is completing iterations and 0 once it has
gone three intervals without one. It is the uploader's own report: it cannot see an upload that fails
after the request returns, or a bucket that quietly drops it. Alert on the age of the newest object as
well, read from outside the pod, at about twice `interval_seconds`.

## Restore

Stop the db process, `gunzip` the object to the database path, delete any stale `-wal` and `-shm` files
beside it, and start the process.
