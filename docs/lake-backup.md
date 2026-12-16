# Back up and restore a DuckLake warehouse

Each completed generation contains the full PostgreSQL catalog, inlined rows,
and the data and delete files referenced by the retained history. Its manifest
records the capture time in UTC, latest snapshot, storage root, toolkit
versions, byte counts and SHA-256 checksums. The recovery point is the
capture time. Changes committed after that time must be replayed if needed.

## Configure the archive

Provision an independent backup bucket with its own access key and secret.
Allow the backup identity to list, read, upload, complete multipart uploads
and delete objects in this client's archive prefix. At the provider, deny the
live writer and reader access to that bucket. Grant the live writer access to
its lake prefix only. Use a dedicated prefix for each catalog. The backup
operator trusts ingestion code on the client host, where both credentials
are mounted. Keep separate credentials for offline recovery and monitoring.
An external monitor needs list and read only.

Set these values in the client's deployment environment. Times below are
examples. Choose cadence, retention and the maximum acceptable recovery-point
age for the client. Leave the archive URI unset to keep backup disabled.

```dotenv
DUCKLAKE_BACKUP_URI=s3://recovery-bucket/acme/generations/
DUCKLAKE_BACKUP_SETTINGS_HOST_PATH=/srv/acme/secrets/backup.json
DUCKLAKE_BACKUP_CRON="0 2 * * *"
DUCKLAKE_BACKUP_RETENTION_DAYS=7
DUCKLAKE_BACKUP_MAX_AGE_HOURS=26
```

Use the same JSON fields and permissions as the lake's S3 settings file.
Make it readable by container UID 10001. Redeploy the stack. On a configured
DuckLake client, Dagster starts the UTC backup schedule and an independent
hourly freshness schedule. Failed jobs go to the Dagster run log and the
existing Slack failure sensor when enabled. To detect a host outage, run
`python -m analytics_ingestion.backup freshness` on a separate monitored
host using the archive URI, container settings path and max age. Alert on
nonzero exit or a missed monitor run. Synchronize both clocks. A future-dated
capture fails the monitor.

## The write window

Schedule the backup between loads and builds. New writer connections are
denied during the hold. Existing ones have five minutes to drain. Queued
jobs or direct dbt commands that attempt a new connection can fail and
should be retried when the hold ends. Read-only queries continue. Scratch
disk must accommodate the catalog dump, largest lake file and their
verification copies. Every file is read back before publication.

To capture or inspect the latest recovery point manually, run these commands
from the Pipelines checkout for the selected client.

```sh
scripts/platform development compose exec -T ingestion python -m analytics_ingestion.backup backup
scripts/platform development compose exec -T ingestion python -m analytics_ingestion.backup freshness
```

A crashed backup can leave the writer fenced. Identify the terminated
backup's Dagster run ID, or the hold owner printed by the CLI. Confirm its
process has stopped. Restore access with the matching ID.

```sh
scripts/platform development compose exec -T ingestion python -m analytics_ingestion.backup recover-hold "$owner"
```

Normal failures release their own hold. A different owner or an active
backup blocks recovery. Retention preserves the newest completed generation
and resumes interrupted deletions. Inspect unfinished uploads separately
before removing their unique prefixes.

## Recover a generation

1. Provision the same toolkit release and run the normal PostgreSQL catalog
   bootstrap on the recovery stack. It creates the `ducklake` writer and
   `ducklake_reader` logins, using that stack's password files. Supply the
   archive settings and, for an S3 target, writer settings for the new data
   prefix. PostgreSQL admin access is local to the selected stack.
   Never restore the [DuckLake read cache](../deploy/compose/README.md#ducklake-read-cache).
   Clear it first if reusing a recovery stack's `working` volume.
2. Select a completed generation. Use its UUID from the successful Dagster
   run, the CLI, or its completion record in the archive's `complete/`
   directory. For disk, Compose supplies a persistent recovery volume shared
   by ingestion and transformations. For a bucket, provide a writable sibling
   recovery prefix that the live lake's orphan cleanup cannot traverse.
3. Run the restore. It allocates a unique database and directory, verifies
   the dump and files, applies ownership and default grants from the dump,
   clears pending deletions, and opens the recovered database. A failed
   attempt leaves the active lake serving. Keep failed target artifacts for
   inspection and remove only the specific failed recovery's resources.

```sh
scripts/platform development compose exec -T ingestion python -m analytics_ingestion.backup restore "$generation" /var/lib/analytics/recovery
# For an S3 recovery root:
scripts/platform development compose exec -T ingestion python -m analytics_ingestion.backup restore "$generation" s3://live-bucket/acme/recovery/
```

4. Use the emitted `DUCKLAKE_CATALOG_DATABASE` and `DUCKLAKE_DATA_PATH`
   for the recovery stack. Set Cube's `PGDATABASE` to the recovered database
   and its bucket reader prefix to the new root, or mount the recovered disk
   directory read-only at `/lake/data`. For a Docker named volume, select the
   returned subdirectory with Compose's `volume.subpath`. Confirm a historical
   query, a current Cube query and a new write. Reconcile ingestion cursors
   and work committed since the chosen recovery point before resuming loads.
5. For production cutover, stop writers and drain running jobs first, apply
   the verified settings to all consumers, then restart them together. Keep
   the old database and data root available until recovery is accepted.

## Time a synthetic drill

With Docker, run `scripts/platform local lake-backup`. The command uses
disposable Postgres and S3 services on an internal network. It tests both
disk and bucket lakes with a historical snapshot, update, delete, inlined
row, a later commit excluded by recovery, a resumed write, and a query
from a fresh DuckDB connection using the read-only catalog login and, in a
bucket, the read-only key.
The printed recovery interval includes that final reader query.

A local Docker rehearsal on 2026-12-06 produced the following timings for
5,000 original rows and three retained Parquet files. Recovery starts at
restore invocation and includes verification, a new dlt load, and the
reader's successful count. That rehearsal read through a Cube container,
whose start is in these numbers; the drill now reads with DuckDB alone, and
Dipper's own checks cover Cube. These fixture timings
establish the procedure. Measure the client's retained data volume and
network throughput before choosing recovery targets.

| Source | Writer hold | Verified backup | Restore through reader |
| --- | ---: | ---: | ---: |
| Disk | 0.18 s | 0.32 s | 24.63 s |
| S3-compatible fixture | 0.18 s | 0.30 s | 23.20 s |
