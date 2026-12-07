# Move a DuckLake to a bucket or return it to disk

The PostgreSQL catalog stays in place. The copy includes the data and deletion
files used by retained snapshots. Clients continue reading and writing during
preparation. Allow a maintenance window for the final inventory, full byte
verification and application restarts.

## Configure the client

Use a dedicated client stack with one standard writer role and the original
Pipelines lake volume at `/var/lib/analytics/lake`. Keep its volume mounted
after the move. Give the host access to both the Pipelines and Dipper checkouts.
Select the same Pipelines project, client directory and environment file used to
start the stack. In its deployment environment, set these values:

| Setting | Value |
| --- | --- |
| `DUCKLAKE_MOVE_BUCKET` | Empty, dedicated canonical `s3://bucket/client-prefix/`. |
| `DUCKLAKE_S3_SETTINGS_HOST_PATH` | Absolute path to the live writer settings JSON from the bucket storage setup. The provider must support conditional create and multipart completion. |
| `DUCKLAKE_MOVE_READER_SETTINGS_HOST_PATH` | Absolute path to the Dipper reader's separate, read-only live bucket settings JSON. |
| `DUCKLAKE_MOVE_READER_PASSWORD_HOST_PATH` | Path to the existing catalog password file for `ducklake_reader`. |
| `DUCKLAKE_MOVE_PROBE_SCHEMA` and `DUCKLAKE_MOVE_PROBE_TABLE` | An existing representative table to compare at its earliest retained version and the current version. |
| `DUCKLAKE_DATA_PATH` | Current active disk root when starting the first move. The host command persists the chosen root. |

Give ingestion and Cube read access to their respective settings files. Keep
the live and backup buckets and identities distinct. Start the configured
code locations. Dipper's running disk reader must already use this lake
volume, catalog network, database, reader login and a working
`DIPPER_READY_QUERY` that reads a modeled measure. Both deployment env files
must be ordinary writable files. Use file-backed settings for this client.
Keep other host-level deployments and direct writer commands paused throughout
the cutover. Coordinate this window with anyone who runs standalone dlt or dbt.

## Prepare and activate

1. In Dipper, a developer confirms `load.start` for `lake_move` with
   `settings: {"confirm": true}`. Use `run.get` for the resulting run ID.
   The preparation job logs verified file and byte counts and emits the
   operation ID and stage. A failed copy can be retried against the same
   prefix. A conflicting existing object stops the move. Investigate the
   named key before retrying.
2. On the host, select the same deployment and run the following command.
   It also performs preparation if the job has not run.

   ```sh
   export CLIENT_DIR=/path/to/pipelines-client
   export ANALYTICS_ENV_FILE=/path/to/pipelines-client/deployment.env
   export DIPPER_DIR=/path/to/dipper
   export DIPPER_CLIENT_DIR=/path/to/dipper-client
   scripts/platform development lake-cutover bucket
   ```

3. The command disables Dagster launches, drains queued and active runs,
   stops the daemon, fences the writer login and waits for remaining sessions.
   It rechecks every referenced file by size and SHA-256, compares the probe
   table through a fresh reader, and updates the catalog root. It then
   recreates the code locations and Cube, waits for readiness, checks the
   catalog and active mount and exercises a rollback-only writer transaction.
   It restores the previous daemon and webserver state. Keep the operation ID
   and timings with the deployment record.

## Recover or roll back

Repeat the same host command after a failure or restart. The operation ID,
previous service state, host deployment identity, roots and stage survive the
container in PostgreSQL. Use the same client checkout and deployment settings
on retry. Selecting a different client stops before either env file changes.
If a service failed to start, correct its configuration or capacity and bring
ingestion up with the selected deployment settings before retrying. If a
queued run cannot drain with the daemon disabled, resolve it in Dagster before
retrying. A pre-switch failure leaves the original catalog root in effect. A
failure during deployment can leave the writer fenced and launches paused.
Use the cutover command to finish or return to disk. Backup hold recovery
checks the hold purpose and owner.

For rollback, a developer can first confirm `lake_rollback` in Dipper with
the same settings. From the host, run:

```sh
scripts/platform development lake-cutover disk
```

Before a bucket-only write, rollback verifies and reuses the original files.
After a write, the very same command inventories the current retained catalog
and copies missing files back to disk. It checks free disk for those files
before switching. Keep temporary space available in ingestion for the largest
retained file. An interrupted final copy keeps the active root and writer hold.
Before releasing the writer, the host opens every retained file as the running
Cube reader. If a reused file is private to the writer, the check reports its
path and keeps launches paused. Grant the reader access to the reported file
and its parent directories according to the volume's existing ownership or
ACL policy, then repeat the disk cutover.
Resolve capacity or conflicting file contents, then retry. A deployment never
deletes the previous root. Retiring that volume is a separate operator decision.

## Rehearse the window

Run from Pipelines with Docker and a sibling Dipper checkout containing the
bucket reader. Each command uses a disposable catalog and object store.
`TMPDIR` selects the host filesystem for both copies. For the large fixture,
allow over 100 GB free there, plus Docker space for images and working files.

```sh
DIPPER_DIR=../dipper scripts/platform local lake-move
DIPPER_DIR=../dipper scripts/platform local lake-move --large
```

The large run generates at least 48,700,000,000 retained bytes in roughly
32 MiB batches. The drill checks a conflicting object, a retry, a process
restart, historical and current rows, Cube reads, rollback before and after
a bucket-only write, and a resumed dlt load. Record file count, bytes,
transfer and checksum/readback seconds, preparation time, rollback disk
requirement and the measured fenced interval for each direction. This interval
includes the Cube startup/read check, which the drill also times separately.
For a real deployment, include time to drain existing jobs and recreate the
code locations. Use measurements from the intended storage region and host to
book the window.
