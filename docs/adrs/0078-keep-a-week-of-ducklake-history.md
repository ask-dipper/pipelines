# 0078: Keep a week of DuckLake history

Date: 2026-12-06

## Status

Accepted by the owner on 2026-12-06, who chose to keep 7 days of time
travel. Extends [0038](0038-serve-each-client-from-ducklake-or-snowflake.md),
whose DuckLake clients now expire old snapshots, and relies on
[0064](0064-retry-ducklake-commits-and-build-once-per-history-load.md)'s
retries for commits that race it. Amended on 2026-12-06, when the owner chose
to make its settle period outlast every run limit, not a 4-hour one that
three kinds of run exceeded. Amended by
[0090](0090-batch-ducklake-expiry-vacuum-catalog-and-compact-sources.md), which
batches expiry, vacuums the Postgres catalog after expiry, and adds per-source
nightly compaction.

## Context

Every commit to a DuckLake adds a snapshot, and DuckLake keeps every
snapshot, and every file one reads, until it is told to expire them
([DuckLake's recommended maintenance](https://ducklake.select/docs/stable/duckdb/maintenance/recommended_maintenance)).
Nothing here told it to. A busy client's Postgres catalog took about 20,000
snapshots a day. Each `dbt build` replaces every view, so its `ducklake_view`
held 38,700 rows for 84 current views, and each replaced small table left an
inlined-data table behind. Its builds and checks ran several times slower
than the same project on a laptop.

On a synthetic Postgres-catalog lake grown the same way (20 tables appended
to and 83 views and 15 tables replaced per cycle, 160 cycles), each cycle
took 3.3 s at the start and 5.6 s by the end. With 22,900 snapshots,
expiring those older than the window (all but the last 2,000) took 38 s on a
laptop, and:

| Measured on the lake | Before | After |
| --- | --- | --- |
| Snapshots | 22,914 | 2,001 |
| `ducklake_view` rows | 14,022 | 1,639 |
| Catalog tables in Postgres | 2,524 | 274 |
| Replace 83 views, one commit each | 6.1 s | 2.3 s |
| Replace 10 tables, one commit each | 0.95 s | 0.52 s |
| Query each of 83 views, as tests do | 0.55 s | 0.20 s |
| Attach the lake | 0.10 s | 0.04 s |

The next run deleted the 1,520 Parquet files only expired snapshots read.
A writer committing throughout an expiry carried on without an error.

## Decision

- **`client.yaml` names how long a lake keeps its history.**
  `ducklake.time_travel_days`, a whole number of at least 1, defaults to 7.
  Only a `warehouse: ducklake` client may set it.
- **A nightly job runs DuckLake's own maintenance.** On a DuckLake client in
  development or production, `lake_maintenance` runs, in order,
  `ducklake_expire_snapshots` for snapshots older than the window, but the
  newest one at or before its start, which a read of the lake as it was then
  resolves to (the current one is always newer), `ducklake_cleanup_old_files` for files expired
  more than the settle period ago, and `ducklake_delete_orphaned_files` for
  files no snapshot lists that are older than the settle period. The settle
  period is the longest any run may last plus an hour, so no run still
  reading an expired snapshot, or about to commit a file it wrote, loses a
  file under it. *(Amended 2026-12-06: it was a day, against a stated 4-hour
  longest run, while Shopify orders ran for 6 hours, a weekly audit for a
  day and a build without limit.)*
- **Every run has a limit, and the settle period follows the longest.** The
  instance stops a run without its own `dagster/max_runtime` after 6 hours
  (`run_monitoring.max_runtime_seconds`), and `dbt_build` stops after 4. Each
  night the job reads its code location's job limits, a weekly audit's day
  and the instance's default, and adds an hour; today that is 25 hours. A job
  in the dbt code location declares no limit above the instance's, which a
  test there holds. With run monitoring off, or no default, the job fails
  and deletes nothing.
- **`lake_maintenance_schedule` starts it every night**, in the 1:00 hour
  of the client's reporting time zone, at a minute derived from its name. It
  is running from the start, unlike a source's schedules, since a lake no one
  maintains grows without end. A tick skips while a run is active, and its
  run waits behind loads and builds in the work lane.
- **It never runs beside a build Dagster runs.** The job holds the
  `dbt_project` exclusive tag, as builds, the docs job and the deletion jobs
  do. Loads and checks still commit while it runs, as does a build a person
  starts outside Dagster with `./scripts/platform development dbt build`; a
  commit that loses the race for the next snapshot retries
  ([0064](0064-retry-ducklake-commits-and-build-once-per-history-load.md)).
- **No other maintenance, and no catalog changes.** The job does not run
  `CHECKPOINT`, `ducklake_merge_adjacent_files`, `ducklake_rewrite_data_files`
  or `ducklake_flush_inlined_data`. Expiry already drops the inlined-data
  tables and view rows only old snapshots used. The others rewrite a table's
  data, which a concurrent load to that table conflicts with and fails on at
  once. DuckLake documents no indexes for its catalog, only that Postgres
  should vacuum now and then, which autovacuum does; a `VACUUM ANALYZE` after
  expiry changed none of the timings above. The catalog's schema stays
  DuckLake's own.

## Consequences

- A DuckLake client can read its lake as it was up to 7 days ago, or as many
  days as it names, and no further back. That holds for readers outside
  Dagster too, such as one using `ducklake_reader`: a read that holds a
  snapshot from before the window can fail while maintenance runs.
- The first night on a lake that was never maintained expires its whole
  history, which on a slow host can take many minutes, within the job's
  4-hour limit. Files that history alone read go the night after.
- The job adds a schedule without `analytics/schedule-role`: it times no
  source and no `client.yaml` setting names its time. It is not startable;
  a person can still launch it in Dagster.
- Snowflake clients and the local target, whose loads write a DuckDB file per
  source, have neither the job nor the schedule.
- Small Parquet files from frequent appends stay small. Compacting them
  needs a way to keep loads of the same table out, which this does not add.

## Alternatives considered

- **Run `CHECKPOINT` nightly.** Rejected: it also merges and rewrites data
  files and flushes inlined data, which race loads of the same table.
- **Expire after each build.** Rejected: it ties maintenance to the dbt
  project, and builds that follow loads would each spend time on it.
- **Hold every load's exclusive tag.** Not possible: a run holds one value
  of the tag, and each dataset's loads hold their own. The retries make
  racing them safe.
- **Add indexes to the catalog tables.** Rejected: DuckLake owns the schema
  and recommends none, and bounding the history removed the slowdown.
