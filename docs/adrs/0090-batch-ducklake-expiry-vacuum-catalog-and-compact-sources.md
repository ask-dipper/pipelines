# 0090: Batch DuckLake expiry, vacuum the catalog, and compact sources

Date: 2026-12-12

## Status

Accepted. Amends [0078](0078-keep-a-week-of-ducklake-history.md) for DuckLake
maintenance: snapshot expiry is now batched, the Postgres catalog is vacuumed
after expiry, and each source's raw schemas are compacted nightly under that
source's exclusive-resource tag.

## Context

Running [0078](0078-keep-a-week-of-ducklake-history.md) against a busy DuckLake
client with 15-minute and hourly refresh schedules exposed three failure modes:

1. **Single-transaction expiry exhausts Postgres locks.** A multi-day snapshot
   backlog accumulates thousands of `ducklake_inlined_data_*` tables. A single
   `ducklake_expire_snapshots` call drops all of them in one transaction,
   hitting Postgres's default `max_locks_per_transaction` (64) and failing
   repeatedly on retry.
2. **Unindexed catalog tables stay bloated after expiry.** Plain autovacuum
   does not reclaim heap pages when live rows remain near the end of a table.
   DuckDB's Postgres scanner sequentially scans `lake.ducklake_view` and
   `lake.ducklake_file_column_stats` on metadata refresh; tens of thousands of
   dead view versions left `ducklake_view` at 56 MB and saturated Postgres CPU
   during concurrent reads and builds.
3. **Frequent merge loads accumulate small files and delete files.** Without
   compaction, an hourly merge source accumulated over 5,000 active Parquet
   data files and 4,800 active delete files, slowing staging reads and growing
   `ducklake_file_column_stats`.

## Decision

- **Batch snapshot expiration and raise Postgres's lock budget.**
  `kit.lake_maintenance.expire_snapshots` reads the distinct snapshot
  timestamps at or before the retention window and calls
  `ducklake_expire_snapshots` in batches of at most 500 distinct timestamps,
  ending at the newest snapshot at or before the window so the retained
  boundary is unchanged. `deploy/compose/ducklake.yaml` also starts Postgres
  with `max_locks_per_transaction=512`.
- **Vacuum the Postgres catalog after expiry.** When `lake_maintenance` expires
  snapshots against a Postgres-backed DuckLake, it connects using `PGPASSWORD`
  and runs `VACUUM (FULL, ANALYZE)` with a 15-second `lock_timeout` (falling
  back to non-blocking `VACUUM ANALYZE` if a table is busy) on the existing
  core `lake.ducklake_*` tables when at least 100 snapshots expired, and plain
  `VACUUM ANALYZE` on smaller expirations and other `lake.*` tables.
- **Compact each source's raw schemas nightly under its own exclusive tag.**
  On DuckLake clients in development or production, `lake_compaction` accepts
  an enabled source or pipe name, calls `kit.dagster.hold` on that source's
  `analytics/exclusive-resource` tag so no load of the same source can race a
  rewrite, and runs `ducklake_flush_inlined_data`,
  `ducklake_rewrite_data_files(..., delete_threshold => 0.0)`, and
  `ducklake_merge_adjacent_files` across its raw and staging schemas.
  `lake_compaction_schedule` runs nightly in the 2:00 hour of the client's
  reporting time zone (one hour after `lake_maintenance`) and queues one
  background-priority run per idle enabled source or pipe. Neither job is
  `analytics/startable`.

## Consequences

- Large snapshot backlogs expire cleanly across multiple small transactions
  without exhausting Postgres shared memory.
- Catalog table heap size stays bounded after large expirations without adding
  non-DuckLake indexes or blocking readers past `lock_timeout`.
- Each source's compaction serializes against only its own loads, never against
  dbt builds or other sources; already-compacted tables are no-ops that create
  no snapshots.
- Rewritten pre-compaction Parquet files age out on subsequent
  `lake_maintenance` runs once they pass `time_travel_days` and the settle
  period.
