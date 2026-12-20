# 0096: Add MotherDuck as a serving warehouse

Date: 2026-12-19

## Status

Accepted by the owner on 2026-12-19 for Pipelines #487. Amends
[0038](0038-serve-each-client-from-ducklake-or-snowflake.md), which removed
MotherDuck from the toolkit: DuckLake stays the default and Snowflake stays.
Nothing here is built.

## Context

[0031](0031-serve-each-client-from-motherduck-or-snowflake.md) made MotherDuck
the low-cost warehouse.
[0038](0038-serve-each-client-from-ducklake-or-snowflake.md) replaced it with
a DuckLake on the brand's server, so the low-cost option would be open and
under the brand's control.

That lake is the most work to run. It needs a Postgres catalog, a data folder
or bucket, a backup of both, and expiry, compaction and relocation jobs
([0078](0078-keep-a-week-of-ducklake-history.md),
[0084](0084-store-ducklake-data-in-a-bucket.md),
[0085](0085-fence-ducklake-writes-during-backup.md),
[0090](0090-batch-ducklake-expiry-vacuum-catalog-and-compact-sources.md)). A
brand that wants none of that has only Snowflake, whose minimum cost is high
for its data. A hosted vendor holding the data is a trade the toolkit already
accepts for Snowflake.

MotherDuck now hosts DuckLake databases. It keeps the catalog, and keeps the
data either in its own storage or in the brand's bucket. A client reaches one
with a token, in DuckDB's SQL dialect. As of 2026-12-19 MotherDuck supports
DuckDB 1.5.6, the version the toolkit pins.

MotherDuck's documentation says one account may write to a DuckLake database,
that concurrent appends are allowed, that the first of two updates or deletes
of one table wins, and that concurrent DDL is not allowed. Loads and builds
create tables, and a concurrent-writers target runs four at once
([0059](0059-run-ducklake-loads-together.md)).

### Spike, 2026-12-19

A throwaway script ran each writer as its own process, as run containers do,
against a DuckLake database on MotherDuck's storage and compute, from an
operator workstation with DuckDB 1.5.6. Each load created tables, replaced a
staging table, merged it in a transaction and altered a table. Each build
replaced three tables twice. Every writer ran eight rounds on tables of 1,000
to 2,000 rows.

| Writers at once | Statements | Failed | Slowest statement |
| --- | ---: | ---: | ---: |
| Two loads and a build | 224 | 0 | 0.8 s |
| Three loads and a build | 296 | 0 | 1.1 s |
| Three appending to one table | 24 | 0 | 0.7 s |
| Three updating one table | 24 | 5 | 0.6 s |

Concurrent table creation by one account did not fail. Updates of one table
failed at commit with a transaction conflict, as they do on today's DuckLake.
The spike did not use dlt or dbt, a large table, a long history load, the
brand's own bucket, or a DuckDB client that commits to the catalog itself.

## Decision

- **`warehouse` takes a third value, `motherduck`.** `ducklake` stays the
  default for new clients. Use `motherduck` when a brand wants a hosted
  warehouse and does not run Snowflake.
- **It is a DuckLake database on MotherDuck's storage and compute.** One
  table format then covers both DuckDB-dialect warehouses, with the same
  snapshots and the same conflict rules. A MotherDuck native database is not
  a target.
- **Development and production are separate databases**, each named in the
  environment, with a token of its own, under 0038's isolation rules. Local
  development and offline checks stay on DuckDB files.
- **The token comes from a mounted file** and reaches DuckDB through its
  environment variable. It never appears in a connection string, a profile or
  a log, as with the catalog password in 0038.
- **dlt and dbt select it from `client.yaml` and the environment only.** dbt
  runs on the DuckDB adapter, so models and macros are shared with DuckLake.
- **It is a concurrent-writers target.** It uses the same Dagster instance as
  DuckLake and Snowflake: three work runs and a check, with the
  `analytics/exclusive-resource` tag keeping two writers off one dataset and
  two builds apart ([0057](0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md)).
- **The lake's own jobs and settings stay with `ducklake`.** Backup,
  relocation, compaction, catalog maintenance, the Parquet block caches and
  `ducklake.time_travel_days` do not apply, and `client.yaml` refuses the
  `ducklake` block on a MotherDuck client as it does on Snowflake.
- **A reader outside the stack uses a read scaling token.** Dipper's Cube
  reads with it and cannot write.
- **Acceptance needs a live check** against a development MotherDuck database:
  a real load through dlt, a dbt build beside it, a history load, and a read
  with the reader's token. It runs on an approved account, not in CI.

## Consequences

- A MotherDuck client runs no lake catalog, bucket, lake backup or lake
  maintenance. Its server still runs Dagster and its Postgres.
- The brand's data lives with a vendor and is not readable as files. Leaving
  means exporting it. The toolkit takes no backup of it.
- Three serving warehouses must stay supported. MotherDuck shares the DuckDB
  dialect, so it adds a live check, not a set of macros.
- Each DuckDB upgrade waits until MotherDuck supports that version.
- Read scaling replicas can trail writes by a few minutes. A reader may not
  see a load the moment it ends.
- `contract.json` gains the value, which Dipper reads. Dipper needs its own
  change to read a MotherDuck client and to say which warehouse it is.
- The history trim and raw migration paths written for DuckDB and DuckLake
  must be shown to work on MotherDuck, or be refused there.

## Open

- **Snapshot retention and maintenance.** How long MotherDuck keeps
  snapshots, what expires them, and whether a client pays to store them.
  0078's week of history has no setting here until this is decided.
- **Commit races.** The spike saw none. Whether MotherDuck's compute can lose
  a race for a snapshot under a history load, and whether
  [0064](0064-retry-ducklake-commits-and-build-once-per-history-load.md)'s
  retry settings reach it, is for the live check.
- **The brand's own bucket.** MotherDuck can keep the data files in a bucket
  the brand owns, which restores open files and allows the brand's own
  compute. Small inserts then stay in MotherDuck's catalog until flushed. A
  later record decides it.

## Alternatives considered

- **Keep two warehouses.** Rejected: a brand without Snowflake must then run
  a lake.
- **A MotherDuck native database.** Rejected: a second storage format beside
  DuckLake, untested here, with no path to the brand's own bucket.
- **The brand's own bucket from the start.** Deferred: it needs a bucket and
  credentials from every client, which is the work this option removes.
- **Our own DuckDB as the compute.** Deferred: it needs the brand's bucket,
  and it is where MotherDuck's limit on concurrent DDL is untested.

## Addendum, 2026-12-19

- **Preview status.** MotherDuck itself is generally available. Its managed
  DuckLake was announced in public preview in April 2026, and no general
  availability announcement was found on this date. Check its status before
  a client's production data depends on it.
- **First build.** `client.yaml`, the loaders, the dbt profile and the
  Compose overlay now accept `motherduck`. The live check under Decision has
  not run, so nothing has loaded or built against a real MotherDuck database.
  A history trim is refused on MotherDuck until that check covers it.

## Addendum, 2026-12-19: live check

The owner ran a live check of the first build (commit `824cd92`) from an
operator workstation against a trial MotherDuck account, on a DuckLake
database on MotherDuck's storage. It used the toolkit's own code outside the
containers: `kit.runtime.target` with dlt's `motherduck` destination, and
`analytics-dbt` with the toolkit's profile.

| Check | Result |
| --- | --- |
| dlt merge loads, three sources at once, six overlapping rounds each | 19 of 19 passed; 25 s for the concurrent phase |
| Merge replaced rows instead of duplicating | 45,000 unique orders per source, as expected |
| A column added mid-history, nested rows and appends | Passed |
| `analytics-dbt build` beside the loads (view, table, incremental, tests) | 4 of 4 passed |
| Snapshots | 176 created |

So dlt's `motherduck` destination and dbt-duckdb work on a DuckLake-type
database, and loads and builds from separate processes commit together.

Still open from the Decision's acceptance list: a real source's load and
history load, the Compose stack with its run containers, and a read with a
read scaling token. The check's time travel read failed on its own query,
which put a subquery inside `AT`; time travel is untested. Snapshot retention
stays open.

