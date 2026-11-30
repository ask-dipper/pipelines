# 0059: Run DuckLake loads together

Date: 2026-11-25

## Status

Amended by [0060](0060-check-a-drafts-rules-beside-any-run.md), which sets
the runs at once in a per-warehouse instance file instead of
`ANALYTICS_MAX_CONCURRENT_RUNS`, and by
[0064](0064-retry-ducklake-commits-and-build-once-per-history-load.md), which
has every DuckLake writer retry a commit that lost the race for the next
snapshot for up to about 4.4 minutes.
Accepted on 2026-11-25 by the owner, after every source of a DuckLake client
queued behind one another for one day's loads. Amends
[0057](0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md),
which kept a DuckLake target at one run at a time.

## Context

[0057](0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md)
gave four runs at once to a warehouse that takes concurrent writers, and only
where runs of different datasets share no files. It grouped DuckLake with
DuckDB, whose runs share one working file.

A DuckLake shares no file between runs. Its catalog is a Postgres database,
which takes concurrent transactions, and each table's data is its own Parquet
files. Loaders and dbt open the lake from an in-memory DuckDB connection, and
each run keeps its dlt working files under its own pipeline. Coverage records
are already appends, because DuckLake refuses concurrent updates of one table.

## Decision

- **A DuckLake target runs four runs at once, as Snowflake does.** The DuckLake
  overlay sets `ANALYTICS_MAX_CONCURRENT_RUNS` to 4.
- The lanes and the `analytics/exclusive-resource` tag stay as 0057 describes:
  three work runs, one check, one writer per dataset, and one dbt build or docs
  run at a time.

## Consequences

- On DuckLake a load starts at once unless a run of the same dataset is going
  or three work runs already are.
- Two writers that update one DuckLake table at once conflict at commit, and
  one fails. The exclusive-resource tag keeps writers of one dataset apart.
- A DuckLake target runs up to four run containers at once, so its host needs
  room for four.
- A DuckDB target still runs one run at a time.
