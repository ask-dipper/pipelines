# 0055: Look at a raw dataset through a job

Date: 2026-11-22

## Status

Accepted by the owner on 2026-11-22, who chose it for developers only.
Amended on 2026-12-06, when the owner chose to let it run on the local target.

## Context

Dipper knows which staging tables a source produces from `contract.json`
([0042](0042-ship-a-contract-with-each-release.md)) and which dataset each load
writes from its job's tag
([0053](0053-name-each-loads-dataset-on-its-job.md)). It could not say what a
load had actually written: asked whether a source's orders carry tags, it had
no way to look. A developer building staging or a mart on raw data needs the
tables and columns the warehouse holds and a few rows to see their shape.

Dipper holds no warehouse login and reads rows only through Cube, whose login
is read-only and is meant for marts. Giving Dipper a login of its own would be
a second way in to keep safe and would tie it to each warehouse's driver.
`source_check` already shows the pattern for the other direction: a job the
toolkit runs with its own credentials, whose report Dagster's API returns.

## Decision

The ingestion code location has one job, `raw_look`, marked safe to start by
hand.

- **Settings.** `dataset`, a name a load's `analytics/dataset` tag gives, and
  an optional `table`.
- **What it reads.** The warehouse's own `information_schema` for the
  dataset: each table with its columns and types, as the warehouse stores
  them, at most 300 tables, without dlt's bookkeeping tables. Named a table,
  it reads that one table's columns and up to 5 of its rows, with long text
  cut at 200 characters.
- **Only raw datasets.** It refuses a dataset that no load in the code
  location names, so it never reads staging, marts, coverage or a scratch
  dataset. Names are compared without letter case, as Snowflake stores an
  unquoted name in capitals.
- **It changes nothing.** No load, no state, no table written.
- **The report** is run metadata: `dataset`, and `tables`, each with `name`,
  `columns` and `sample`.
- **Its lane is `check`** ([0054](0054-run-a-check-beside-a-load-where-the-warehouse-allows.md)),
  so a look runs beside a load where the warehouse allows, and stops after 5
  minutes.
- **On the local target, the source's own file.** There each source loads a
  DuckDB file of its own, and a dataset `raw_<target>` lives in
  `<target>.duckdb` under its state folder. The look opens that file
  read-only, so it writes nothing there and makes no file before the first
  load. DuckDB lets no other process open a file while a load writes it, so
  a local look fails until that load ends. *(Amended 2026-12-06: it ran only
  against a warehouse, and a person opened the file directly. A tool on the
  local target could not look at all.)*
- **Who sees rows is the tool's decision.** Sample rows are raw source rows
  and may hold personal data. The job reports them as they are; the tool that
  started it decides who may start a look and who sees values.
- The job's name, settings and limits are in `contract.json` under `raw_look`.

## Consequences

- A tool can show what a load wrote with no warehouse login of its own.
- Anyone who can start a job in Dagster can read 5 rows of any raw table.
  Dagster's API was already trusted with starting loads; it now also returns
  raw values, so access to it matters more.
- A look queues like any run. On a target that runs one run at a time it
  waits behind a load.
- Column types are the warehouse's, not dlt's, so they differ by warehouse.
