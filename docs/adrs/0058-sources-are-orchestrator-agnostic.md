# 0058: Sources are orchestrator-agnostic: a manifest and a window load

Date: 2026-11-24

## Status

Accepted on 2026-11-24 by the owner. Loop Returns is the first source built
this way; the others move one pull request at a time. Amended by
[0081](0081-give-each-google-sheets-tab-its-own-job.md): a source may declare
a job per table instead of its one job.

## Context

Each source grew its own answer to "what do I read next": dlt cursors saved
in state, lookbacks, reread windows (`kit.window.Reread`), candidate
snapshots with checkpoints, reconciliation jobs, per-source schedule kinds,
and Dagster jobs and settings written into the source itself. Loop Returns
alone carried about a thousand lines to resume, guard and publish a
full-history snapshot. Each answer is reasonable on its own, but together
they make every source a special case, and they tie the sources to the one
Dagster deployment in this repository.

The sources should be usable by anyone who runs them: Dipper's Dagster, a
different Dagster, or another scheduler entirely. That consumer decides
which tables to load, for which dates, in what chunks and when. dlt and
Dagster also overlap: both can remember progress, retry and pick a window.
Each should do what it is best at.

## Decision

**A source says what it can load and loads what it is asked for. It never
decides what or when.**

- **Manifest.** A source is a `kit.windowed.WindowedSource`. It lists its
  tables, and for each one its primary key and either the field its rows
  are filtered on (a *windowed* table, merged on its key) or none (a
  *snapshot* table, replaced in full). A table read through another names
  it as its `parent`. The earliest date to load is the consumer's choice,
  usually from client configuration, not the source's.
- **One entry point:** `load(source, env, (start, end), tables)`. It loads
  the tables asked for, all by default, for `[start, end)`, both bounds UTC,
  and returns the window, rows per table and dlt load ids. Reading a window
  twice is harmless. `env` selects the destination and settings files.
- **dlt owns the mechanics.** Prefer a verified connector or `rest_api`
  config (ADR 0017): pagination, auth, request retries, schema inference and
  evolution, normalization and the write to DuckDB, DuckLake or Snowflake.
  Table selection is dlt's `with_resources`. Where an API cannot filter by
  the window, use dlt `incremental` only with `initial_value` and
  `end_value` taken from the window, never its saved state.
- **A source keeps no progress of its own and imports no orchestrator.** No
  stored cursor, lookback, reconciliation, catch-up, checkpoint, backfill,
  job, schedule or partition code in a source module, and no client-specific
  code: client settings arrive as arguments. A test fails if a migrated
  source imports Dagster.
- **Dagster in this repository is a reference consumer.** It is built only
  on the manifest and `load`, in `kit.partitioned`, and exists to prove the
  sources against a real orchestrator. It makes one asset per table,
  `raw/<source>/<table>`, in one subsettable multi-asset; choosing tables is
  choosing assets in a run, a job or a backfill, so there is no table list
  in `client.yaml`. Partitions are daily in the client's reporting time
  zone; a run of a range of days reads them as one window; a scheduled run
  rereads the `rerun_days` before today for late changes; a failed window is
  retried in place. Other deployments may consume the sources differently.
- **Evidence stays generic.** The consumer records `dagster/row_count` on
  each table's materialization and publishes source coverage (ADR 0041) only
  when every table has every partition through the window's end, so a gap in
  time or in tables is never claimed as complete.

## Consequences

- A new source is a manifest plus a `rest_api` config, and one call to wire
  it into the reference consumer. Dagster's partition status is the record of
  what has loaded; there is no dlt state to inspect or repair.
- dlt's "pick up where you left off" is gone. A first load is a backfill of
  the partitions a person wants.
- A windowed table cannot see a row deleted upstream. A source where
  deletions matter keeps a snapshot table for it, or rebuilds its partitions
  periodically. The reference consumer runs each snapshot table as an
  unpartitioned asset in the source's one job, read in full by every run
  that includes it.
- The reference consumer lives in the ingestion package beside the sources.
  Moving it into a package of its own is mechanical once the boundary test
  covers every source.
- Loop Returns moves first: it reads returns by `updated_at` and merges
  them. Its candidate snapshot, removal guard, evidence table, recovery trial
  and `restart_candidate` setting are removed. Its asset is
  `raw/loop_returns/returns`, its job `loop_returns_load`, with a
  `loop_returns_refresh_schedule`.
- The other sources keep their current loaders until each moves, one pull
  request each: GA4, Google Ads, Impact Radius and Roster next, then the
  rest, Shopify last. ADRs 0024 and 0043 stay in force for Shopify orders
  until then.

## Implementation note (2026-12-01)

The migration described above includes Shopify orders now: `shopify.order_source`
provides the windowed source, and `defs/shopify_orders.py` registers the Dagster
consumer. This supersedes [0024](0024-load-shopify-orders-with-dlt-incremental-merge.md)
and [0043](0043-let-an-orders-lookback-compare-before-it-reads.md).

## Alternatives considered

- **Keep dlt cursors and let Dagster only schedule.** Rejected: progress then
  lives in two places, and backfills and late-data rereads stay per source.
- **A `tables:` list in `client.yaml`.** Rejected: it duplicates asset
  selection and puts a consumer's choice into the source's configuration.
- **One asset per source.** Rejected: a consumer could not load, backfill or
  see the status of one table on its own.
- **Hourly partitions.** Rejected for now: daily partitions keep the
  partition count small, and a refresh of today reads up to the run's start.
