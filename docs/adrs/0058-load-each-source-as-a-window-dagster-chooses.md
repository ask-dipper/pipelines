# 0058: Load each source as a window Dagster chooses

Date: 2026-11-24

## Status

Accepted on 2026-11-24 by the owner. Loop Returns is the first source built
this way; the others move one pull request at a time.

## Context

Each source grew its own answer to "what do I read next": dlt cursors saved
in state, lookbacks, reread windows (`kit.window.Reread`), candidate
snapshots with checkpoints, reconciliation jobs and per-source schedule
kinds. Loop Returns alone carried about a thousand lines to resume, guard and
publish a full-history snapshot. Each answer is reasonable on its own, but
together they make every source a special case to read, test and operate,
and they duplicate what Dagster already does well: partitions, backfills,
retries and schedules.

dlt and Dagster overlap. Both can remember progress, both can retry, both
can pick a window. A source should use each for what it is best at.

## Decision

**dlt reads and writes; Dagster chooses which slice and when.** A source is
a pure function of a window.

- **The source interface is `read(env, start, end)`.** It returns dlt
  resources for exactly `[start, end)`, both bounds UTC. Each resource is one
  of two kinds:
  - **Windowed**: it declares the field it filters on, such as an order date,
    `updated_at` or an event time, and reads only rows whose field falls in
    the window. It merges on its primary key, or replaces the window when the
    source has no stable key. Reading a window twice is harmless.
  - **Snapshot**: it has no usable date, so it reads everything every time
    and replaces its table.
- **dlt owns the mechanics.** Prefer a verified connector or `rest_api`
  config (ADR 0017): pagination, auth, retries of a request, schema
  inference and evolution, normalization, and the write to DuckDB, DuckLake
  or Snowflake. Where the API cannot filter by the window, use dlt
  `incremental` only with an explicit `initial_value` and `end_value` taken
  from the window, never its saved state.
- **A source keeps no progress of its own.** No stored cursor, lookback,
  reconciliation, catch-up, checkpoint or backfill code in source modules.
- **Dagster owns the rest, once, in `kit.partitioned`.** One factory turns a
  windowed source into a daily-partitioned asset in the client's reporting
  time zone, from its `history_start` through today, with a startable job,
  retries, and a schedule at the `schedule.refresh` cadence. A scheduled run
  reads the current partition and the `rerun_days` before it, for late
  changes. Backfills are Dagster backfills. Snapshot sources stay
  unpartitioned assets on a schedule (`kit.dagster.manual_capture`).
- **Evidence stays generic.** The factory records rows per table and
  `dagster/row_count` on each materialization, and publishes source coverage
  (ADR 0041) only once every earlier partition has loaded, so a gap is never
  claimed as complete.

## Consequences

- A new source is mostly a `rest_api` config plus a few lines of Dagster
  wiring. Dagster's partition status becomes the one record of what has
  loaded; there is no dlt state to inspect or repair.
- dlt's "pick up where you left off" is gone. A first load is a Dagster
  backfill of the partitions a person wants.
- A windowed source cannot see a row deleted upstream. A source where
  deletions matter keeps a snapshot resource for that table, or a periodic
  rebuild of its partitions.
- Loop Returns moves first: it reads returns by `updated_at` and merges them,
  and its candidate snapshot, removal guard, evidence table, recovery trial
  and `restart_candidate` setting are removed. Its job is now
  `loop_returns_load`, with a `loop_returns_refresh_schedule`.
- The other sources keep their current loaders until each moves:
  GA4, Google Ads, Impact Radius and Roster next, then the rest, Shopify
  last. Shopify may keep extras such as bulk operations, but its orders still
  take `start` and `end` on `updated_at`. ADRs 0024 and 0043 stay in force for
  Shopify orders until then.

## Alternatives considered

- **Keep dlt cursors and let Dagster only schedule.** Rejected: progress then
  lives in two places, and backfills and late-data rereads stay per source.
- **Hourly partitions.** Rejected for now: daily partitions keep the
  partition count small, and a refresh of today reads up to the run's start.
  A source with heavy days can still split its own requests within a window.
