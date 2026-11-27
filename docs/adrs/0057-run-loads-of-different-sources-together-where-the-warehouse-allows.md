# 0057: Run loads of different sources together where the warehouse allows

Date: 2026-11-22

## Status

Amended by [0059](0059-run-ducklake-loads-together.md), which gives a DuckLake
target four runs at once too, and by
[0060](0060-check-a-drafts-rules-beside-any-run.md), which adds a rules lane
and gives each kind of warehouse its own instance file.
Accepted on 2026-11-22 by the owner, after an hourly load of one source waited
behind a five-minute load of another on a Snowflake client. Supersedes
[0054](0054-run-a-check-beside-a-load-where-the-warehouse-allows.md), whose
lanes stay and whose limit of one run per lane goes.

## Context

[0054](0054-run-a-check-beside-a-load-where-the-warehouse-allows.md) gave a
Snowflake target two runs at once, one per lane, so a check of a draft ran
beside a load. Loads, history, builds and docs still took turns in the `work`
lane on every target.

That limit protects runs that share working DuckDB files. On Snowflake nothing
is shared between the loads of two sources: each writes its own dataset, and
Snowflake takes concurrent writers. With a source refreshing every five
minutes and a build after each load, any other load found the lane taken and
waited, for no reason a person could see.

What must still never overlap is narrower: two runs that write one dataset,
which the `analytics/exclusive-resource` tag already keeps apart, and two runs
that write the dbt project's models or pages.

## Decision

- **Runs at once follow the warehouse.** `max_concurrent_runs` reads
  `ANALYTICS_MAX_CONCURRENT_RUNS`. Compose sets it to 1, and the Snowflake
  overlay sets it to 4. A DuckDB or DuckLake target still runs one run at a
  time.
- **The lanes stay, to leave room for a check.** Runs in the `work` lane take
  at most three places and runs in the `check` lane take one. So three long
  loads never hold every place against a short check, and two checks still
  take turns.
- **What a run writes keeps it apart, not its lane.** Every load, history and
  reconciliation job carries `analytics/exclusive-resource` with its dataset,
  as before. `dbt_build` and `dbt_docs` now carry it too, with the value
  `dbt_project`, so two builds, or a build and the docs job, never overlap.
- **A build may run beside a load.** The build after a load reads that load's
  finished tables. A load of another source that is partway through may be
  read as it stood when the build reached it: each table is whole, because a
  load replaces or merges a table in one transaction, and the build that follows
  that load catches up.

## Consequences

- On Snowflake a load starts at once unless a run of the same dataset is going
  or three work runs already are. A build starts at once unless a build or the
  docs job is going.
- A mart that joins two sources can be one load behind for one of them until
  the next build. Before, it was never behind for a load that had started.
- A Snowflake target runs up to four run containers at once, each within its
  own memory and CPU budget, so its host needs room for four.
- DuckDB and DuckLake targets behave as before: one run at a time.
- A new warehouse overlay decides its own number. It may raise it above 1
  only when runs of different datasets share no files there.
- Tools that explain the queue, such as Dipper, read the limits from Dagster's
  API and need no change.

## Alternatives considered

- **Keep one run per lane and add a lane per source.** Rejected: the
  exclusive-resource tag already says which runs write the same dataset, and a
  second tag saying it again could disagree with the first.
- **Remove the lanes.** Rejected: four long loads would then hold every place,
  and a check a person is waiting on would queue behind them again.
- **Keep a build out while any load runs.** Rejected: with a source loading
  every five minutes, a build would rarely find a gap, and the build after
  each load already brings the marts up to date.
