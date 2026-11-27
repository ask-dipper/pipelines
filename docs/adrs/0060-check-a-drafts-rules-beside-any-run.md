# 0060: Check a draft's rules beside any run

Date: 2026-11-27

## Status

Accepted on 2026-11-27 by the owner, after Dipper's agent spent full checks
finding a draft's missing owner and grain one at a time, and kept its own
partial copy of the model checks to avoid that. Amends
[0057](0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md)
and [0059](0059-run-ducklake-loads-together.md): their lanes and limits on
warehouse runs stay, and the number of runs at once is no longer an
environment value.

## Context

`dbt_check` parses a draft, runs the toolkit's model checks, then builds it
with every test. The model checks need only `dbt parse`, which opens no
warehouse, but they ran as part of a check that queues with every other run.
On a DuckDB target the instance ran one run at a time, so a draft's rules
waited behind any load, sometimes for an hour, and a tool that writes models
for a person could not tell them in seconds what the draft broke.

Dagster's run limits are static numbers in the instance file. Only
`max_concurrent_runs` read an environment value, so one file could not say
"one warehouse run on DuckDB, four elsewhere, and always a place for a rules
check".

## Decision

- **A rules check is its own job, `dbt_rules`, in its own lane.** It takes
  `dbt_check`'s settings and runs its first two steps, `dbt parse` and the
  model checks, then stops. It reports `step` and `problems` as `dbt_check`
  does. It queues in the `rules` lane, which takes one place.
- **Runs that open the warehouse say so.** Every job in the `work` and
  `check` lanes carries `analytics/uses-warehouse: true`. `dbt_rules` and the
  diagnostic `scaffold_check` do not.
- **Each kind of warehouse has its own instance file.**
  `deploy/dagster/instances/duckdb/` runs two runs at once, of which one opens
  the warehouse; `instances/concurrent-writers/` (DuckLake and Snowflake) runs
  five, of which four open it. Compose sets `DAGSTER_HOME` to one of them, and
  the run launcher passes it to each run. The files differ only in those
  numbers, which the control plane's smoke check holds.
  `ANALYTICS_MAX_CONCURRENT_RUNS` is gone.

## Consequences

- A rules check of a draft starts at once unless another rules check is
  going, on every target, and finishes in the time `dbt parse` takes.
- A DuckDB target still has one run at a time in its warehouse file.
- A new warehouse overlay picks one of the two instances, or adds a third
  that differs from them only in its run limits.
- A job that opens the warehouse must queue in `work` or `check`; a test in
  each package checks the lane of every job.
- Tools that start a check, such as Dipper, start `dbt_rules` first when a
  draft is saved and spend `dbt_check` only on a draft that keeps the rules.

## Alternatives considered

- **A setting on `dbt_check` that skips the build.** Rejected: the lane is a
  job's tag, so the rules check would still queue behind warehouse runs.
- **A tag value that names the target's warehouse, set by each code
  location.** Rejected: job tags would then depend on the environment, and
  the code locations would repeat what Compose already decides.
- **A copy of the model checks in Dipper.** Rejected: it drifted from the
  toolkit's checks and missed the owner and grain of non-mart models.
