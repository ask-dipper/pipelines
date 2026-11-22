# 0054: Run a check beside a load where the warehouse allows

Date: 2026-11-22

## Status

Superseded by
[0056](0056-run-loads-of-different-sources-together-where-the-warehouse-allows.md).
Accepted on 2026-11-22 by the owner, who chose it after a 20-second check of
a draft pipe waited behind an 18-minute week of history on a Snowflake client.
Clarifies the bounded run concurrency of
[0004](0004-launch-dagster-runs-in-isolated-containers.md).

## Context

The instance ran one run at a time on every target. The limit protects local
runs that share working DuckDB files, and it was applied to every warehouse.

On a client whose warehouse is Snowflake, nothing is shared between a check of
a draft and a load: `source_check` writes a scratch dataset `check_<name>`,
`dbt_check` builds in a scratch namespace of its own, and Snowflake takes
concurrent writers. A person waits on a check, and it is short. A load or a
backfill of history can run for many minutes, and a queued backfill holds the
queue for as long as it has partitions left.

Raising the limit alone would also let two loads, or a load and a dbt build,
run together. Nothing asked for that, and a build could then read a load that is
partway through.

## Decision

- **Every run queues in a lane,** the run tag `analytics/run-lane`. Loads,
  history, reconciliation, dbt builds and the docs job are in `work`. The two
  checks of drafts, `source_check` and `dbt_check`, are in `check`.
- **One run per lane.** The queue admits one run of each lane's value at a
  time, on every target, beside the existing limit of one run per
  `analytics/exclusive-resource` value.
- **Runs at once follow the warehouse.** `max_concurrent_runs` reads
  `ANALYTICS_MAX_CONCURRENT_RUNS`. Compose sets it to 1, and the Snowflake
  overlay sets it to 2. So a DuckDB or DuckLake target still runs one run at a
  time, and a Snowflake target runs one check beside one load or build.
- **A job with no lane is the diagnostic.** `scaffold_check` writes nothing
  and stays untagged. A test in each package fails when any other job has no
  lane, so a new job can't slip past the limit.

## Consequences

- On Snowflake a check starts at once unless another check is running. Two
  checks still take turns, so two checks of one pipe never write the same
  scratch dataset together.
- Loads and builds behave as before on every target: one at a time, in
  priority order.
- A Snowflake target runs two run containers at once, each within its own
  memory and CPU budget, so its host needs room for both.
- A new warehouse overlay decides its own number. It may raise it above 1
  only when a check and a load share no files there.
- Tools that explain the queue, such as Dipper, read both limits from
  Dagster's API and need no change when a target's number changes.

## Alternatives considered

- **Raise the limit to 2 with no lanes.** Rejected: two loads or a load and a
  build would overlap, and two long loads would still hold both places against
  a check.
- **Give checks a higher priority.** Rejected: priority chooses the next
  waiting run and never interrupts a running one, so the check still waits
  for the load to end.
- **A second Dagster instance for checks.** Rejected: twice the control plane
  for one short job.
