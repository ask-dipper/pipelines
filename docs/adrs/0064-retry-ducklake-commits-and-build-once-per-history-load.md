# 0064: Retry DuckLake commits and build once per history load

Date: 2026-11-29

## Status

Accepted by the owner on 2026-11-29, after a DuckLake client's dbt checks
failed twice in a row while a history load ran. Amends
[0044](0044-build-a-clients-dbt-project-after-its-loads.md), whose build
after loads now waits for a history load to end, and
[0059](0059-run-ducklake-loads-together.md), whose writers now retry a commit
that lost the race for the next snapshot.

## Context

[0059](0059-run-ducklake-loads-together.md) lets a DuckLake target run four
runs at once. Each commit to the lake takes the next snapshot number in the
Postgres catalog. When two writers commit at once, one gets a duplicate key
and DuckLake retries it. By default it tries 10 times, waiting 100 ms and
1.5 times longer each time, about 11 s in all, then fails the run with
"Exceeded the maximum retry count of 10".

A history load is a backfill whose runs each load up to seven days. On one
client, its runs finished every 30 to 60 s, and the build after loads
([0044](0044-build-a-clients-dbt-project-after-its-loads.md)) started a full
`dbt build` after each, so a build was almost always running. A build commits
about twice per model. With loads, builds and a check of a draft writing
together, the catalog took 50 to 145 commits a minute. The check's commit of a
large table, and the builds' commit of another, lost the race 10 times in a
row and failed, though nothing was wrong with the models.

## Decision

- **DuckLake writers retry longer.** The loaders (dlt) and the dbt profile's
  DuckLake target set `ducklake_max_retry_count` to 100,
  `ducklake_retry_wait_ms` to 100 and `ducklake_retry_backoff` to 1.05. A
  commit then retries for at most about 4.4 minutes, waiting at most about
  12.5 s at a time. Many short waits give more chances to find a gap than a
  few long ones. The values live in `kit/runtime.py` and `dbt/profiles.yml`,
  each naming the other.
- **A history load builds once, when it ends.** The `dbt_build_after_loads`
  sensor asks for no build for a load run whose backfill is still running
  (requested, canceling or failing). When the backfill ends, however it
  ended, and any of its load runs succeeded, the sensor asks for one build.
  Its run key holds the backfill and when it ended, so a history load
  resumed and ended again builds again. A load outside a history load builds
  as before, as does a run of a backfill that has already ended, such as one
  Dagster retried.

## Consequences

- The retries cover commits that lost the race for a snapshot. Two writers
  that change the same table still conflict, and one fails at once.
- A commit that keeps losing can hold a run up to about 4.4 minutes before it
  fails. Under heavy contention, a run can reach its max runtime first (1 h
  for most loads, longer for some, 3 h for dbt) and fail with a timeout
  instead of the retry error.
- During a history load, marts take in its days only when another load
  triggers a build, and all of them once it ends.
- The sensor finds ended backfills by when they were created, as Dagster
  allows, looking back 30 days. A history load that runs longer asks for no
  build when it ends; the next load's build reads its days.
- The sensor relies on Dagster's backfill daemon to mark a backfill ended,
  as starting a history load's runs already does.
- Snowflake and local DuckDB targets keep their settings. Their loads and
  builds see the one build per history load too.

## Alternatives considered

- **Raise only the retry count, as DuckLake's message suggests.** Rejected:
  at a backoff of 1.5, 100 retries would wait for hours.
- **Keep a check of a draft out while a build runs.** Rejected for now: it
  queues a person behind long builds and does not stop loads racing builds.
- **Build at most every few minutes during a history load.** Rejected: marts
  would fill in sooner, but each build still competes with the history load's
  commits.
