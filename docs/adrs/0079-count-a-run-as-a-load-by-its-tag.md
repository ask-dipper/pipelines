# 0079: Count a run as a load by its tag

Date: 2026-12-06

## Status

Proposed. Records the rule the build after loads has followed since
2026-12-05, for the owner to accept. Once accepted, it amends
[0044](0044-build-a-clients-dbt-project-after-its-loads.md), whose sensor
counted every successful run in the ingestion code location.

## Context

[0044](0044-build-a-clients-dbt-project-after-its-loads.md)'s sensor asks for a
`dbt_build` after any successful run in the ingestion code location, since that
location holds the only code that writes raw data. Later records named the
runs it must not count:
[0065](0065-trim-history-through-reviewed-named-jobs.md)'s history trim, whose
caller starts its own build, and
[0066](0066-add-declared-raw-columns-after-an-upgrade.md) and
[0074](0074-run-every-after-upgrade-step-in-one-job.md)'s upgrade job, whose
new columns stay empty until the next load.

The location holds more jobs that load nothing: `source_drop` and
`source_table_drop` delete data, `source_check` and `source_check_drop` write
and drop a check's own dataset, `raw_look` and `google_sheets_tabs` only read,
and the health check and lake maintenance change no raw rows. Each of them
started a build that read nothing new, and every new job of that kind needed
another named exception.

## Decision

A job says that it loads raw data. `kit.dagster.load_job`, which builds every
job that loads a source, one of its tables or a published pipe, tags it
`analytics/loads-raw: "true"` (`run_tags.LOADS_RAW`), and a history load's
runs, a backfill of that job, carry the tag too. The sensor counts a
successful run in the ingestion code location only when the run carries that
tag, or when it ran Dagster's implicit asset job. In ingestion that job only
materializes raw assets, as a backfill started from an asset does. No other
run asks for a build.

A test holds the two sets equal: the jobs that select raw assets are exactly
the jobs that carry the tag (`packages/ingestion/tests/test_source_contract.py`).

## Consequences

- Drops, checks, looks, trims, upgrades and maintenance start no build. A
  drop's effect on the client's models shows at the next build.
- The failure direction changes. Before, a new job started builds until
  someone excluded it; now a new job starts none until it carries the tag.
  The test catches a job that materializes raw assets without it. A job that
  writes raw tables without materializing assets, as the trim and the upgrade
  do, decides for itself, and its record says whether it builds.
- The tag is on every load job that Dagster's API lists. It is not part of
  `contract.json`.
- The sensor still knows the ingestion code location by name, as 0044 says.
