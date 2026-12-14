# 0044: Build a client's dbt project after its loads

Date: 2026-11-21

## Status

Amended by [0064](0064-retry-ducklake-commits-and-build-once-per-history-load.md),
which holds the build for a history load's runs until it ends, then builds
once, by [0079](0079-build-only-what-changed-since-the-last-build.md),
which leaves unchanged views in place after loads, by
[0080](0080-count-a-run-as-a-load-by-its-tag.md), which counts only runs
tagged as loads, by
[0086](0086-build-only-the-tables-a-load-affects.md), which builds only the
tables a load affects, and by
[0093](0093-check-only-affected-data-after-loads.md), which narrows data tests.
Accepted by the owner on 2026-11-21.
Amends the scheduling guidance in
[0037](0037-build-marts-in-place-in-the-serving-warehouse.md).

## Context

The toolkit loads sources and stages them, and each client adds its own models
on top in its own dbt project
([0030](0030-ship-a-toolkit-with-one-deployment-per-client.md),
[0039](0039-focus-the-toolkit-on-source-pipelines.md)). Until now no Dagster
job built that project. A load changed raw tables, and a client's marts and
whatever reads them, such as a Cube model, stayed at their last build until
someone ran dbt by hand.

[0037](0037-build-marts-in-place-in-the-serving-warehouse.md) asked for dbt
runs to be scheduled outside the hours when the client's team reads
dashboards. Since [0040](0040-schedule-sources-by-lane.md), the client already
chooses when each load runs. A second, separate dbt schedule would have to be
kept in step with those choices by hand, and a mart would lag its sources by
up to a whole dbt interval.

## Decision

A build follows the loads. The transformations code location has a
`dbt_build` job that runs `dbt build` on the client's project, the dbt root
project that installs the toolkit's, so one run builds the enabled staging,
the client's own models and every test.

A sensor starts it. It watches successful runs in the ingestion code location,
the only code that writes raw data, and asks for one build when any have
finished since it last looked. While a build it asked for is still waiting in
the queue, it asks for no other, so a burst of loads leads to one build. The
run queue already lets one run go at a time, so a build never overlaps a load.

`dbt.build_after_loads: true` in `client.yaml` starts the sensor. Without it
the sensor ships stopped, like every other schedule the toolkit adds, and the
job runs when started by hand.

## Consequences

- Marts are fresh shortly after each load, with no second schedule to keep in
  step. A client that wants builds outside reading hours chooses load cadences
  that run outside them.
- A client with frequent loads builds as often, which costs warehouse compute,
  most visibly on Snowflake. A load that read nothing new still counts.
- A failed build fails its run, so the Slack run failure alert reports it;
  models downstream of a failed test keep their previous version (0037).
- The sensor knows loads by their code location's name, `ingestion`, as
  `deploy/dagster/workspace.yaml` registers it. Renaming that location means
  changing the sensor.
- Nothing builds only the models a load touched. Every build is the whole
  project, which is simple and fine at a small brand's size; selecting by
  source is a later decision.
