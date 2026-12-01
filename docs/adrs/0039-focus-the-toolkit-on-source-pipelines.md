# 0039: Focus the toolkit on source pipelines

Date: 2026-11-12

## Status

Accepted by the owner on 2026-11-12.
Deprecates [0014](0014-govern-metrics-with-cube-core.md) and
[0034](0034-serve-dashboards-with-metabase-through-cube.md) until a later
record brings a metrics or dashboard layer back.
Narrowed by [0049](0049-run-a-clients-own-pipes-from-its-repository.md): clients may bring their own pipes.

## Context

[0030](0030-ship-a-toolkit-with-one-deployment-per-client.md) made the
platform a toolkit that runs on one server per brand. The roadmap then aimed at
dashboards: marts, Cube metrics and Metabase, starting with one brand's sales
question.

The owner now wants the toolkit to be a set of reliable, configurable pipelines
for common direct-to-consumer (D2C) sources. Other projects use it as a client:
they pin a toolkit version, choose sources in `client.yaml` and add their own
models. What they build on top, including metrics and dashboards, is their
concern.

dbt holds only raw sources and staging models, so Cube serves one placeholder.
Keeping it costs a container, a package check and smoke steps on every run.

## Decision

The toolkit owns:

- Source extraction and loading with dlt, with state, recovery and offline
  fixtures.
- Staging models in dbt: renames, types, keys and provenance, tested on DuckDB
  and Snowflake.
- Orchestration, schedules and alerts with Dagster.
- Data quality checks on sources and staging models.
- Running on one server per brand, configured by `client.yaml`.

The toolkit does not own a metrics layer, dashboards or business-question
marts. Remove Cube now. Metabase is not built.

The toolkit sets no freshness targets. Each source runs on a schedule that a
client can change. A client adds freshness thresholds when a business relies on
the data. Pipelines should be efficient, but no freshness guarantee drives their
design. This narrows the freshness checks in
[0033](0033-check-data-quality-with-elementary.md) to clients that set
thresholds.

Keep the toolkit compatible with a metrics layer: staging models stay
documented, typed and classified for personal data, and a client can still
add its own marts.

## Consequences

- Work goes into source coverage and pipeline reliability, not into answering
  one brand's questions.
- Checks and local stacks get smaller and faster.
- A client that wants dashboards builds them itself, or waits for a later
  record that brings Cube back. Restoring Cube means restoring its package,
  service, checks and smoke steps.
- The delivery policy measures a source by whether its pipeline is reliable,
  not by a business answer.
