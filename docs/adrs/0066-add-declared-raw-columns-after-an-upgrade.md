# 0066: Add declared raw columns after an upgrade

Date: 2026-11-30

## Status

Accepted by the owner on 2026-11-30, after a client's dbt builds failed
between an upgrade and its next Shopify Orders load. Extends
[0036](0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md).

Amended by [0074](0074-run-every-after-upgrade-step-in-one-job.md): one job,
`raw_upgrade`, and one sensor, `raw_upgrade_after_release`, replace the job and
sensor named below.

## Context

A release can declare a new raw column, such as Shopify Orders'
`retail_location_id`, and a staging model of the same release can read it.
dlt adds a column to a raw table only when a load next writes that table.
After an upgrade under
[0036](0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md),
every dbt build until that load fails on the missing column. A history load
or a seldom-scheduled source can leave that gap open for days.

Most sources declare their columns, so the toolkit knows them without
reading the source. A few, such as GA4 and a client's SQL connections,
infer theirs from the data each load reads.

Sources that keep only their declared columns freeze them in dlt's schema
contract. Their next load refused a newly declared column too, so a release
that added one broke the source's loads until its schema was reset.

## Decision

- **One registry of declared columns.** `analytics_ingestion.declared_columns`
  maps each client.yaml source that declares its columns to its tables and
  dlt column hints. Every other source is in its `INFERRED` set; a test fails
  when a source is in neither. The raw schema snapshots are built from it.
- **A job adds what is missing.** `raw_columns_add`, given a source, adds to
  each of its existing raw tables the declared columns the table lacks,
  one `ALTER TABLE ... ADD COLUMN` per column, typed by dlt's type mapper
  for the destination, so types match what a load would create. Each column is added nullable, as rows already in the
  table have no value for it. It creates no table or dataset, changes or
  drops no column, loads no rows and writes nothing to dlt's schema history.
  It refuses a source client.yaml doesn't turn on, a source that infers its
  columns, and a run without that source's exclusive-resource tag, so it
  never runs beside the source's load.
- **A sensor runs it after an upgrade.** `raw_columns_after_upgrade` ships
  running and ticks every 30 seconds. It records, per enabled source, a
  fingerprint of the declared tables, columns and types once a run for that
  fingerprint succeeded. It asks for a run when a source's fingerprint
  differs from the recorded one: after an upgrade that changes it, when a
  source is turned on, and on a stack's first start. A failed run is asked
  for again, up to three runs per fingerprint. Job and sensor register while
  client.yaml turns on a source that declares its columns.
- **A run of the job asks for no dbt build.** The build after loads
  ([0044](0044-build-a-clients-dbt-project-after-its-loads.md)) ignores it,
  as it ignores the code location's health check: the columns it adds are
  empty until the next load.
- **A load takes in newly declared columns.** Before a windowed load runs,
  `kit.windowed.load` puts each table's declared columns, and those of its
  nested tables, in the schema dlt checks the contract against. A column the
  release declares then loads into a frozen table, and an undeclared one
  still fails the load.

## Consequences

- dbt builds work again shortly after an upgrade starts, before any load.
  Until the sensor's run ends, which can take longer than 30 seconds when
  other work is queued, a build can still fail once.
- An added column holds nulls for existing rows until a load fills them.
  Models that read it see null for older data, as they would after the
  next load for rows it didn't reread.
- A source that infers its columns, a client's pipe, and a table no load
  has written get nothing; the first load creates them as before.
- `add_columns` uses only dlt's public interfaces. Its tests compare each
  added column's type with the type dlt gives a fresh table, so a dlt
  upgrade that changes types fails them.
- A failed `raw_columns_add` run shows in Dagster like any failed run. After
  three, the sensor stops asking until the declared columns change again or
  someone starts a run with the source's resource tag.

## Alternatives considered

- **Only the job, started by hand or by Dipper after an upgrade.**
  Rejected: every person running Pipelines alone would need to know to
  start it.
- **A step in the stack's start command.** Rejected: it runs before Dagster
  can serialize it with loads, and on a remote deployment nothing calls it.
- **Let staging models tolerate a missing column.** Rejected: each model
  would need its own check, and a typo would read as null instead of
  failing.
- **Reload the source after an upgrade.** Rejected: it can take hours and
  reaches the source's API, where adding columns needs neither.
