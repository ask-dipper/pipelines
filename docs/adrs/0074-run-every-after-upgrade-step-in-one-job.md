# 0074: Run every after-upgrade step in one job

Date: 2026-12-02

## Status

Accepted by the owner on 2026-12-02. Amends
[0066](0066-add-declared-raw-columns-after-an-upgrade.md) and
[0073](0073-migrate-breaking-raw-schema-changes-after-an-upgrade.md): it
replaces the job and the sensor each of them names. What each step does to
raw data is unchanged.

## Context

After an upgrade, a client's raw data can need two changes before dbt can read
it: legacy raw schemas renamed to their current names (0073), and declared
columns added to existing tables (0066). Each record gave its step its own job
and its own sensor: `raw_migrations_run` with `raw_migrations_after_upgrade`,
and `raw_columns_add` with `raw_columns_after_upgrade`.

The two steps have an order. Columns must go on the tables the migration
moved, so the migration runs first. With two jobs, nothing in Dagster holds
that order, so the columns sensor enforced it by reading the migrations job's
runs: it waited while a migration run was active for a source, and it mixed
the latest successful migration run's tag into its own fingerprint so that a
finished migration asked for a fresh column check. The column step also
checked for a pending migration again before it ran. The ordering rule lived
in one job's knowledge of the other's tags and run history, and a third
after-upgrade step would have needed the same wiring against both.

Nothing outside ingestion starts either job or reads either sensor. Dipper
names none of them, and neither job is startable.

## Decision

- **One job brings a source's raw data up to a release.** `raw_upgrade`,
  given a source, runs that source's after-upgrade steps in one run and in a
  fixed order: migrate its legacy raw schemas, then add its declared columns.
  A source that declares only one of the two gets that one. The order is the
  order of the calls in the job's one op.
- **One sensor starts it.** `raw_upgrade_after_release` ships running and
  ticks every 30 seconds. It records, per enabled source, one fingerprint of
  the renames and the columns the source declares, once a run for that
  fingerprint succeeded. A failed run is asked for again, up to three runs per
  fingerprint. Each tick still publishes the pending-migration status file
  from 0073.
- **The run keeps both jobs' guards.** It carries the source's
  exclusive-resource tag (amended 2026-12-06: a run started without it takes
  it, by the rule in [0061](0061-delete-data-through-named-jobs.md), and
  refuses while a run of the source is queued or running), never retries, runs in the
  work lane, is not startable, and asks for no dbt build. A run the sensor
  asked for is refused when the source's fingerprint has changed since, so a
  success is never recorded for steps the run did not do. A migration conflict
  fails the run before any column is added. Job and sensor register while
  `client.yaml` turns on a source that declares a rename or its columns.
- **A new after-upgrade step joins this job.** It becomes another call in the
  op, at its place in the order, and another part of the fingerprint. It gets
  no job or sensor of its own.

## Consequences

- A person sees one job and one sensor after an upgrade, and one run per
  source that shows what was migrated and what was added.
- The order of the steps is code in one function. No sensor reads another
  job's runs or tags.
- A failed migration and a failed column change share the three runs a
  fingerprint gets. Before, each had its own three.
- The first start after this change asks for one `raw_upgrade` run per source
  with something to upgrade, because the new sensor starts with an empty
  cursor. On a stack that is already up to date, that run changes nothing.
- The names `raw_columns_add`, `raw_columns_after_upgrade`,
  `raw_migrations_run` and `raw_migrations_after_upgrade` are gone, with no
  alias. The first two shipped in 1.0.0.
- A step cannot run by hand without the steps before it. Each step does
  nothing when there is nothing for it to do, so this costs a no-op.

## Alternatives considered

- **Keep both jobs and build them from one ordered list of steps.** It keeps
  the names, and puts the waiting rule in one place. Rejected: the rule still
  works by reading run history across jobs, and the order still isn't visible
  in a run.
- **Keep both jobs and order them with a run-status sensor.** Rejected for the
  same reason, with one more sensor.
