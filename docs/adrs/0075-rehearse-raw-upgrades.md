# 0075: Rehearse raw upgrades

Date: 2026-12-02

## Status

Accepted by the owner on 2026-12-02. Adds checks for
[0073](0073-migrate-breaking-raw-schema-changes-after-an-upgrade.md) and
[0074](0074-run-every-after-upgrade-step-in-one-job.md); changes neither.
Amended on 2026-12-03: CI no longer rehearses on every `ci verify` run, to
save runner minutes; the decision below says when it does. Also amended
that day: a drop does not clear a source under two names when client models
read its staging, which the first client to need it showed. The decision
and consequences below say what does. A load now also refuses to write
beside a schema its source loaded into before, so that state cannot form
again.

## Context

Release 2.0.0 renamed every source's raw schema and shipped no migration. A
client that upgraded and loaded wrote new rows under the new names while its
history stayed under the old ones. Release 2.1.0 added the migration (0073),
which refuses a source with tables under both names, so that client could not
finish upgrading: its loads and every dbt build stopped, and the only way out
was to go back to 2.0.0.

Two gaps let that happen:

- No check upgraded a stack. Every check started an empty stack on the
  candidate, so a release that left loaded data behind passed all of them.
- Nothing tied a raw schema's name to a declared migration. The raw schema
  snapshots (0066) hold columns, not schema names.

## Decision

- **A check rehearses the upgrade.** `scripts/platform <local|ci> upgrade`
  starts a stack on the previous release's images, loads made-up Shopify
  orders through that release's own job into a local DuckLake, then restarts
  the same volumes on the candidate's images. It passes when `raw_upgrade`
  finishes without help, every raw table loaded before the upgrade is under
  the source's current raw schema with the same columns and values, a load
  and a dbt build succeed, and no run failed. It first compares the record of
  raw schema names with the previous release's, and fails when a name is
  gone. The previous release is the last commit on main's own line before
  this one that changes `VERSION`; `--from REV` names another. CI runs it on
  main each night, and a release runs it before it merges. `ci verify` runs
  it for a change to what the rehearsal runs or to the upgrade code, which
  the change router lists (`UPGRADE_PATHS` in `scripts/ci_docs.py`), and for
  a run without a base.
- **A raw schema's name is a reviewed record.**
  `tests/fixtures/raw_schema_names.json` lists, for each source, the raw
  schema it writes and every schema an earlier release wrote. A test keeps the
  first equal to the code, keeps the earlier names when the file is
  regenerated, and fails unless each earlier name is a legacy schema the
  source declares. A rename without its migration fails the package check.
- **A load refuses to write beside the schema a source loaded into
  before.** Each load records its source and raw schema in
  `pipelines.raw_schema_records`, in the warehouse, before it writes. A
  load fails and writes nothing while a schema recorded for its source
  exists under another name. A missed rename then stops at a client's first
  load, while going back a release still loses nothing, and the two-name
  state below cannot form. `raw_upgrade` records the schema it moved a
  source to, so the guard holds before the next load, and `source_drop`
  deletes the source's records, so a dropped source is not held to a name
  something else may take. The guard does not see: a source on its own
  local DuckDB file whose file a release renames, since the records stay in
  the old file; loads made before the release that added it; or, on
  Snowflake, a schema the loading role cannot see.
- **A source that still ends up under two names stops, and no job settles
  it.** `raw_upgrade` refuses it and changes nothing (0073), and its loads
  wait. `source_drop` (0061) clears it only when no client model reads the
  source's staging: a source must be off to be dropped, and turning it off
  disables staging those models need, so the project stops compiling and
  the drop refuses (0072). Otherwise a person with warehouse access drops
  the current raw schema and dlt's `<raw schema>_staging` beside it (never
  a dbt staging schema, which other sources share), starts `raw_upgrade`
  for the source by hand, and loads again the days the current schema held.
  This was done once, on a shared warehouse; it is untested where the two
  copies are separate local DuckDB files.
  That keeps the legacy copy and its history. Rows only the current
  schema holds, which the upstream no longer keeps, are lost unless saved
  first, and coverage claims the dropped days until the reload finishes.

## Consequences

- A release that renames a raw schema without migrating it fails twice before
  it ships: in the package check, and in the rehearsal.
- The rehearsal covers one source, one warehouse and one hop. It does not
  cover Snowflake, a local DuckDB file per source, a source with named
  connections, a client's own pipes, or a client that skipped a release. For
  the sources it does not load, the record of names is the only guard.
- A migration that changes a column's values on purpose fails the rehearsal
  until the comparison leaves that column out.
- The rehearsal builds the previous release's three images where they don't
  exist, which adds their build time to each run of it.
- A change outside the router's list that breaks an upgrade is found by the
  next night's run, up to a day after it merges, and before any release.
- A staging view the previous release built can name a legacy schema after
  the migration, until the candidate's first dbt build replaces it. The
  rehearsal counts staged rows only after that build.
- A client with a source under two names, and models that read it, has no
  job to settle it: someone runs SQL in its warehouse, which nothing checks
  and no consumer can offer. That is a gap. The sensor has by then used its
  attempts for what the source declares, so the same person starts
  `raw_upgrade` for the source by hand, with its exclusive-resource tag.
  The one client in this state was settled this way on 2026-12-03.
- Where `source_drop` does apply, it removes both copies only when they
  share one local DuckDB file. On a shared warehouse, or where the legacy
  copy is another local file, the legacy copy stays: turn the source on and
  start `raw_upgrade` for it before loading. A reload brings back only what
  the upstream still keeps (0061).

## Alternatives considered

- **Preview an upgrade, and settle a conflict by keeping the legacy copy.**
  Built and removed. Four reviews each found a way the settlement lost data:
  a copy dropped before its replacement was whole, coverage that still
  claimed the dropped rows, a scheduled load that skipped the reload. Each
  fix added state to get wrong. A drop and a reload looked to do the same
  with code that already exists; the amendment above says where they don't.
  The preview's main use was to show what a settlement would delete.
- **Rehearse inside the package tests, with hand-built legacy schemas.** The
  migration tests already do. They test the migration that exists, and cannot
  fail for a release that forgot to write one.
