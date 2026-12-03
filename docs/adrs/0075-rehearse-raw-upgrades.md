# 0075: Rehearse raw upgrades

Date: 2026-12-02

## Status

Accepted by the owner on 2026-12-02. Adds checks for
[0073](0073-migrate-breaking-raw-schema-changes-after-an-upgrade.md) and
[0074](0074-run-every-after-upgrade-step-in-one-job.md); changes neither.
Amended on 2026-12-03: CI no longer rehearses on every `ci verify` run, to
save runner minutes; the decision below says when it does.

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
- **A source that still ends up under two names stops, and a drop clears
  it.** `raw_upgrade` refuses it and changes nothing (0073), and its loads
  wait. The way out is the one that exists: turn the source off, run
  `source_drop` (0061), turn it on and load its history again. A reload
  brings back only what the upstream still keeps (0061), so first save
  elsewhere any rows it no longer does. Nothing here keeps one copy over the
  other.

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
- A client with a source under two names loads that source's history again.
  On a local DuckDB file per source the drop removes both copies. On a
  shared warehouse it removes the current schema and leaves the legacy
  one. The sensor has by then used its attempts for what the source
  declares, so a person starts `raw_upgrade` for the source by hand, with
  its exclusive-resource tag, before the history load. That step has no
  startable job, which is a gap.

## Alternatives considered

- **Preview an upgrade, and settle a conflict by keeping the legacy copy.**
  Built and removed. Four reviews each found a way the settlement lost data:
  a copy dropped before its replacement was whole, coverage that still
  claimed the dropped rows, a scheduled load that skipped the reload. Each
  fix added state to get wrong. A drop and a reload do the same with code
  that already exists. The preview's main use was to show what a settlement
  would delete.
- **Rehearse inside the package tests, with hand-built legacy schemas.** The
  migration tests already do. They test the migration that exists, and cannot
  fail for a release that forgot to write one.
