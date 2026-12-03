# 0075: Rehearse, preview and settle raw upgrades

Date: 2026-12-02

## Status

Accepted by the owner on 2026-12-02. Amends
[0073](0073-migrate-breaking-raw-schema-changes-after-an-upgrade.md) and
[0074](0074-run-every-after-upgrade-step-in-one-job.md): `raw_upgrade` becomes
startable, gains a preview and can settle a conflict that 0073 only refuses.

## Context

Release 2.0.0 renamed every source's raw schema and shipped no migration. A
client that upgraded and loaded wrote new rows under the new names while its
history stayed under the old ones. Release 2.1.0 added the migration (0073),
which refuses a source with tables under both names, so that client could not
finish upgrading: its loads and every dbt build stopped, and the only way out
was to go back to 2.0.0.

Three gaps let that happen:

- No check upgraded a stack. Every check started an empty stack on the
  candidate, so a release that left loaded data behind passed all of them.
- Nothing tied a raw schema's name to a declared migration. The raw schema
  snapshots (0066) hold columns, not schema names.
- A client had no way to see what an upgrade would do before running it, and
  no way to settle a conflict afterwards short of editing the warehouse by
  hand.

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
  this one that changes `VERSION`; `--from REV` names another. `ci verify`
  runs it, and so does a release before it merges.
- **A raw schema's name is a reviewed record.**
  `tests/fixtures/raw_schema_names.json` lists, for each source, the raw
  schema it writes and every schema an earlier release wrote. A test keeps the
  first equal to the code, keeps the earlier names when the file is
  regenerated, and fails unless each earlier name is a legacy schema the
  source declares. A rename without its migration fails the package check.
- **`raw_upgrade` previews.** With `mode: preview` the job changes no data and
  reports a plan in its run metadata: for each declared rename, whether a run
  would do nothing, migrate, resume, stop on a conflict or refuse, with the
  reason and each copy's rows by table, and the columns it would add.
  `python -m analytics_ingestion.upgrade_preview`, run in a newer release's
  ingestion image against a client's settings and warehouse, prints the same
  plan for every enabled source before that client runs the release, and
  exits 2 when any source's upgrade would stop.
- **`raw_upgrade` settles a conflict when told to.** With
  `on_conflict: keep_legacy` a run drops the source's current schema and
  migrates the legacy schema into its place, in one transaction, so a run
  that fails leaves both copies as they were. For a named connection whose
  legacy copy is its own DuckDB file, the run migrates a staged copy of the
  legacy file, and only a whole one takes the current file's place, in one
  step. Before either, the run deletes the source's coverage records and
  forgets its assets' materializations, as `source_drop` does (0061): both
  may claim days only the dropped copy held. The source's loads then refuse
  until a history load. The run logs how many rows it dropped, by table,
  and the days loaded into the current schema must be loaded again. Snowflake
  refuses the setting: its schema changes commit one by one, and nothing here
  tests a safe order for them. The default, `refuse`, is 0073's behavior. No setting keeps
  the current copy or merges the two: a merge would need each table's keys
  and write disposition, and the legacy copy is the one that holds history.
- **`raw_upgrade` is startable**, so a tool that starts jobs by the startable
  tag, such as Dipper, can offer the preview and the settlement. A run still
  needs the source's exclusive-resource tag. `contract.json` lists the job,
  its settings, its run metadata by mode and the plan's actions.

## Consequences

- A release that renames a raw schema without migrating it fails twice before
  it ships: in the package check, and in the rehearsal.
- The rehearsal covers one source, one warehouse and one hop. It does not
  cover Snowflake, a local DuckDB file per source, a source with named
  connections, a client's own pipes, or a client that skipped a release. For
  the sources it does not load, the record of names is the only guard.
- A migration that changes a column's values on purpose fails the rehearsal
  until the comparison leaves that column out.
  The conflict that started this record needed two hops; the preview and the
  settlement are what cover it.
- The rehearsal builds the previous release's three images where they don't
  exist, which adds their build time to each CI run of `ci verify`.
- A staging view the previous release built can name a legacy schema after
  the migration, until the candidate's first dbt build replaces it. The
  rehearsal counts staged rows only after that build.
- A settlement that fails has already forgotten the source's coverage and
  loaded days. That claims too little, never too much, and a retry needs it
  done first: after a migration no conflict is left to say it is needed.
- `keep_legacy` deletes loaded rows. It never runs unless a person asks for
  it by name, and the preview shows the rows at stake first.
- A preview opens the warehouse as any read does. On a DuckLake that nothing
  has loaded into, that creates the empty catalog.
- A conflict on Snowflake still has no way out from the job.
- A preview started outside Dagster can fail while a `raw_upgrade` run moves
  the tables it reads. The job's own preview holds the source's
  exclusive-resource tag and does not.
- Dipper needs matching work before a user can do either from the app or
  chat: show a preview before a pin changes, and offer the settlement.

## Alternatives considered

- **Keep the current copy, or merge both.** Rejected for now, as above. A
  client that wants the current copy can drop the legacy schema's source data
  with `source_drop` only by losing both, so this stays a known gap.
- **Let a conflicted source block only its own loads and models.** It would
  have limited the damage. It reverses part of 0073's fail-fast rule and is
  left for its own decision.
- **Rehearse inside the package tests, with hand-built legacy schemas.** The
  migration tests already do. They test the migration that exists, and cannot
  fail for a release that forgot to write one.
