# 0079: Build only what changed since the last build

Date: 2026-12-06

## Status

Accepted by the owner on 2026-12-06. Amends
[0037](0037-build-marts-in-place-in-the-serving-warehouse.md), whose builds
replace every model, and
[0044](0044-build-a-clients-dbt-project-after-its-loads.md), whose every build
is the whole project.

Amended by [0086](0086-build-only-the-tables-a-load-affects.md): a build the
sensor starts also leaves in place the tables no load affects, selecting by
the loaded sources, which this record rejected.
[0093](0093-check-only-affected-data-after-loads.md) narrows data tests
of views left in place on later automatic builds that day.

## Context

A client on a small server took 4 to 9 minutes for a `dbt_build` that took
under a minute on a laptop, and 7 to 11 minutes for a `dbt_check`. Three
costs repeated on every run, whatever had changed:

- **Each build re-created every view.** A build after loads replaced each of
  the client's 83 staging views though none had changed. On DuckLake each
  replacement is a catalog snapshot, so a busy client wrote about 20,000 a day.
  A view needs no re-creating to show new rows: DuckDB, and so DuckLake, reads
  a view's tables each time the view is read.
- **Each check built the whole project** into its scratch namespace, every
  staging view, mart and test, to try a draft that changed one model.
- **Each run parsed the project two or three times.** Every dbt command ran
  with `--no-partial-parse`, and the missing-tables step wrote to its own
  folder, so the build parsed again from nothing.

## Decision

- **A run parses once.** A run's dbt commands share one artifacts folder, and
  dbt's partial parsing lets the second and later commands reuse the first's
  parse. The run's environment, and so its settings, are the same for each.
  dbt does not reparse when only the command differs, and a model's
  configuration can read it (`flags.WHICH`), so the first command parses as
  `dbt build` would, without running hooks or opening the warehouse.
- **Keep the last successful build.** When `ANALYTICS_DBT_STATE_PATH` names a
  folder, a successful `dbt_build` keeps its manifest there, one folder per
  namespace, with the settings that rendered it: the client settings
  `analytics-dbt` generates, the warehouse and raw-file paths the profile and
  sources read, the dbt version, and a digest of the profile, of the `DBT_`
  variables, which can set any dbt flag, save those naming a run's folders,
  of the `dbt_project.yml` and
  `vars.yml` of the project, the toolkit and each package, whose `vars` dbt
  does not compare, and of every variable their files or the profile name in
  an `env_var`
  call, with its value, since a model can read one while it builds as well
  as while dbt parses. DBT_NAMESPACE is left out, since a check reads a build
  of another namespace; so a project where a file outside the toolkit reads
  it, or with a call whose name is not a whole literal, is never narrowed. The manifest kept is the one dbt parsed before
  the build, without the SQL it compiled, which can hold what a query
  returned. A build that a project's default selector chose is not kept, nor
  one that, as a dbt setting can make it, left out a relation it neither
  skipped for unloaded raw tables nor left in place. A run whose
  settings differ, or that finds no kept build, builds everything as before.
  A build forgets the kept build before it writes, so a build that fails
  midway leaves none, and the next build builds everything.
- **A build after loads leaves unchanged views in place.** A `dbt_build`
  without a `ref` compares the project with the kept build. A view that is in
  the warehouse, was built by that build, comes from the toolkit, and neither
  changed since nor reads a node that changed (dbt's `state:modified+`) is
  left out of the build; its
  data tests still run. Every other model builds as before. A view that
  unions a source's connections, through `union_connections` or a macro
  that calls it, is always re-created: its SQL lists the
  connections that had loaded when it was built. So is a view a unit test
  tests, since dbt runs a unit test only with its model, and every view of
  a client's own: its SQL may come from the warehouse, as with `run_query`.
  So is a toolkit view with a hook besides the toolkit's own, which mark
  themselves with `{# toolkit hook #}`: a client's hook runs on every build.
  A run after a change of any macro, which a model can call while it builds
  without dbt noting it, builds everything, and a narrowed build ignores
  `DBT_DEFER` (`--no-defer`), so it reads each kept view in its own
  namespace. Only DuckDB and DuckLake leave views in
  place; Snowflake fixes a `select *` view's columns when it creates it, so
  there every build re-creates them.
- **A build of a `ref` re-creates everything.** Publishing an approved commit
  rebuilds every model, view or not.
- **A check builds what its draft changes.** `dbt_check` compares the draft
  with the environment namespace's kept build and builds only the changed
  nodes, what depends on them, the model of each changed unit test, each
  node from one that unions a source's connections to a changed one, and the
  toolkit staging that build left out that has loaded since, each node whose
  `ref` or `source` now resolves to another node, or whose tags changed,
  neither of which dbt compares, with what depends on it and each node from one that unions a
  source's connections to those, and every function, since a check writes
  functions where the next one reads them, tests included. Each other node it
  reads comes from
  the kept build's relations in the environment's namespace, as dbt's
  `--defer --favor-state`, with `--defer-state` naming that manifest, reads
  them. A draft that changes nothing dbt builds
  but toolkit staging left out for unloaded raw tables,
  or a check with no kept build, builds everything as before. A check that a
  build of the environment's namespace overlapped, which DuckLake and
  Snowflake allow, may have read relations of two builds; it fails and asks
  for a rerun. A project that names a default selector, has a versioned model
  with an enforced contract, whose breaking change fails dbt's state
  comparison, has an `on-run-end` hook of its own, which can read every
  node's result, or has a seed over 1 MiB that dbt compares by its path
  alone, is never narrowed, nor is one whose profile reads a
  `DBT_ENV_SECRET_` variable, which is not kept, nor is a run whose environment or project flags make a
  warning fail, since a narrowed selector can match nothing, or filter
  resource types, which the listing of a draft's changes does not: dbt lets
  no option undo either. A narrowed run selects each selected model's tests
  (`--indirect-selection eager`) whatever the flags say, as a whole build
  does. The report's `deferred_to` names the namespace it read
  from. Every check drops its scratch namespace just before it builds, so
  none of an earlier check of its name is left there; a check that fails
  before then leaves the earlier one in place.

## Consequences

- A build after loads on DuckLake writes a catalog snapshot only for the
  tables and changed views it builds; a check of one model builds that model
  and its descendants.
- The kept build is a manifest without compiled SQL and a small JSON file,
  with no secret and no row. Losing it costs one full build.
- dbt's `state:modified` sees a changed file, macro, configuration or
  contract, but not the settings of the run; the kept settings stand in for
  those, so a new connection, time zone, warehouse path or value of a
  variable a model reads builds everything.
- A check reads the environment's own relations for nodes it does not build,
  as of the kept build: an upstream table holds no rows loaded since, and a
  relation replaced out of band since is read as it is. A build after loads
  likewise leaves such a replaced view in place. A check fails where a
  relation has been dropped since the kept build, as by `dbt_model_drop`;
  the next `dbt_build` keeps a build without it.
- A narrowed check fails on a missing client source only where it builds
  what reads it; the next `dbt_build` fails on it all the same.
- A scratch namespace no longer holds every model. Tools that query a check's
  tables, such as Dipper, find the draft's models and their descendants there
  and the rest in the environment's namespace.
- More threads would shorten a build too; whether DuckLake takes concurrent
  writes from one build is a separate decision.

## Alternatives considered

- **Select by the loaded sources.** Rejected: a build would need to know which
  load changed what, and a client's marts read several sources.
- **Compare compiled SQL.** Rejected: it needs a compile against the
  warehouse, which costs what it saves.
- **Leave views in place on Snowflake too.** Rejected: a view created with
  `select *` keeps the columns it had, so a new raw column would never appear.
