# 0086: Build only the tables a load affects

Date: 2026-12-06

## Status

Accepted by the owner on 2026-12-06. Amends
[0079](0079-build-only-what-changed-since-the-last-build.md), which left
unchanged views in place and rejected selecting by the loaded sources, and
[0044](0044-build-a-clients-dbt-project-after-its-loads.md), whose build
after loads builds every table.

Amended by [0093](0093-check-only-affected-data-after-loads.md), which
uses the same load marks to select data tests.

## Context

A source can load every five minutes, and each load starts a `dbt_build`.
Since 0079 that build leaves unchanged views in place, but it still rebuilds
every table of the client's project, whichever source loaded. A load of ad
spend rebuilds every table of orders. On DuckLake each rebuild writes the
table's Parquet files again, and the lake keeps a week of them
([0078](0078-keep-a-week-of-ducklake-history.md)). With 10 million orders a
full build of a sample project wrote about 1.7 GB; at one build each five
minutes that is more disk than a small server has, for tables whose rows did
not change.

0079 rejected selecting by the loaded sources because "a build would need to
know which load changed what, and a client's marts read several sources".
Both now have an answer that needs no new bookkeeping in Dagster:

- dlt records each finished load of a raw dataset in that dataset's
  `_dlt_loads` table, after it has written all of the load's rows. The last
  load id and the number of loads there say whether the dataset has changed.
- dbt's manifest holds every model's sources, through any number of views
  and tables. A table that reads several sources is downstream of each.

## Decision

- **A build reads each source's load mark.** The `analytics_missing_raw_tables`
  operation, which already runs before each build, prints for each dbt source
  the last load id and the count of loads in the `_dlt_loads` of each raw
  dataset the source reads: one dataset, or one per enabled connection. The
  mark ends with the number of rows in the source's raw tables, all counted
  in one query. A load records itself in `_dlt_loads` and may delete rows
  afterwards, as when it prunes the records its source no longer lists; a
  build that read the mark in between would otherwise leave those rows in
  its tables after the load ends. A
  source with a dataset that has no `_dlt_loads`, as one dlt does not write,
  has no mark. The operation also prints the project's tables that are in the
  warehouse.
- **A successful build keeps the marks it read**, and the date in the
  client's reporting time zone when it read them, beside the manifest 0079
  keeps. Both are read before the build. So a load that lands during a build
  changes the mark and the next build builds its tables again, and a build
  that ends after midnight is still the earlier day's.
- **A build the sensor starts leaves a table in place** when the table is in
  the warehouse, the kept build built it, and nothing upstream of it can have
  changed: every source upstream of it, through dbt's graph, has a mark equal
  to the kept one. A source with no mark now, or none kept, counts as
  changed. A table or incremental model is left; a materialized view or a
  custom materialization is built. The rest of 0079 holds: a table that
  changed since the kept build or reads a node that did (`state:modified+`)
  builds, as does one whose `ref` or `source` resolves to another node, with
  every table downstream of it, and a change of settings or of any macro
  builds everything.
- **What a load mark cannot see is built every time**, with every table
  downstream of it: a model whose SQL queries the warehouse as it renders
  (`run_query`, `statement`, or a macro that calls one) or unions a source's
  connections, a model, seed or snapshot with a hook besides the toolkit's
  own, a model with a materialization that is not dbt's, and a seed
  over 1 MiB, which dbt compares by its path alone. dbt parses a model
  without running its `{% if execute %}` branches, so it lists no macro
  called there: a model whose SQL names `execute`, `run_query`, `statement`
  or `adapter` counts as querying the warehouse.
- **Only the sensor's builds are narrowed.** The sensor's run tag,
  `analytics/after-loads`, marks them. A build a person or Dipper starts, a
  build of a `ref`, and the build after a history trim
  ([0065](0065-trim-history-through-reviewed-named-jobs.md)), which removes
  raw rows without a dlt load, build every table as before. Starting
  `dbt_build` by hand is the way to force a full rebuild.
- **The first build of each day builds every table.** A sensor's build whose
  kept build is from an earlier date in the reporting time zone leaves no
  table in place. This refreshes tables whose rows depend on the date, such
  as days since the last order, and limits what a mistake in this rule can
  leave stale to one day.
- **Every data test still runs**, as for a view left in place. A unit test
  runs only with its model, so a narrowed build selects none by type; dbt
  selects each with the model it tests. A table whose unit test is new or
  says something else than in the kept build is built, so the test runs.
- **Every warehouse.** A table holds its rows on DuckDB, DuckLake and
  Snowflake alike. Views are still left in place only on DuckDB and DuckLake.
- The step's `kept_tables` output metadata counts the tables left in place.

## Consequences

- A load rebuilds the tables downstream of its raw dataset and no others. On
  a DuckLake with 3 million orders and a second small source, a full build
  wrote 71.5 MB; the sensor's build after a load of the small source wrote
  under 0.01 MB and left the tables equal, row for row, to a full rebuild.
  Build time fell less, from 14 s to 12 s, because every data test still
  runs and that project's tables are simple.
- A table still rebuilds whole when its own source loads. A source that
  loads every five minutes rewrites its tables every five minutes. Building
  such tables incrementally is a separate decision.
- A table that reads raw data without `source()`, such as a file read by
  path or a relation named in SQL, has no source in dbt's graph. A sensor's
  build leaves it in place until its definition changes, the day changes, or
  a build is started by hand. The same holds for a table whose SQL calls
  `now()`: it is as of its last build.
- A model that reads the warehouse through a package's macro that uses the
  adapter, as `dbt_utils.star` reads a relation's columns, is not detected.
  It is left in place when the relation it reads is upstream of it, since
  those columns change only with a load or a change to the project.
- Raw rows updated in place outside dlt, as by hand in SQL, leave the mark as
  it was. The tables downstream stay as they are until the next load of that
  dataset, the next day, or a build started by hand.
- Each build counts the rows of every source's raw tables: one query, which
  DuckDB, DuckLake and Snowflake answer from what they keep about each table.
- A client with a source dlt does not write gets no narrowing for the tables
  downstream of it, nor does a source with connections for which one enabled
  connection has never loaded.
- A kept build from before this decision has no marks and no date, so the
  first sensor's build after an upgrade builds everything.
- Dipper needs no change: the builds it starts carry no `analytics/after-loads`
  tag.

## Alternatives considered

- **Have the sensor pass the jobs that loaded.** Rejected: the mapping from a
  job to raw datasets and dbt sources would be new bookkeeping, and a build
  that fails or is skipped would lose its loads. A mark kept with the build
  compares against what that build actually read.
- **Compare each raw table's row count or newest row alone.** Rejected: an
  update in place, which a merge load makes, changes neither a count nor, for
  some sources, a timestamp. The count is kept beside the load mark only for
  the rows a load deletes after dlt records it.
- **Have a load record that it has pruned.** Rejected: `_dlt_loads` is dlt's
  table, and a second log would be new state for every source to keep.
- **Narrow every build without a `ref`.** Rejected: a build after a history
  trim must rebuild though no load ran, and a person who starts a build
  expects all of it.
- **No daily full build.** Rejected for now: it is one build a day, and it
  bounds the cost of a table this rule wrongly leaves in place.
- **Skip the data tests of tables left in place.** Deferred: it would save
  most of a narrowed build's time, but a test can read several tables.
