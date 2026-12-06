# 0071: List and drop a connection's tables one way

Date: 2026-12-01

## Status

Accepted by the owner on 2026-12-01, after a review found Google Sheets
tabs were handled apart from the tables of every other connection.
Replaces the list of tabs and the tab drop job of
[0068](0068-name-a-google-sheets-tab-by-its-id.md); the rest of 0068
stands. Adds one deletion to the named jobs of
[0061](0061-delete-data-through-named-jobs.md).

## Context

Three sources let a client choose which tables one connection loads.
BigQuery and Snowflake list them under `tables`, a mapping keyed by the raw
table's name. Google Sheets listed its tabs under `sheets`, a list whose
entries each carried a `table`.

The two shapes meant the same thing, and everything built on them was built
twice or once. A tab taken out of `client.yaml` could have its table
deleted by `google_sheets_tab_drop`; a BigQuery or Snowflake table taken
out could not be deleted at all, short of dropping the whole connection. A
tool that edits `client.yaml`, such as Dipper, needed one way to add a
table for two sources and another for the third.

Nothing about a tab is different in kind. It is one table of one
connection, with settings of its own: which spreadsheet, which tab, and
whether to keep a copy per day.

## Decision

- **Every connection that chooses its tables lists them under `tables`.**
  The key is the raw table's name; the value holds that table's settings.
  For Google Sheets those are `spreadsheet_id`, `tab_id` and
  `daily_snapshots`. `sheets` is no longer a setting.
- **One job deletes one table of any such connection.** `source_table_drop`
  is startable by hand and takes one name, `<source>.<connection>.<table>`.
  It works out the dataset itself and takes no SQL
  ([0061](0061-delete-data-through-named-jobs.md)). It deletes the table,
  the listing of its keys when it was windowed, what dlt remembers of them
  and their assets' materializations, so the name is free again.
  `google_sheets_tab_drop` is removed.
- **The job reads the connection's manifest, not the source's name.** It
  builds the connection as its load does and deletes only tables the
  manifest no longer lists. A key listing says in its dlt schema whose keys
  it lists, and goes with that table only. Any other table named
  `<table>_keys` stays, listed or not, until it is named itself.
- **It refuses** a source whose connections list no tables, a connection
  `client.yaml` doesn't list, a table the connection still lists, and a
  connection whose load is queued or running. `source_drop` still deletes a
  whole connection, and only once it is off.
- Amended 2026-12-06: the job has no fixed exclusive-resource tag. Each run
  takes its connection's, `<source>-<connection>`, by the rule in
  [0061](0061-delete-data-through-named-jobs.md), so drops of different
  connections run together and no load of the connection starts during one.

## Consequences

- Breaking: a client that lists Google Sheets tabs moves each from the
  `sheets` list to a `tables` entry under its table's name. A tool that
  started `google_sheets_tab_drop` starts `source_table_drop` with the
  source's name in front.
- A source that later lets a connection choose its tables lists them under
  `tables` and is added to the one place the drop job builds connections.
  That place becomes a field on the source's declaration when
  [0070](0070-declare-each-source-once-in-each-package.md) lands.
- A tool can tell which sources have tables to manage from `contract.json`
  alone: those whose block has `tables`.
- The drop needs the connection listed, which is how it finds the
  connection's pipeline. Once the connection is off, `source_drop` is the
  way.
- The drop checks `client.yaml` and the connection's runs, not who reads
  the table. A tool that starts it checks the client's models first.
- `google_sheets_tabs`, which lists a spreadsheet's tabs, is unchanged. No
  job yet lists what a BigQuery dataset or a Snowflake schema could load.
