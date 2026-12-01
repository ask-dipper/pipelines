# 0068: Name a Google Sheets tab by its ID

Date: 2026-12-01

## Status

Accepted by the owner on 2026-12-01. Changes the settings the Google Sheets
source took when it moved to
[0058](0058-sources-are-orchestrator-agnostic.md), within each named
connection of
[0067](0067-let-any-source-have-named-connections.md). Adds one deletion to
the named jobs of [0061](0061-delete-data-through-named-jobs.md).
[0071](0071-list-and-drop-a-connections-tables-one-way.md) replaces the
`sheets` list with `tables` and `google_sheets_tab_drop` with
`source_table_drop`.

## Context

`client.yaml` named each Google Sheets tab by its title. People rename tabs
often, and a renamed tab failed its load until someone edited `client.yaml`.
Google gives every tab a number that renaming and moving leave alone. It is
the number after `gid=` in the tab's URL.

Two things stood in the way of using it. Google's `values` endpoint, which
the source reads, takes a title and not an ID. And a person knows a tab by
its title, so a tool that lists a tab for them, such as Dipper, needs a way
to turn the title into the ID. That tool holds no Google key and must not:
the key stays in the settings file the loads read
([0047](0047-describe-each-settings-file-a-person-fills-in.md)).

Each load also replaced its table, so a client that wanted to see how a tab
changed from day to day had nothing to read.

A tab taken out of `client.yaml` left its table behind, and only dropping
the whole connection ([0061](0061-delete-data-through-named-jobs.md)) deleted it.
A table that stays also keeps its name: a tab listed again under that name
would mix its rows and columns with the old ones.

## Decision

- **`client.yaml` names a tab by `tab_id`.** The `tab` title is gone, and a
  block that still has it is refused with a message that names `tab_id`. One
  name for a tab can't disagree with another.
- **Each load looks the title up.** Before reading, the source asks each
  spreadsheet once for its tabs and reads each listed tab by the title it
  has now. When a listed tab is gone, the connection's run fails before any
  of its tabs load and names the spreadsheet and the ID. Loading the other tabs would leave the
  tables a model joins read at different times without saying so.
- **A job lists a spreadsheet's tabs.** `google_sheets_tabs` is startable by
  hand, takes a `connection`'s name and a `spreadsheet_id`, and reports each
  tab's ID and title as run metadata, as `raw_look` reports a dataset
  ([0055](0055-look-at-a-raw-dataset-through-a-job.md)). It reads with that
  connection's key, reads no cells and loads nothing. It is one job for
  every connection, defined before `client.yaml` lists any, because a
  connection's first tab's ID is needed to list the connection.
- **A tab can keep one copy per day.** `daily_snapshots: true` on a tab
  stamps each row with `_snapshot_date`, the day the run started in the
  reporting time zone, and merges on it: a later read the same day replaces
  that day's copy. Without it a load replaces the table, as before.
- **The load keeps no version of each row.** A sheet has no key the source
  can trust. A consumer that wants row versions takes a dbt snapshot of the
  tab's table and names the key there.

- **A job deletes one tab's table.** `google_sheets_tab_drop` is startable
  by hand and takes one name, `<connection>.<table>`. It works out the
  dataset itself and takes no SQL, as every deletion does
  ([0061](0061-delete-data-through-named-jobs.md)). It deletes the table, what
  dlt remembers of it and its asset's materializations, so the name is free
  again. It refuses a connection `client.yaml` doesn't list under
  `google_sheets`, a table a listed tab still loads into, and a connection
  whose load is queued or running. `source_drop` still deletes a whole
  connection, and only once it is off.

## Consequences

- Breaking: every listed tab needs its `tab` replaced with `tab_id` at the
  upgrade.
- Each load makes one more request per spreadsheet.
- A tab deleted and made again under the same title has a new ID, and its
  load fails until `client.yaml` names the new ID. That is deliberate: it is
  a different tab.
- A table is replaced or dated from its first load. The source does not
  check that `daily_snapshots` stayed as it was; a tool that edits
  `client.yaml` should list a changed tab under a new table, or drop the
  old table first.
- Daily copies are not trimmed. `source_history_trim`
  ([0065](0065-trim-history-through-reviewed-named-jobs.md)) does not cover
  them.
- A tab that is empty when read adds no copy for that day and leaves an
  earlier copy of the same day in place.
- The tab drop needs the connection listed, which is how it knows the name
  is a group of tabs. Once the connection is off, `source_drop` is the way.
- The tab drop checks `client.yaml` and the connection's runs, not who reads
  the table. A tool that starts it, such as Dipper, checks the client's
  models first.
- `contract.json` describes the lookup under `google_sheets_tabs` and lists
  the drop under `drop_jobs`.
