# 0081: Give each Google Sheets tab its own job

Date: 2026-12-06

## Status

Accepted. The owner chose on 2026-12-06 to record the per-tab jobs that
Google Sheets has had since 2026-12-02, instead of returning to one job per
connection. Amends [0058](0058-sources-are-orchestrator-agnostic.md),
[0067](0067-let-any-source-have-named-connections.md) and
[0069](0069-give-named-connections-to-connectors.md) for a source that
declares a job per table.

## Context

[0058](0058-sources-are-orchestrator-agnostic.md) gives the reference
consumer one job per source, and a person chooses tables by choosing assets
in a run. [0067](0067-let-any-source-have-named-connections.md) and
[0069](0069-give-named-connections-to-connectors.md) name a connection's job
`<source>_<connection>_load`, and every job template in `contract.json` had at
most the one placeholder `<connection>`.

A Google Sheets connection lists tabs from unrelated spreadsheets: a price
list that changes hourly beside a target sheet that changes once a quarter.
In one job, a tab whose spreadsheet was deleted failed the run for every other
tab, and every tab took the connection's cadence. Since 2026-12-02 each tab has
had its own job and schedule, with no record of the decision. The
`analytics/cadence-setting` tag of a tab's schedule also named the tab's
`schedule` when the tab had none and took its connection's, so a tool that
read or wrote that path found nothing or created an override.

## Decision

- **A source declaration may ask for a job per table** (`job_per_table` in
  `analytics_ingestion.registry.SourceDeclaration`), used by Google Sheets and
  BigQuery. Each of its connections has one load job per listed table,
  `<source>_<connection>_<table>_load`, and no job that loads the whole
  connection. Companion snapshots that prune a table (`Table.prunes`) travel
  with that table's job rather than getting a job of their own. A table loads,
  fails and retries alone. Windowed tables keep the full refresh, daily audit,
  and weekly audit schedule behavior of [0077](0077-pair-source-refreshes-with-described-audit-schedules.md),
  scoped to that table and its pruning snapshot. Every other source keeps
  0058's one job and 0067's `<source>_<connection>_load`.
- **`<table>` in a job template is a key of the connection's `tables`** in
  `client.yaml`, as `<connection>` is the connection's name. A consumer fills
  both. `client.yaml` refuses two tables whose `<connection>_<table>` is the
  same name, since that name names each job and schedule.
- **Each table has a refresh schedule, stopped at first.** A table with its own
  `schedule` runs on it, and its tags name
  `sources.<source>.<connection>.tables.<table>.schedule`. A table without one
  takes its connection's `schedule`, and its tags name
  `sources.<source>.<connection>.schedule`, the setting in force
  ([0046](0046-tag-the-schedules-client-yaml-times.md)). Several tables can
  share that tag; changing the setting changes each of them.

## Consequences

- Choosing a Google Sheets tab is choosing its job, not an asset in a shared
  job. Each job selects its one asset, so a run cannot load two tabs.
- A consumer that fills only `<connection>` finds no Google Sheets job. Dipper
  must resolve the two-placeholder template and start a schedule per tab.
- `packages/ingestion/tests/test_google_sheets.py` and
  `packages/ingestion/tests/test_cadence_tags.py` test both cadence tags, for a
  table with its own schedule and one that takes its connection's.
