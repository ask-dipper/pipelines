# Google Sheets

`analytics_ingestion.google_sheets` is a snapshot source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)):
it loads whichever spreadsheet tabs it is given, each in full into its own
table. The code location registers it once for each connection that
`client.yaml` lists under `google_sheets`
([ADR 0067](../../../../docs/adrs/0067-let-any-source-have-named-connections.md)).
A connection is a named group of tabs with its own service account, dataset,
job and schedule. It suits reference data kept in a sheet, such as a product
catalog. It has no dbt models yet.

## What it loads

One table per tab, named by the tab's `table` in `client.yaml`, in the
connection's dataset, `raw_google_sheets_<connection>`. The tab's first row names the columns, in dlt's
snake_case (`Product Name` loads as `product_name`). Every cell loads as the
text the sheet displays, such as `$10.00` or `1/2/2026`, so a column's type
never changes with what someone types in it; staging casts. A column with a
blank header and a row with no values are left out, and a blank cell or an explicit API null stays
null, never the text `None`. Two headers that name the same column, such as `SKU` and `sku `, fail
the load.

Each load replaces the table, so it always holds the tab as last read, and
a tab emptied upstream empties its table.

### Daily snapshots

A tab with `daily_snapshots: true` keeps one copy per day instead. Each row
carries `_snapshot_date`, the day the read starts in the client's reporting
time zone, even when the requested window is historical. A later read on the same day replaces that day's copy and leaves
every earlier day as it was. So the table answers "what did the tab say on
this day", and a consumer filters to the latest `_snapshot_date` for the tab
as last read.

- A header that names a column `_snapshot_date` fails the load.
- A tab that is empty when read adds no copy, and a copy read earlier the
  same day stays, because there are no rows to replace it with.
- Copies are never trimmed; the table grows by one copy of the tab per day.
- Set `daily_snapshots` before the tab's first load and leave it as it is.
  Changing it on a table that has loaded mixes replaced and dated rows. To
  change it, list the tab again under a new `table`, or take the tab out,
  [delete its table](#deleting-a-tabs-table) and list it again.

A consumer that needs a version of each row instead, with the dates it was
true between, takes a dbt snapshot of a tab's table downstream.

## How it reads

`source.snapshot(name, tabs, time_zone)` is connection `name`'s source: a
manifest with one snapshot table per tab, and a dlt `rest_api` config with
one request per tab to the Sheets
[`values`](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets.values/get)
endpoint, `GET /v4/spreadsheets/<spreadsheet ID>/values/'<tab title>'`, with
`valueRenderOption=FORMATTED_VALUE`. A sheet has no time to filter by, so the
window `kit.windowed.load` takes is ignored. Any caller loads it with
`kit.windowed.load`, choosing tabs by table name; it imports no orchestrator
and keeps no dlt state of its own. dlt retries rate limits and server errors.

`client.yaml` names a tab by its ID, the number after `gid=` in the tab's
URL, which renaming or moving the tab leaves as it was
([ADR 0068](../../../../docs/adrs/0068-name-a-google-sheets-tab-by-its-id.md)).
The `values` endpoint takes only a title, so a load first asks the
spreadsheet of each tab it reads for its tabs, once per spreadsheet,
`GET /v4/spreadsheets/<spreadsheet ID>?fields=sheets.properties(sheetId,title)`,
and reads each tab by the title it has now. A run of one tab asks only that
tab's spreadsheet. When a spreadsheet no longer has a listed tab, or is not
shared with the service account, the load of that tab fails, naming the
spreadsheet and the tab's ID, and nothing in that load is written. Every
other tab's job still loads.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- One unpartitioned asset per tab, `raw/google_sheets/<connection>/<table>`.
- One startable job per tab, `google_sheets_<connection>_<table>_load`,
  serialized on the `google-sheets-<connection>` exclusive-resource tag. A
  failed read is retried twice. One connection's failure never fails another's
  job.
- A connection's `schedule` block (or a tab's own `tables.<table>.schedule`
  override) adds `google_sheets_<connection>_<table>_refresh_schedule`, stopped
  at first, reading that tab at its cadence, from `every_5_minutes`. It skips
  while a run of the job is active. Its `analytics/cadence-setting` and
  `analytics/time-setting` tags name the setting in force: the tab's own
  `schedule`, or the connection's when the tab has none (ADR 0081).
- In `contract.json`, `<table>` in the job name is a key of the connection's
  `tables`, as `<connection>` is the connection's name.
- Coverage (`google_sheets.<connection>` in `pipelines.coverage`) moves to
  the start of the oldest tab's last read once every tab has been read.

Another orchestrator can call the same `load`.

### Finding a tab's ID

`google_sheets_tabs` is startable by hand with a `connection`'s name and a
`spreadsheet_id`. It reports that spreadsheet's tabs as run metadata, `tabs`:
a list of `tab_id` and `title`. It reads with the connection's key,
`google_sheets_<connection>.json`. It reads no cells and loads nothing, runs
beside loads, and is defined whether or not `client.yaml` lists the
connection, so a connection's first tab can be found before it is on. It
fails when the settings file holds no working key or the spreadsheet is not
shared with the service account.

### Deleting a tab's table

A tab taken out of `client.yaml` stops loading, and its table stays in
`raw_google_sheets_<connection>` with the rows it last held. `source_table_drop` deletes
that one table, named `google_sheets.<connection>.<table>`, as it does a
table a BigQuery or Snowflake connection no longer lists: see
[client configuration](../client-configuration.md) and
[ADR 0071](../../../../docs/adrs/0071-list-and-drop-a-connections-tables-one-way.md).
A tab listed again under the same table then starts from nothing.

## Settings

In `client.yaml`, under `sources.google_sheets.<connection>`, one block per
connection:

```yaml
sources:
  google_sheets:
    catalog:
      schedule: {refresh: hourly}
      tables:
        product_catalog:
          spreadsheet_id: <the ID in the spreadsheet's URL>
          tab_id: 0
        stock:
          spreadsheet_id: <the ID in the spreadsheet's URL>
          tab_id: 1789
          daily_snapshots: true
```

- The connection's name, `catalog` here, names its dataset, `raw_google_sheets_catalog`,
  and its settings file (`google_sheets_catalog.json`). It is scoped to the
  Google Sheets connector. `tables` or `schedule` directly under
  `google_sheets` fails, asking for a connection name.
- `tables`: the tabs to load, each listed under the name of the table it
  loads into, as a BigQuery or Snowflake connection lists its tables, with
  its spreadsheet's ID and its `tab_id`, the number after `gid=` in the
  tab's URL. Tabs may come from one spreadsheet or several, all shared with
  the connection's service account. Two connections may each have a table
  of the same name. Two tabs whose `<connection>_<table>` is one name, such
  as `d_products` of `c` and `products` of `c_d`, fail parsing, since that
  name names each tab's job and schedule.
- `daily_snapshots`: optional, on a tab; `true` keeps one copy per day (see
  [Daily snapshots](#daily-snapshots)).
- `schedule.refresh`: optional; `every_5_minutes` or slower. A tab may set
  its own `schedule` under `tables.<table>`, which replaces the connection's
  for that tab.

`google_sheets_<connection>.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds only
`service_account`, the key of a service account the spreadsheets are shared
with (see [Google Sheets credentials](../credentials/google-sheets.md)). The
source asks Google only for the `spreadsheets.readonly` scope. A person can
enter the key in Dipper's form
([ADR 0047](../../../../docs/adrs/0047-describe-each-settings-file-a-person-fills-in.md)).
`ANALYTICS_ENVIRONMENT` selects the target: local runs load
`<state root>/google_sheets_<connection>/local/google_sheets_<connection>.duckdb`, and development and
production load the warehouse `client.yaml` names.

### Choose headers and rows

These optional settings go beside `tab_id` on an individual tab.

```yaml
column_range: B:F
header_row: 2
data_start_row: 4
header_aliases:
  "Fee %": fee_pct
  "Fee $": fee_amount
exclude_columns: [Email]
```

Rows start at 1. By default the first row gives the headers and data starts
on the next row. The column range uses uppercase A1 columns. Exclusions
match original headers exactly within that range, before aliases and
normalization. A missing excluded header stops the load. Aliases must still
produce distinct normalized names. A header-only tab creates an empty table
with text columns.
