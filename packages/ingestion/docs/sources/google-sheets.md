# Google Sheets

`analytics_ingestion.google_sheets` is a snapshot source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)):
it loads whichever spreadsheet tabs it is given, each in full into its own
table. The code location registers it when `client.yaml` lists
`google_sheets`. It suits reference data kept in a sheet, such as a product
catalog. It has no dbt models yet.

## What it loads

One table per tab, named by the tab's `table` in `client.yaml`, in the
dataset `raw_google_sheets`. The tab's first row names the columns, in dlt's
snake_case (`Product Name` loads as `product_name`). Every cell loads as the
text the sheet displays, such as `$10.00` or `1/2/2026`, so a column's type
never changes with what someone types in it; staging casts. A column with a
blank header and a row with no values are left out, and a blank cell is
null. Two headers that name the same column, such as `SKU` and `sku `, fail
the load.

Each load replaces the table, so it always holds the tab as last read, and
a tab emptied upstream empties its table.

### Daily snapshots

A tab with `daily_snapshots: true` keeps one copy per day instead. Each row
carries `_snapshot_date`, the day the run started in the client's reporting
time zone. A later read on the same day replaces that day's copy and leaves
every earlier day as it was. So the table answers "what did the tab say on
this day", and a consumer filters to the latest `_snapshot_date` for the tab
as last read.

- A header that names a column `_snapshot_date` fails the load.
- A tab that is empty when read adds no copy, and a copy read earlier the
  same day stays, because there are no rows to replace it with.
- Copies are never trimmed; the table grows by one copy of the tab per day.
- Set `daily_snapshots` before the tab's first load and leave it as it is.
  Changing it on a table that has loaded mixes replaced and dated rows. To
  change it, list the tab again under a new `table`.

A consumer that needs a version of each row instead, with the dates it was
true between, takes a dbt snapshot of a tab's table downstream.

## How it reads

`source.snapshot(tabs, time_zone)` is the source: a manifest with one snapshot
table per tab, and a dlt `rest_api` config with one request per tab to the Sheets
[`values`](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets.values/get)
endpoint, `GET /v4/spreadsheets/<spreadsheet ID>/values/'<tab title>'`, with
`valueRenderOption=FORMATTED_VALUE`. A sheet has no time to filter by, so the
window `kit.windowed.load` takes is ignored. Any caller loads it with
`kit.windowed.load`, choosing tabs by table name; it imports no orchestrator
and keeps no dlt state of its own. dlt retries rate limits and server errors.

`client.yaml` names a tab by its ID, the number after `gid=` in the tab's
URL, which renaming or moving the tab leaves as it was
([ADR 0067](../../../../docs/adrs/0067-name-a-google-sheets-tab-by-its-id.md)).
The `values` endpoint takes only a title, so each load first asks every
spreadsheet for its tabs,
`GET /v4/spreadsheets/<spreadsheet ID>?fields=sheets.properties(sheetId,title)`,
and reads each tab by the title it has now. When a spreadsheet no longer has
a listed tab, or is not shared with the service account, the run fails
before any tab loads and names the spreadsheet and the tab's ID.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- One unpartitioned asset per tab, `raw/google_sheets/<table>`. Each run
  reads the tabs it selects in full.
- `google_sheets_load` is startable by hand for every tab or the assets
  selected, and is serialized on the `google-sheets` exclusive-resource tag.
  A failed read is retried twice.
- A `schedule` block adds `google_sheets_refresh_schedule`, stopped at first,
  reading every tab at its cadence, from `every_5_minutes`. It skips while a
  run of the job is active.
- Coverage (`google_sheets` in `pipelines.coverage`) moves to the start of
  the oldest tab's last read once every tab has been read.

Another orchestrator can call the same `load`.

### Finding a tab's ID

`google_sheets_tabs` is startable by hand with a `spreadsheet_id`. It reports
that spreadsheet's tabs as run metadata, `tabs`: a list of `tab_id` and
`title`. It reads no cells and loads nothing, runs beside loads, and is
defined whether or not `client.yaml` lists `google_sheets`, so the first
tab's ID can be found before the source is on. It fails when
`google_sheets.json` holds no working key or the spreadsheet is not shared
with the service account.

## Settings

In `client.yaml`, under `sources.google_sheets`:

```yaml
sources:
  google_sheets:
    schedule: {refresh: hourly}
    sheets:
      - table: product_catalog
        spreadsheet_id: <the ID in the spreadsheet's URL>
        tab_id: 0
      - table: stock
        spreadsheet_id: <the ID in the spreadsheet's URL>
        tab_id: 1789
        daily_snapshots: true
```

- `sheets`: the tabs to load, each with the `table` it loads into, its
  spreadsheet's ID and its `tab_id`, the number after `gid=` in the tab's
  URL. Tabs may come from one spreadsheet or several, all shared with the
  one service account. Each tab loads into a different table.
- `daily_snapshots`: optional, on a tab; `true` keeps one copy per day (see
  [Daily snapshots](#daily-snapshots)).
- `schedule.refresh`: optional; `every_5_minutes` or slower.

`google_sheets.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds only
`service_account`, the key of a service account the spreadsheets are shared
with (see [Google Sheets credentials](../credentials/google-sheets.md)). The
source asks Google only for the `spreadsheets.readonly` scope. A person can
enter the key in Dipper's form
([ADR 0047](../../../../docs/adrs/0047-describe-each-settings-file-a-person-fills-in.md)).
`ANALYTICS_ENVIRONMENT` selects the target: local runs load
`<state root>/google_sheets/local/google_sheets.duckdb`, and development and
production load the warehouse `client.yaml` names.
