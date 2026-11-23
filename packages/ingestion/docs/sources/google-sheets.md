# Google Sheets captures

The `google_sheets` source captures one or more spreadsheet tabs as retained
history: every run appends a new observation of each tab instead of replacing
the last one. It suits reference data kept in a sheet, such as a product
catalog. It runs only on the `local` target
([ADR 0029](../../../../docs/adrs/0029-load-every-source-into-local-duckdb.md)).
Development and production reject it, and CI uses fixtures only.

With `google_sheets` listed in `client.yaml`, the code location registers the
`google_sheets_capture` job, which materializes
`raw/google_sheets/google_sheets_raw`. It uses the
[kit conventions](../adding-a-source.md#adding-a-source). It does not retry, and run monitoring
stops it after 600 seconds. An optional `schedule: {refresh: <cadence>}` block
adds `google_sheets_capture_refresh_schedule`, stopped at first, at any
[cadence](../client-configuration.md#schedules-and-lanes) from `every_5_minutes`. Every scheduled run
appends another observation of each tab.

`client.yaml` lists the tabs to capture under `sources.google_sheets.sheets`:

```yaml
sources:
  google_sheets:
    schedule: {refresh: hourly}
    sheets:
      - table: product_catalog
        spreadsheet_id: <spreadsheet ID from the sheet URL>
        sheet_id: 0
        columns: {SKU: sku, Product Name: product_name}
        text_columns: [sku]
```

`google_sheets.json` holds only `service_account`, the credential used with
the `spreadsheets.readonly` scope. A person can enter it in Dipper's form
([ADR 0047](../../../../docs/adrs/0047-describe-each-settings-file-a-person-fills-in.md)).

- `table` names the raw tables, `<table>_rows` and `<table>_captures`.
- `sheet_id` is the tab's numeric ID (the `gid` in its URL), so renaming the
  tab does not change what is read.
- `columns` maps each exact source header to its loaded column name. Headers
  match exactly, including spacing and case. Unlisted columns are never read.
- `text_columns` lists columns whose cells must hold text, never a number
  coerced to text, such as SKUs.

Each tab loads through its own dlt pipeline into the `raw_google_sheets`
dataset of `<state root>/google_sheets/local/google_sheets.duckdb`, the file
local dbt attaches, so one tab's pending package never blocks another. Reads
for one tab stop at a 120-second wall limit, on top of each response's
40-second budget.

## Extraction and upstream compatibility

The verified Google Sheets source was inspected at revision
[`5c851c48a5601d82c63419ba10aa19b74b22fbf0`](https://github.com/dlt-hub/verified-sources/tree/5c851c48a5601d82c63419ba10aa19b74b22fbf0/sources/google_sheets).
Its `process_range` skips blank rows without retaining their physical row number;
separately processing selected noncontiguous columns cannot safely reconstruct
membership across gaps. It also samples types, supplies fallback headers, skips
empty ranges and defaults to replacement, rather than retained captures. These
behaviors do not satisfy this source's aligned-row and complete-empty contracts.
No upstream connector code is vendored or installed.

The small adapter uses Google's supported
[`spreadsheets.get`](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets/get)
and [GridData offsets](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets/sheets#GridData),
then native dlt 1.31.0 loading. `google_reader(credentials)` requires explicitly
supplied Google credentials scoped **only** to `spreadsheets.readonly`. It creates
an `AuthorizedSession` with source-request refresh retries disabled; it never
chooses an identity, reads credentials or changes scopes. The GET endpoint supports
this read-only scope; the former POST `getByDataFilter` endpoint does not document
support for it. No broader grant is needed or authorized. Requests 2.34.2 remains
the existing direct dependency. The local entrypoint above is the only runtime wiring.
Before relying on live captures, verify that adjacent ranges retain separate GridData
blocks and check empty-formula response
shapes. A cell with `effectiveValue.stringValue` but no `formattedValue` currently
fails safely; do not assume fixture success proves that source representation.

- The spreadsheet and numeric tab identity come from the settings file.
  At most three spreadsheet GETs occur per tab capture: metadata only resolves the
  numeric ID to its current title; a bounded first-row range resolves exact headers;
  one batch reads only the configured single-column ranges, including headers.
  Titles are always quoted, apostrophes are escaped, and Requests-compatible query
  encoding preserves repeated ranges. This avoids named-range ambiguity. Each
  cell response must retain the same title, ID and bounded grid. Rename or header
  drift aborts the capture. Other-tab metadata and unselected header names are
  inspected but never retained or logged; other-tab cells and excluded data
  columns are never requested.
- Each range keeps its physical start position. Blank interior cells and independently
  omitted trailing blanks do not shift other columns. Duplicate/missing headers,
  unexpected offsets, absent/duplicate ranges and changed grid bounds fail before
  extraction reaches dlt. Headers are rechecked in the data response. Formula
  errors such as `#N/A` in data cells persist in the source sheet, so they are
  captured as blank cells rather than failing the capture; an error in a
  configured header still fails it.
- The reviewed bounds are 20,000 grid rows and 200 columns; larger grids fail rather
  than truncate. HTTP calls have 10/30-second connect/read timeouts, reject
  redirects and non-200 responses, and stream at most 16 MB before JSON parsing.
  Streaming checks a 40-second per-response elapsed budget. A blocked socket may
  return only at its read timeout. The local entrypoint adds the 120-second wall
  limit across a capture's reads, and Dagster stops the run after 600 seconds.
  Remote callers must enforce equivalent limits. There is no custom retry loop,
  including no automatic spreadsheet retry after a 401 response.
- Selected source strings are retained without display formatting, trimming or
  case changes. Other cells retain display text without date interpretation. Empty cells are nullable. Columns in `text_columns` must
  have a string-valued source cell, never numeric coercion. Duplicate or blank
  keys in populated rows remain raw evidence; downstream business-key checks
  decide whether they are valid.
  Entirely empty selected rows are not captured. Excluded-only rows do not create
  membership. Formula results are observations, not source formula history.

## Raw history, completeness and recovery

`<table>_rows` has one row per populated physical row per observation, with
every configured column as text, `_sheet_row`, `_capture_id` and native dlt metadata.
The raw key is observation plus physical row, not a business key. `<table>_captures`
records immutable capture identity, spreadsheet/tab identity, `started_at`,
`observed_at` and `row_count`. Both relations and every source/metadata column have
dlt schema descriptions. Schema drift fails rather than coercing selected types.
These raw fields are not approved for reporting; privacy classification and
business models remain transformation and consumer work.

`observed_at` is the UTC instant after the data response, never planned midnight
or an introduction/exit date. Reads are not transactionally isolated from edits;
read bounds and header/grid checks do not promise a transactional sheet snapshot.
Each fresh extraction appends a new identity, even if unchanged. Captures retain
past values and absence membership without expiring earlier observations. A
validated header-only result creates both relation schemas and explicit zero-row
evidence. Partial/failed reads never establish a new observation.

**Visible evidence is not a completed load.** Require `<table>_captures` to
join `_dlt_loads` by `_dlt_load_id = load_id` with `status = 0`. Join rows to that
capture by **both** `_capture_id = capture_id` and matching `_dlt_load_id`.
A pending table can be visible while another table fails. Select capture evidence,
including zero-row captures, rather than inferring membership from the latest row.
Business validation still follows; successful raw loading does not validate keys.

`capture_sheet` first recovers pending packages, then reads a **new** capture.
For recovery alone, use `kit.writes.open_writes(pipeline)`: this is the shared
[write policy](../adding-a-source.md#write-policy) every source uses, which operates on native dlt
packages and rejects unsafe loader settings. Recovery preserves the captured identity and
observation time without rereading Sheets, including failures in either rows or
evidence loading. Do not discard pending packages or state to clear failures.
Callers must serialize access and keep pipeline/state/destination identities
explicit and isolated by environment. Only the local entrypoint above has runtime wiring
and source access, so fixture success is not remote or live acceptance.
