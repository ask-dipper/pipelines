# BigQuery tables

`analytics_ingestion.bigquery` loads BigQuery tables and views that
`client.yaml` lists, with dlt's built-in `sql_database` source through the
`sqlalchemy-bigquery` driver. dlt reflects each table's column types and streams
the query result in chunks of 1,000 rows. Tests use a SQLite stand-in for
BigQuery and DuckDB for the destination. Custom SQL, column selection and
deletes in `change_timestamp` mode are not supported.

## Connections

Each entry under `sources.bigquery` is a named connection: one BigQuery dataset
read with one service account. GoodDay inventory is the connection `goodday`:

```yaml
sources:
  bigquery:
    goodday:
      project: vendor-project          # where the tables are
      dataset: merchant_export
      billing_project: my-billing      # charged for query jobs
      location: US                     # query location
      schedule:                        # optional; starts stopped
        start: "2026-11-15T00:00:00Z"  # earlier ticks are skipped
        refresh: daily                 # required; daily or weekly
      tables:
        inventory_by_item: {mode: snapshot}
        orders:
          mode: change_timestamp
          primary_key: [order_id]
          cursor: updated_at
        customers: {mode: scd2}
```

The connection name is lowercase (`[a-z][a-z0-9_]*`) and may not be another
source's name. It names everything the connection owns:

| Item | Value |
| --- | --- |
| Settings file | `bigquery_<name>.json`: `{"service_account": <the read-only service-account key, exactly as Google issues it>}`, which a person can enter in Dipper's form. No generic Google credential is used. |
| Raw schema | `raw_<name>`; each table loads under its source name |
| Local raw file | `<state root>/<name>/local/<name>.duckdb`, which local dbt attaches ([ADR 0029](../../../../docs/adrs/0029-load-every-source-into-local-duckdb.md)) |
| Dagster | asset `raw/bigquery/<name>`, job `bigquery_<name>_load`, schedule `bigquery_<name>_refresh_schedule` |
| dbt gate | `bigquery.<name>` in `ANALYTICS_ENABLED_SOURCES` |

The job carries `analytics/exclusive-resource=bigquery-<name>`, so the queued run
coordinator serializes the connection's writers, and it does not retry. Run
monitoring stops it after an hour. The schedule skips a tick before `schedule.start`
and while a run of the job is queued, running or canceling. Imports and definition
checks make no network calls.

## Load modes

Tables load one after another, each in its own load package, in the order
`client.yaml` lists them. Each read is one billed BigQuery query with the query
cache off; there is no per-query cost cap.

| Mode | Each run reads | Raw table keeps |
| --- | --- | --- |
| `snapshot` | The whole table | Every capture: rows with `_capture_id` and `_row_number`, and one evidence row in `<table>_captures` |
| `scd2` | The whole table | Row history: dlt closes a changed or missing row in `_dlt_valid_to` and adds the new version with `_dlt_valid_from`. Current rows have a null `_dlt_valid_to`. |
| `change_timestamp` | Rows from the last `cursor` value on (the first run reads all) | The latest row per `primary_key`. Of rows sharing a key, the newest `cursor` wins. Source deletes stay. |

- `scd2` compares whole rows, so it needs no key. A read with no rows changes
  nothing, so an emptied source table keeps its last current rows.
- `change_timestamp` keeps its cursor in dlt state and filters the query by it.
  Primary-key columns may not be null. Rows that change without moving the
  cursor are missed.
- Changing a table's mode after it has loaded is not supported. Drop its raw
  table and the connection's state first.

## Raw contract

- Column types come from dlt's reflection. Source `NUMERIC` stays decimal with
  its precision and scale. `TIMESTAMP` loads as a time-zone-aware instant;
  `DATETIME` stays naive. `FLOAT` stays approximate. Type changes fail; new
  columns are added. Nested fields stay JSON.
- dlt normalizes column names to snake_case. Leading `_` is reserved for loader
  metadata, and a source column that starts with `_` fails the load.
- Raw columns carry a generic description. The staging models describe what
  each column means.
- In `<table>_captures`, `capture_id`, UTC `captured_at` (capture start), UTC
  `observed_at` (source read start), `source_relation` and `row_count`
  describe each snapshot. Neither time proves the source data is fresh.
  `row_count` proves the result was read to the end. A zero-row result is a
  valid empty capture.

**A visible snapshot row is not proof of a complete capture.** Rows and evidence
share a load package, but individual table loads can finish at different times.
Join the evidence to `_dlt_loads` with `status = 0`, select the latest eligible
capture even if its count is zero, and join rows by both capture and load ID:

```sql
with latest_capture as (
    select c.*
    from raw_goodday.inventory_by_item_captures c
    join raw_goodday._dlt_loads l on l.load_id = c._dlt_load_id
    where l.status = 0
    order by c.captured_at desc, c.capture_id desc
    limit 1
)
select i.*
from raw_goodday.inventory_by_item i
join latest_capture c
  on i._capture_id = c.capture_id and i._dlt_load_id = c._dlt_load_id
```

An empty result can mean a completed empty capture or no successful capture
yet; inspect `latest_capture.row_count` and presence separately.

## State and recovery

State lives under `<state root>/<name>/<environment>/<pipeline-name>/`. The
pipeline name (`Target.pipeline_name`) includes a digest of environment, source
project and dataset, destination (DuckLake catalog host/port/database, Snowflake
account/database, or the local DuckDB file) and raw schema, so those identities
never share a cursor.

Before reading BigQuery, a run loads any pending package a failed run left,
without querying BigQuery again; a recovered snapshot keeps its capture ID. A
failed read loads nothing for that table. A failed destination job keeps a
recoverable package that the successful-load filter excludes. Preserve the state
volume and do not drop pending packages to make a run proceed. The
[write policy](../adding-a-source.md#write-policy) rejects unsafe dlt loader settings first.

Only the local stack mounts kit settings today, so remote runs need a remote
settings delivery first.

## GoodDay inventory

The `goodday` connection reads the vendor's `inventory_by_item` view in
`snapshot` mode; the GoodDay staging models need that connection name, table and
mode. The legacy business grain is merchant/item/location/channel, but key
columns can be null and uniqueness is unverified, so raw loading does not
deduplicate. Average cost is approximate raw data, **not approved exact money**:
currency and cost basis are unverified. Retained captures have no automatic
expiry and begin at the first successful capture. Define retention, approve
source access and cost, and reconcile to a named ERP report before relying on it.
