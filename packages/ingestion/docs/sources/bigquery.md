# BigQuery tables

`analytics_ingestion.bigquery` loads the BigQuery tables and views that
`client.yaml` lists. It follows
[ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md):
each connection is a `kit.windowed.WindowedSource`, a manifest of its tables
and `load(source, env, (start, end), tables)`. The source imports no
orchestrator and keeps no cursor; the tables and columns to read come from
`client.yaml`, so no client's tables are in code.

Each read is a SQL query over one table, through dlt's built-in
`sql_database` source and the `sqlalchemy-bigquery` driver, in `kit.sql`,
which the [Snowflake source](snowflake.md) shares. dlt reflects the
table's column types and streams the result in chunks of 1,000 rows. Tests use
a SQLite stand-in for BigQuery and DuckDB for the destination. Custom SQL and
column selection are not supported.

## Connections

Each entry under `sources.bigquery` is a named connection: one BigQuery dataset
read with one service account. Each table is one of two kinds:

- **Windowed**: it names a `window_column` and a `primary_key`. A load of
  `[start, end)` reads `where <window_column> >= start and <window_column> <
  end` and merges the rows on the primary key, so reading a window twice is
  harmless. It comes with a snapshot table, `<table>_keys`: a query of each
  distinct primary key, once, replaced by each read, which prunes
  the windowed table (`kit.prune`). A row deleted at the source is deleted
  from raw at the next read of its keys, unless its window column is at or
  after that read's start. A table may not be named like another's keys.
  `prune_deletes: false` drops the keys snapshot, for a table too large to
  list in full; rows deleted at the source then stay in raw.
- **Snapshot**: it names nothing. Every load reads the whole table and
  replaces it. With `keep_history: true`, every load instead adds its rows
  as one more read, stamped with `_snapshot_at`, the end of the load's
  window (the run's start in the reference consumer). The table merges on
  `_snapshot_at`, so a retried read replaces only itself, and earlier reads
  stay. A read with no rows adds nothing.

GoodDay inventory is the connection `goodday`:

```yaml
sources:
  bigquery:
    goodday:
      project: vendor-project          # where the tables are
      dataset: merchant_export
      billing_project: my-billing      # charged for query jobs
      location: US                     # query location
      history_start: 2026-01-01        # first day windowed tables load
      schedule:                        # optional; starts stopped
        refresh: daily                 # daily or weekly
      tables:
        inventory_by_item: {keep_history: true}  # a snapshot, every read kept
        locations:                               # a snapshot, replaced
        orders: {window_column: updated_at, primary_key: [order_id]}
```

The connection name is lowercase (`[a-z][a-z0-9_]*`) and may not be another
source's name or a Snowflake connection's. It names everything the connection owns:

| Item | Value |
| --- | --- |
| Source | `bigquery.<name>`, as `client.yaml` lists it |
| Settings file | `bigquery_<name>.json`: `{"service_account": <the read-only service-account key, exactly as Google issues it>}`, which a person can enter in Dipper's form. No generic Google credential is used. |
| Raw schema | `raw_<name>`; each table loads under its source name |
| Local raw file | `<state root>/<name>/local/<name>.duckdb`, which local dbt attaches ([ADR 0029](../../../../docs/adrs/0029-load-every-source-into-local-duckdb.md)) |
| Dagster | one asset per table, `raw/bigquery/<name>/<table>`; job `bigquery_<name>_load`; schedule `bigquery_<name>_refresh_schedule` |
| dbt gate | `bigquery.<name>` in `ANALYTICS_ENABLED_SOURCES` |

## Windows

A window's bounds are UTC instants. The window column's type decides how
they compare:

| Column type | Compared as |
| --- | --- |
| `TIMESTAMP` | The instants themselves |
| `DATETIME` | UTC wall-clock times, since the column has no time zone |
| `DATE` | Days: a day is in the window when its UTC midnight is |

Any other type fails the load, as does a window column the table lacks. Each
read is one billed BigQuery query with the query cache off; there is no
per-query cost cap. A keys read bills only the key columns.

## Reference Dagster consumer

`defs/bigquery.py` wires each connection with `kit.partitioned`, as every
migrated source is wired. Windowed tables are daily partitions in the
reporting time zone from `history_start`; a run of a range of days reads
them as one window, and the refresh schedule rereads yesterday and today.
Snapshot tables are unpartitioned assets, read in full by every run that
includes them. The job carries `analytics/exclusive-resource=bigquery-<name>`,
so the queued run coordinator serializes the connection's writers, and a
failed window or snapshot is retried in place. Source coverage
(`bigquery.<name>`) is published only when every table is complete through
the claim. Imports and definition checks make no network calls.

## Raw contract

- Column types come from dlt's reflection. Source `NUMERIC` stays decimal with
  its precision and scale. `TIMESTAMP` loads as a time-zone-aware instant;
  `DATETIME` stays naive. `FLOAT` stays approximate. Type changes fail; new
  columns are added. Nested fields stay JSON.
- dlt normalizes column names to snake_case and adds `_dlt_id` and
  `_dlt_load_id` to every row.
- Raw columns carry no meaning of their own; the staging models describe what
  each column means.

## GoodDay inventory

The `goodday` connection reads the vendor's `inventory_by_item` view as a
snapshot with `keep_history: true`, so `raw_goodday.inventory_by_item` holds
every read. `stg_goodday__inventory_daily` keeps each reporting day's last
read; its latest day is the current inventory. The staging model needs that
connection name, table and setting. A daily `schedule` gives one read a day;
without one, nothing reads it on its own. Retained reads have no automatic
expiry. The
legacy business grain is merchant/item/location/channel, but key columns can
be null and uniqueness is unverified, so raw loading does not deduplicate.
Average cost is approximate raw data, **not approved exact money**: currency
and cost basis are unverified. Approve source access and cost, and reconcile
to a named ERP report before relying on it.

A table taken out of `tables` stops loading and keeps its table in
`raw_<connection>`. `source_table_drop` deletes it, with the listing of its
keys, named `bigquery.<connection>.<table>`: see
[client configuration](../client-configuration.md).
