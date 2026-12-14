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

For example, a vendor export connection named `vendor_export`:

```yaml
sources:
  bigquery:
    vendor_export:
      project: vendor-project          # where the tables are
      dataset: merchant_export
      billing_project: my-billing      # charged for query jobs
      location: US                     # query location
      history_start: 2026-01-01        # first day windowed tables load
      schedule:                        # optional; starts stopped
        refresh: daily                 # hourly, daily or weekly
      tables:
        inventory_by_item: {keep_history: true}  # a snapshot, every read kept
        locations:                               # a snapshot, replaced
        orders:
          window_column: updated_at
          primary_key: [order_id]
```

The connection name is lowercase (`[a-z][a-z0-9_]*`), scoped to the BigQuery
connector. It names everything the connection owns:

| Item | Value |
| --- | --- |
| Source | `bigquery.<name>`, as `client.yaml` lists it |
| Settings file | `bigquery_<name>.json`: `{"service_account": <the read-only service-account key, exactly as Google issues it>}`, which a person can enter in Dipper's form. No generic Google credential is used. |
| Raw schema | `raw_bigquery_<name>`; each table loads under its source name |
| Local raw file | `<state root>/bigquery_<name>/local/bigquery_<name>.duckdb`, which local dbt attaches ([ADR 0029](../../../../docs/adrs/0029-load-every-source-into-local-duckdb.md)) |
| Dagster | one asset per table, `raw/bigquery/<name>/<table>`; one job per listed table, `bigquery_<name>_<table>_load` (carrying its `<table>_keys` pruning snapshot); schedules `bigquery_<name>_<table>_refresh_schedule` plus daily and Sunday weekly audits where applicable |
| dbt gate | `bigquery.<name>` in `ANALYTICS_ENABLED_SOURCES` |

## Windows

A window's bounds are UTC instants. The window column's type decides how
they compare:

| Column type | Compared as |
| --- | --- |
| `TIMESTAMP` | The instants themselves |
| `DATETIME` | UTC wall-clock times, since the column has no time zone |
| `DATE` | Days of the reporting time zone: every day the window touches there, so a reread of a day reads all of it |

Any other type fails the load, as does a window column the table lacks. Each
read is one BigQuery query with the query cache off. A keys read projects only
the key columns but scans all dates. See [choosing a merge key](../sql-keys.md)
before enabling merge or pruning.

## Read estimates

Start `bigquery_estimate`, op `estimate`, with a configured `connection`,
`table` and offset-bearing ISO 8601 instants `start` (inclusive) and `end`
(exclusive). It submits only dry runs using the same account, location,
billing project, reflected columns and bound parameters. It estimates **one**
requested window, not all the separate queries of a history load. Shortening the
window may not reduce a scan, especially for a view.
A full read ignores the window but still requires valid input bounds.

The `estimate` JSON output names the connection and table, `read` (window or
snapshot), effective `start`, `end` and `time_zone`, and
separate `data` and `keys` scans. Snapshot bounds are null. Each scan
has `bytes` and `accuracy` (PRECISE, UPPER_BOUND, LOWER_BOUND or UNKNOWN);
missing figures are null, not zero. A null `keys` means no deletion scan.
A dry run is not an invoice or permission to start a load.

## Reference Dagster consumer

`defs/sources.py` wires each connection from `bigquery/source_declaration.py`
with `kit.partitioned`, building one job per listed table
(`bigquery_<name>_<table>_load`, carrying its `<table>_keys` pruning snapshot
when `prune_deletes` is on) so each table loads, fails, and schedules on its
own ([ADR 0081](../../../../docs/adrs/0081-give-each-google-sheets-tab-its-own-job.md)).
Each table inherits the connection's `schedule` unless it sets its own
`tables.<table>.schedule`. Windowed tables are daily partitions in the
reporting time zone from `history_start`; at `hourly`, their refresh reads
today incrementally and pairs with a daily audit, and `<table>_keys` runs on a
Sunday weekly audit (the declaration's `prunes` rule). Snapshot tables are unpartitioned
assets, read in full by every run that includes them. Every job of a connection
carries `analytics/exclusive-resource=bigquery-<name>`, so the queued run
coordinator serializes the connection's writers, and a failed window or
snapshot is retried in place. Source coverage (`bigquery.<name>`) is published
only when every table is complete through the claim. Imports and definition
checks make no network calls.

## Raw contract

- Column types come from dlt's reflection. Source `NUMERIC` stays decimal with
  its precision and scale. `TIMESTAMP` loads as a time-zone-aware instant;
  `DATETIME` stays naive. `FLOAT` stays approximate. Type changes fail; new
  columns are added. Nested fields stay JSON.
- dlt normalizes column names to snake_case and adds `_dlt_id` and
  `_dlt_load_id` to every row.
- Raw columns carry no meaning of their own; the staging models describe what
  each column means.

A table taken out of `tables` stops loading and keeps its table in
`raw_bigquery_<connection>`. `source_table_drop` deletes it, with the listing of its
keys, named `bigquery.<connection>.<table>`: see
[client configuration](../client-configuration.md).

Configured primary keys must contain values. Even if the source reports a key as nullable, the loader treats it as required on every read, including key snapshots.
