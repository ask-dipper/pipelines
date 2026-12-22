# Snowflake tables and shares

`analytics_ingestion.snowflake` loads the Snowflake tables and views that
`client.yaml` lists, into the client's own warehouse. It is for data that
reaches a brand only through Snowflake: a vendor's data share, such as Heap's
export, or a database in another Snowflake account. A share is mounted in the
reading account as a database, and the source reads it as it reads any
database. A brand whose warehouse is Snowflake in the same account can read
the share in place from dbt instead; this source copies it, mainly into
DuckLake.

It follows
[ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md):
each connection is a `kit.windowed.WindowedSource`, a manifest of its tables
and `load(source, env, (start, end), tables)`. The source imports no
orchestrator and keeps no cursor; the tables to read come from `client.yaml`,
so no client's or vendor's tables are in code.

Each read is a SQL query over one table, through dlt's built-in
`sql_database` source and the `snowflake-sqlalchemy` driver, shared with the
[BigQuery source](bigquery.md) in `kit.sql`. dlt reflects the table's column
types and streams the result in chunks of 1,000 rows. Tests use a SQLite
stand-in for Snowflake and DuckDB for the destination. Custom SQL and column
selection are not supported.

## Connections

Each entry under `sources.snowflake` is a named connection: one schema of one
database, read with one key pair on one warehouse. Its tables are windowed or
snapshots, exactly as a [BigQuery connection's](bigquery.md#connections):

- **Windowed**: it names a `window_column` and a `primary_key`. A load of
  `[start, end)` reads `where <window_column> >= start and <window_column> <
  end` and merges the rows on the primary key, so reading a window twice is
  harmless. Its `<table>_keys` snapshot reads each distinct primary key,
  once, and prunes the windowed table (`kit.prune`), so a row deleted at the
  source leaves raw at the next read of its keys, unless its window column
  is at or after that read's start. A keys read scans every key the table
  has; for a table too large to list each run, `prune_deletes: false` drops
  the keys snapshot, and rows deleted at the source then stay in raw.
  If a key listing would delete every eligible table row, the load fails
  before pruning. Check the account and the complete key listing before retrying.
- **Snapshot**: it names nothing. Every load reads the whole table and
  replaces it, or with `keep_history: true` adds it as one more read, stamped
  with `_snapshot_at`.

A Heap share might be the connection `heap`; list the tables and columns
the share actually holds:

```yaml
sources:
  snowflake:
    heap:
      database: HEAP_SHARE        # the database the share is mounted as
      schema: heap                # the schema that holds the tables
      warehouse: LOADING          # runs the reads, and bills while it does
      history_start: 2026-01-01   # first day windowed tables load
      schedule:                   # optional; starts stopped
        refresh: daily            # daily or weekly
      tables:
        users:                    # a snapshot, replaced
        sessions:                 # too large to list every key each run
          window_column: time
          primary_key: [session_id]
          prune_deletes: false
        pageviews: {window_column: time, primary_key: [event_id]}
```

A windowed table keeps one row per primary key, so the key must name each
row, or rows that share it collapse into one. Check it in Snowflake first:
`count(*)` should equal `count(distinct <key columns>)`. Heap's
`shopify_events_placed_order`, for one, records an order under two sessions
about one time in ten, so its key is `[session_id, event_id]`, not
`event_id` alone.

Table names are lowercase, as `client.yaml` requires; Snowflake stores
unquoted names uppercase, and the driver matches either. A table created with
a quoted mixed-case name cannot be listed. `database`, `schema` and
`warehouse` are Snowflake identifiers, written unquoted.

The connection name is lowercase (`[a-z][a-z0-9_]*`), scoped to the Snowflake
connector. It names everything the connection owns:

| Item | Value |
| --- | --- |
| Source | `snowflake.<name>`, as `client.yaml` lists it |
| Settings file | `snowflake_<name>.json`: the account, user, role and key pair ([credentials](../credentials/snowflake.md)) |
| Raw schema | `raw_snowflake_<name>`; each table loads under its source name |
| Local raw file | `<state root>/snowflake_<name>/local/snowflake_<name>.duckdb` ([ADR 0029](../../../../docs/adrs/0029-load-every-source-into-local-duckdb.md)) |
| Dagster | one asset per table, `raw/snowflake/<name>/<table>`; job `snowflake_<name>_load`; schedule `snowflake_<name>_refresh_schedule` |

Check the [actual row identity](../sql-keys.md) before enabling merge or pruning.

## Windows

Every session runs with `TIMEZONE = 'UTC'`, and a window's bounds are UTC
instants. The window column's type decides how they compare:

| Column type | Compared as |
| --- | --- |
| `TIMESTAMP_TZ`, `TIMESTAMP_LTZ` | The instants themselves |
| `TIMESTAMP_NTZ` (Snowflake's default `TIMESTAMP`) | UTC wall-clock times, since the column has no time zone |
| `DATE` | Days of the reporting time zone: every day the window touches there, so a reread of a day reads all of it |

Any other type fails the load, as does a window column the table lacks.

A window reads rows by their own time, so a row a vendor adds late, with a
time in a window already read, is read only when that window is read again.
The refresh schedule rereads yesterday and today; reload older days, or
choose a window column that records when the row arrived, when a vendor's
data lands later than that.

## Cost

Each table read is one query on the connection's warehouse, which bills
credits while it runs; a keys read selects only the key columns. Nothing caps
the cost here. Give the connection a small warehouse of its own that
suspends quickly, so its bill is easy to see. Queries carry the tag
`analytics-ingestion` in the account's query history. Reading a share costs
the reading account only compute; the vendor pays for its storage.

## Reference Dagster consumer

`defs/sources.py` wires each connection from `snowflake/source_declaration.py`
with `kit.partitioned`, as every source is wired. Windowed tables are daily partitions in the
reporting time zone from `history_start`; a run of a range of days reads
them as one window, and the refresh schedule rereads yesterday and today.
Snapshot tables are unpartitioned assets, read in full by every run that
includes them. A failed window or snapshot is retried in place. Source
coverage (`snowflake.<name>`) is published only when every table is complete
through the claim. Imports and definition checks make no network calls.

## Raw contract

- Column types come from dlt's reflection. `NUMBER` stays decimal with its
  precision and scale, so `NUMBER(38,0)` ids load as `DECIMAL(38,0)`.
  `TIMESTAMP_TZ` and `TIMESTAMP_LTZ` load as time-zone-aware instants;
  `TIMESTAMP_NTZ` stays naive. `FLOAT` stays approximate.
- `VARIANT`, `OBJECT`, `ARRAY`, `MAP`, `GEOGRAPHY`, `GEOMETRY` and `VECTOR`
  load as text holding the value's JSON, as the connector returns it.
  `DECFLOAT` loads as text, since no decimal column holds all of its values.
- Type changes fail; new columns are added. dlt normalizes column names to
  snake_case and adds `_dlt_id` and `_dlt_load_id` to every row.
- The toolkit has no staging models for these tables: they are whatever the
  client lists. A client's own dbt models read them from `raw_snowflake_<name>`.

A table taken out of `tables` stops loading and keeps its table in
`raw_snowflake_<connection>`. `source_table_drop` deletes it, with the listing of its
keys, named `snowflake.<connection>.<table>`: see
[client configuration](../client-configuration.md).

Configured primary keys must contain values. Even if the source reports a key as nullable, the loader treats it as required on every read, including key snapshots.
