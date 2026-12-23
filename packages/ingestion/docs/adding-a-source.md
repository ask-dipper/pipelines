# Adding a source
Follow [ADR 0017](../../../docs/adrs/0017-ingest-data-with-dlt.md)'s order: a
verified dlt connector, then dlt's declarative REST API source, then custom code.
The shared kit in `analytics_ingestion.kit` supplies everything else.

**Start from the windowed shape
([ADR 0058](../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).**
A source is orchestrator-agnostic. Its module returns a
`kit.windowed.WindowedSource`: a manifest of `Table`s and
`read(env, start, end)`, dlt resources for that window, usually one
`rest_api` config. Anyone runs it with `kit.windowed.load(source, env,
(start, end), tables)`. Both bounds must have a time zone. The loader
converts them to UTC before comparing them, calling `read` and recording
the window. The source imports no Dagster, keeps no cursor,
lookback or reconciliation, and takes client settings as arguments;
`tests/test_source_boundary.py` checks every package under
`analytics_ingestion` for Dagster imports, so a new source is covered
without being listed. The loader must return the configured source name,
including `.<connection>` for a named connection. Dagster checks that name
before building jobs and derives the dataset tag from it just as the writer
does.

For each table, decide which rows to read and which stored rows to replace.

- Set `window_field` for a windowed read or leave it `None` for a full
  snapshot. [Google Sheets](sources/google-sheets.md) can keep a snapshot
  per day and replace only that day's copy.
- Set `primary_key` to the columns that identify one row, or `()` when
  the source supplies no unique key. Document how a reread avoids duplicates.
  [VeraCore](sources/veracore.md) replaces all packages for each shipping
  timestamp in the response. Two identical boxes remain two rows.

To remove deleted rows, declare a snapshot of all current keys and set
`prunes` to the windowed table's name. For each missing key, `kit.prune`
deletes the row and its nested rows if the window field predates the
start of the load. If the listing matches none of the rows it could delete,
the load fails and nothing is pruned, since the listing may be empty or from
another account. When one table holds several accounts or shops, set
`prune_scope` to the primary key column that names them, such as `shop_id`,
so each is checked on its own.

Table names must be unique within the manifest. A pruning snapshot must
declare the same primary key columns as its windowed table, even when it
lists them in a different order.

A source that reads REST lists declares each one as a `kit.rest.TableSpec`
rather than a type of its own: the table's name, key, window field (none for
a snapshot), description and any table it `prunes`, which make its manifest
`Table` (`spec.manifest`); the list's `path` and the response field that
holds its records (`selector`); and the columns it keeps, as a
`kit.schema.Fields`, `name -> (dlt type, description)`. The key and any
`required` columns are not null. A list that pages differently from the
client names its `paginator`, and `parallelized` reads it beside the others. `kit.rest.resource(spec, params)` builds
the list's `rest_api` resource for one read. It merges a windowed table on
its key and replaces a snapshot. Each row keeps only the declared columns,
its objects flattened as dlt names them (`kit.parse.declared`), and a record
without a key or required column fails the read before anything loads. The
schema contract `kit.schema.DECLARED_ONLY` fails the load on any other
column or type. The source gives the request's parameters, writing a window
bound with `kit.windowed.utc_text`, and, when it renames a field or adds a
value such as the shop, its own map step that ends in `spec.row`;
`kit.parse.json_text` keeps a value as text in JSON's spelling. Its
`source_declaration.py` declares `spec.columns()` for each table. `load`
describes each table in the warehouse with its `Table.description`, so a
source sets no description hints of its own.

For an API that reads whole calendar days, pass a reader of
`(env, (first_day, last_day))` to `kit.windowed.day_source(name, tables, read, time_zone)`.
Both days are inclusive. It calls `read_days` so coverage stops at the last
day that has ended in the API's time zone.

The reference Dagster consumer (`defs/sources.py`) discovers every connector's
`<connector>/source_declaration.py` ([ADR 0070](../../../docs/adrs/0070-declare-each-source-once-in-each-package.md))
and wires each `SourceDeclaration` through `kit.partitioned.partitioned_capture`
with a `Plan` (first day from `history_start`, job, `schedule`, and any
plain-data scheduling fields on the declaration). It builds one asset per table,
`raw/<source>/<table>` (or `raw/<source>/<connection>/<table>` for a connection
connector), daily partitions for windowed tables, an unpartitioned asset for
each snapshot table, the startable job, retries, the refresh schedule, row
counts and coverage. Every run that includes a snapshot table reads it in full,
so a refresh of days refreshes the snapshots too, and a snapshot table also runs
on its own without days. Coverage counts each snapshot table from the start of
its last read. A backfill of days runs up to `Plan.days_per_run` of them per
run (defaulting to seven, `kit.partitioned.DAYS_PER_RUN`, and overridable per
source) and reads each run's days as one window, so a source must read that
span within its job's max runtime. A run with no days, such as one started by
hand, catches up: it reads from `rerun_days` before the last day every table
loaded through now, as one window. A load that has never loaded its days, or is
more than `days_per_run` days behind, refuses before reading and asks for a
history load. [Loop Returns](sources/loop-returns.md) is the reference.

Every source also needs:

- A `<connector>/source_declaration.py` module under `analytics_ingestion` that
  exports `SOURCES` (or `SOURCE`) as `registry.SourceDeclaration` entries with
  the connector's `SettingsFile`, loader, and optional declared columns,
  shared-staging, or scheduling metadata. A table the refresh should not
  read, or not only, gets a rule in `reads` saying whether the daily or the
  weekly audit reads it
  ([ADR 0089](../../../docs/adrs/0089-let-a-table-say-which-scheduled-run-reads-it.md));
  never add a field for one table's case. The source reads its settings with
  `kit.runtime.read_settings` and opens no pipeline: `kit.windowed.load`
  opens `kit.windowed.pipeline(source.name, env)` and writes through
  `kit.writes.open_writes` (see [Write policy](#write-policy)).
- A declaration module under `packages/client-config/src/analytics_client_config/sources/`
  with its lane, schema, and whether its connector takes named connections
  ([ADR 0069](../../../docs/adrs/0069-give-named-connections-to-connectors.md));
  `SOURCE_NAMES`, `CONNECTORS`, `CONNECTION_CONNECTORS`, and `Sources.enabled`
  follow from the discovered declarations. A declaration whose block needs
  more than a first day defines its settings type and parser in the same
  module, beside the schema, and also gives a `sample` block. A weekly
  audit or a history trim is a flag on the declaration (`weekly_audit`,
  `history_trim`); the parser and schema are handed the audit times that
  follow. The test clients that
  list every source are built from the samples: `SOURCES` in
  `tests/source_environment.py` here, and transformations'
  `tests/client-all-sources.yaml`, which
  `UPDATE_ALL_SOURCES=1 uv run pytest tests/test_client_files.py` rewrites.
- Offline fixture tests. CI never reads a live source. Add the settings file
  the tests load with to `SETTINGS` in `tests/source_environment.py`. Cover the
  source's own behavior: API requests and authentication, pagination, window
  filtering, nested resources, row parsing and normalization, repeat-run merge
  or idempotency, empty-account table creation (when staging reads possibly empty
  tables), and error/retry handling. Do not add per-source `test_*_dagster.py`
  files (checked by `tests/test_source_architecture.py`), generic `SettingsFile`
  field validation, per-source raw description checks
  (`tests/test_raw_documentation.py` covers every declared source), or
  column-list assertions already locked by
  `tests/fixtures/raw_schema/<source>.json`.
- A page in [docs/sources](sources/) saying what the source loads, how it
  recovers, what it does not do, and why its lane is what it is.
- A page in [docs/credentials](credentials/) that starts with the name of its
  settings file and says how to get what goes in it.

No deployment file changes. These conventions replace per-source settings:

| Convention | Value |
| --- | --- |
| On/off | List `<source>` under `sources` in `client.yaml`. Unlisted sources register no job |
| Settings | One JSON object, `<source>.json`, in `ANALYTICS_SOURCE_SECRETS_ROOT` (default `/run/secrets/sources`). Named connections use `<source>_<connection>.json`. The file holds credentials and plain settings. Errors name the file, never its contents. Shopify and Loop Returns use the same folder: `shopify.json` and `loop_returns.json` |
| State | `<ANALYTICS_INGESTION_STATE_ROOT>/<source>/<environment>/` (default root `/var/lib/analytics/ingestion`), holding the source's one dlt pipeline, named `<source>`, which loads `raw_<source>`. A source keeps no cursor in dlt state, so nothing else goes into the name; a client pipe, which does keep one, adds a digest of its destination and hosts (`Target.pipeline_name`) |
| Local raw file | `<source>.duckdb` in that state folder, the file local dbt attaches |
| Remote destination | The warehouse `client.yaml` names, unless the source is local-only: DuckLake from the `DUCKLAKE_*` settings, MotherDuck from the `MOTHERDUCK_*` settings, or Snowflake from the `SNOWFLAKE_*` settings ([ADR 0038](../../../docs/adrs/0038-serve-each-client-from-ducklake-or-snowflake.md), [ADR 0096](../../../docs/adrs/0096-add-motherduck-as-a-serving-warehouse.md)). The DuckLake attaches as `lake` with Postgres metadata schema `lake`, as dbt attaches it; the catalog password reaches libpq through `PGPASSWORD`, so it never appears in the attach string that DuckDB repeats in errors. A missing setting stops the run; nothing falls back to another target |
| Environment | `ANALYTICS_ENVIRONMENT` must be `local`, `development` or `production`; CI is refused |

Activation checks that the settings file, and remotely the DuckLake catalog
password or Snowflake key, is
readable. It makes no network calls. A listed source with a missing file stops
the code location from loading, except in CI, which loads no source and
checks no files. Both `local` and `development` use `host.yaml` to mount the host settings
folder read-only; CI does not mount it.

## Evidence for busy intervals

Use the [offline rehearsal](volume.md) before claiming a connector can
handle a larger interval. Keep the small correctness case in ordinary tests.

- Record revision, image, limits, destination, storage, other work, worker
  count, warm-up, seed, bounds, tables and how to run the same case again.
- Double the workload independently of concurrency. Alternate baseline and
  candidate for at least three pairs. Show median and range, fixture setup,
  recovery, extraction, normalization, load and total time, peak resident
  memory, high-water scratch bytes, requests and processed rows by table.
  Mark missing measurements unknown. Separate setup and queueing from reads.
- Compare business keys, values, child links, duplicates and exact amounts
  both ways on first load, overlap, correction, interruption, repair and
  clean rebuild. Check progress separately. An incomplete listing must not
  prune or advance coverage. Deliberately remove a child or change an amount
  to prove the comparison fails.
- Bound time and space. Report the first constraint and what remains unproven.
  Faster parsing is not faster loading, and local runs prove neither cloud
  cost nor a schedule. Do not gate ordinary checks on elapsed time.

## Write policy

Every source load writes through `kit.writes.open_writes`,
and then through the `Writes.run` it returns, never through dlt's
`pipeline.run`. One module therefore decides three things for every pipeline:

- Loader settings. A pipeline must run with `raise_on_failed_jobs=true` and
  `auto_abort_on_terminal_error=false`, so a failed job leaves its package
  pending and retryable instead of counted as loaded.
- Pending packages. dlt's `run` loads a pending package and skips the data it
  was given. A load finishes the package first. `Writes.run` refuses to write
  while a package is pending.
  A package the destination will never accept, such as one whose schema
  change the warehouse refuses, fails every later run before the source is
  read. Discard it by hand with dlt's
  `dlt pipeline --pipelines-dir <state root>/<source>/<environment> <name> abort-packages`
  (`--list-pipelines` names the pipeline), then run again. The next run
  reads the source again, so nothing is lost.
- Payload files. A loaded package keeps no job files, because several sources
  hold personal data. Failed and pending packages keep theirs for recovery.
  Reopening with the writer lock also clears recognized, unpublished dlt
  extraction scratch and finishes an interrupted handoff to a verified
  normalized package. Unknown layouts stay in place for inspection.
