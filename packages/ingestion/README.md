# Ingestion

Owns dlt source extraction and loading, ingestion state and recovery, and the
ingestion Dagster code location. This independent Python project owns its
`src/`, `tests/`, dependency declarations, and uv lockfile.

```sh
./scripts/platform local check ingestion
./scripts/platform local dg ingestion list defs
```

Run commands from the repository root. Checks exercise an installed wheel,
strict typing, formatting, dependency compatibility, and blocked sibling imports.
The `scaffold_check` job verifies non-root execution in an isolated run directory
without a Docker socket.

The runtime and check images set `DLT_USE_JSON=simplejson` before importing
dlt. Its dependency on orjson remains in the lockfile. The setting keeps
[the affected parser](https://osv.dev/vulnerability/PYSEC-2026-4403)
out of ingestion, including fresh run containers. Keep that setting on any
custom ingestion image. Existing typed JSON state remains readable. A
change in JSON spelling can produce one extra state version. Check
[older incremental pipes](docs/pipes.md#upgrade-an-incremental-pipe)
before switching.

## Pages

| Page | What it covers |
| --- | --- |
| [Client configuration](docs/client-configuration.md) | The `client.yaml` blocks each source reads, schedules and lanes |
| [A client's own pipes](docs/pipes.md) | Pipes a client keeps in its repository: checks, loads, Python resources |
| [Adding a source](docs/adding-a-source.md) | Everything a new source needs, in order |
| [Source comparison](docs/source-comparison.md) | Connector-by-connector review of extraction fixes and differences |
| [Volume rehearsal](docs/volume.md) | Measure a busy read, an overlap, a correction and recovery against a clean rebuild |
| [Replay studies](docs/replay-studies.md) | Busy-day recovery and synthetic Postscript and Northbeam deliveries |

[Getting source credentials](docs/credentials/README.md) says where each
settings file goes and how to get what goes in it. To provision or rotate
a folder for a writer with only a public key, see [encrypted source
settings](../../docs/encrypted-source-settings.md).

## Source guides

Each source has a page of its own in [`docs/sources/`](docs/sources/), named
for the system it reads. Sources that share one system may share a page, as
the four Meta Ads sources and the Shopify report sources do. `contract.json`
lists every source name under `client_yaml.lanes`.

## Reading a load attempt

Each `kit.windowed.load` writes one `Load timing:` JSON line to the progress
log, not one per table. Example (milliseconds):

```json
{"source":"fixture","total_ms":22000,"recovery_ms":12000,"extract_ms":5000,"normalize_ms":3000,"load_ms":2000,"failed_phase":null}
{"source":"fixture","total_ms":100,"recovery_ms":null,"extract_ms":85,"normalize_ms":null,"load_ms":null,"failed_phase":"extract"}
```

Total is monotonic elapsed time from entering the loader to return or failure,
including setup, schema work and pruning. A 40-second wait from Dagster
queueing to launch is **separate**: the first example accounts for 22 seconds
of work, not 62 seconds at a vendor. Recovery measures opening writes with a
pending package, including cleanup. The remaining three times sum dlt collector
intervals for the **new** data only. Extraction includes generator work, HTTP,
retries and local writing, not necessarily the first request: constructing a
source can itself contact a provider. A missing phase is null, not zero.
Failures during setup, opening a pending package, constructing a source,
writing outside a known dlt step or finalizing are respectively `prepare`,
`recovery`, `source`, `write` or `finalize`. A killed process may have no final
line. Progress counts processed rows, not net inserts or proof of coverage.

With the single writer held, reopening discards unpublished extraction scratch
in dlt 1.31's isolated random directories, including an interrupted schema
save. If dlt published a normalized package but didn't finish removing its
extract, reopening verifies the published package before removing the
redundant input. Both scratch and redundant extracts move aside in one
rename so the next writer can resume an interrupted cleanup. dlt also
discards empty merges without publishing a package. Reopening finishes that
deletion only if no jobs or commands remain. It finishes
pending packages **before** reading new data, then removes completed job
payloads. Failed jobs and unknown layouts stay.
Until reopening, protect scratch as raw data. A committed write can predate
its coverage record: replay the unconfirmed interval, not just the next one.
The interruption tests exercise DuckDB, not a serving warehouse.

For a bucket-backed DuckLake, merges reuse immutable Parquet blocks from
earlier loads and dbt runs. New files and writes still go to the bucket.
See [cache storage and recovery](../../deploy/compose/README.md#ducklake-read-cache).

## Published coverage

Every source records how far its raw data is complete in `pipelines.coverage`,
one table in the warehouse beside the raw schemas, with one row per source
([ADR 0041](../../docs/adrs/0041-publish-source-coverage-from-ingestion.md)).

| Column | Meaning |
| --- | --- |
| `source` | The source, such as `shopify_orders` |
| `complete_until` | UTC instant. Every change the source made before it is loaded |
| `recorded_at` | UTC instant the source last published |

`complete_until` is not the newest row's time or the time a run finished. A
shop with no orders since Monday is still complete until a few minutes ago,
and a run that is catching up on history is complete only as far as it has
read. It says nothing about history before the source's configured start.

`kit.coverage.publish` writes the row. The Dagster consumer calls it after the loads its
claim describes have completed, and it refuses while a load package is
pending, so a row never claims data that is not there. A run that fails
leaves the earlier row. A row only moves forward, so rereading an older
window changes nothing. That includes a release that adds a windowed table
to a source: the source's row keeps its claim, though the new table holds no
history until a history load fills it, and the row moves on only once it
does. The record is written after the load, not inside it, because a dlt
load is not one transaction on DuckLake or Snowflake.

`pipelines.coverage` is a view. Each publish appends one row to
`pipelines.coverage_records`, and the view shows the furthest claim per
source. Sources publish at the same time, and DuckLake refuses concurrent
updates of one table; appends never conflict. Read the view, not the records.

For windowed tables, `kit.partitioned` checks that all earlier days through
the window end have loaded. For daily snapshots, coverage cannot pass the
start of the oldest required snapshot read. Weekly tables and snapshots
used only to prune deleted rows do not hold back this claim. Consult their
own materializations to see when they last loaded.

On the local target each source loads its own DuckDB file, and each file holds
its own `pipelines.coverage` with that source's rows.

Coverage has not run on Snowflake. The tests cover local DuckDB and a DuckLake
with a file catalog. A file catalog admits one process, so they cannot show
sources publishing together. For that, run the concurrency check in the
ingestion container of a development target, whose DuckLake has a Postgres
catalog:

```sh
python -m analytics_ingestion.kit.coverage_check
```

Four processes publish at once to a `pipelines_coverage_check` schema, which
the check drops afterwards. It exits with an error if a publish fails or a row
is wrong. Run it after a change to `kit.coverage`, and before a client's first
load on a new kind of warehouse. Nothing prunes `coverage_records` yet;
`source_drop` deletes the records of a source it deletes.

## Jobs that may be started by hand

A job that a person or an outside tool may start carries the tag
`analytics/startable: "true"` (`analytics_client_config.run_tags.STARTABLE`,
[ADR 0042](../../docs/adrs/0042-ship-a-contract-with-each-release.md)).
Dagster's API reports each job's tags, description and run settings, so a
tool can list the tagged jobs and build a run without knowing the toolkit.

Every startable job also carries `analytics/job-role`, recorded as
`startable_jobs.role_tag` in `contract.json`. Use the role, not a job's name,
schedule, dataset or queue lane, to tell a load from other work. A role alone
does not make a job startable. `raw_look` accepts a dataset only when a
startable job with the `load` role names it.

| Job role | Jobs |
| --- | --- |
| `load` | A client's published pipes and every source's load: `shopify_orders_load`, `loop_returns_load`, `roster_load`, `bigquery_<connection>_<table>_load`, `snowflake_<connection>_load`, and each kit source's job, such as `klaviyo_load` |
| `lookup` | `raw_look` and `google_sheets_tabs`, which only read ([ADR 0055](../../docs/adrs/0055-look-at-a-raw-dataset-through-a-job.md), [ADR 0068](../../docs/adrs/0068-name-a-google-sheets-tab-by-its-id.md)) |
| `check` | `source_check`, which loads a draft pipe's sample into its own `check_<name>` dataset when `ANALYTICS_CLIENT_REPO` is set ([pipes](docs/pipes.md)) |
| `maintenance` | `source_drop`, below, `source_table_drop` for one table a connection no longer lists ([ADR 0071](../../docs/adrs/0071-list-and-drop-a-connections-tables-one-way.md)), `source_history_trim` for a confirmed date cutoff ([ADR 0065](../../docs/adrs/0065-trim-history-through-reviewed-named-jobs.md)), and `source_check_drop` for a pipe check's scratch dataset ([pipes](docs/pipes.md)) |
| `maintenance` | `lake_move` and `lake_rollback`, which a DuckLake client has only when `DUCKLAKE_MOVE_BUCKET` is set: each copies and verifies the lake's files at the other storage location once its `confirm` setting is true ([lake move](../../docs/lake-move.md)) |
| Not startable | `scaffold_check`, `raw_upgrade` |

A tagged job is a load that is safe to repeat, a lookup that only reads, a
check that writes only its own scratch dataset, a deletion that refuses
while what it deletes is in use, or a confirmed preparation that changes
nothing a reader or a load uses. Every tagged job has a description, and each
of its run settings has one. A source that `client.yaml` does not list
registers no job. `tests/fixtures/contract.json` records each source's jobs, and
`tests/test_contract.py` lists the jobs that no source brings;
`tests/test_lake_relocation.py` holds the two lake jobs to the same promise,
since the contract's fixture client sets no move bucket.

## Trimming a source's older history

`source_history_trim` reviews and applies one source's cutoff on DuckLake or
DuckDB. A source supports it by its declaration's `history_trim`, which names
the rows before a cutoff (`kit.history_trim.HistoryTrim`); today those are
Shopify orders and the sessions, landing pages and inventory history reports.
The job, the load guard and the receipts read nothing else about the source. Its dbt check refuses projects that do not
declare the source or that keep its history in an incremental model or snapshot.
If a cutoff is saved but the deletion is not verified, loads pause for that
source. Once its apply run ends, review the saved cutoff again before retrying.
A committed warehouse receipt prevents a later configuration from lowering or
removing the cutoff. Keep a Pipelines version that understands `retain_from`
after the setting is saved; older versions can refuse to load the configuration.

## Deleting a source turned off

A source turned off keeps its raw data, dlt's state and its coverage, so it
would resume, not start over, if turned on again. The startable job
`source_drop` takes the `source`'s name: a source of the toolkit's such as
`klaviyo`, `bigquery.<connection>`, `snowflake.<connection>`, or a client pipe that the client
repository's latest commit, or any commit before it, has
([ADR 0061](../../docs/adrs/0061-delete-data-through-named-jobs.md)). It finds
what the source owns in `analytics_ingestion.source_data`, never from loaded
jobs, and deletes its raw dataset, the toolkit's staging views of it
(`stg_<source>__<entity>` in `<environment>_staging`), dlt's state folder, its
rows in `pipelines.coverage_records` and its assets' materializations; for a
pipe also its check scratch `check_<name>`. The coverage view then has no row
for the source, and a new load publishes a first claim, as a new source does.
On the local target it deletes the source's DuckDB file and removes its staging
from dbt's separate warehouse file, even if the raw file is already gone.
Only the staging names listed for the source in the release's `contract.json`
are removed. Client models with the same prefix stay. Local cleanup targets
`local_staging`, not the separate namespaces of manual dbt builds.
Staging shared by named connections stays until the last connection is off.

It refuses a name it doesn't know, a source `client.yaml` turns on, a source
another one turned on writes beside, and a source with a run of its jobs, or
for a pipe a `source_check` of it, queued or running. The run's failure
description tells the caller why it refused. On success its run metadata says
what it deleted, by kind; run again, it finds nothing and says so. It queues
in the work lane with the `dbt_project` exclusive resource and never retries.
Where the source has staging to remove, the job starts a fresh read-only
`dbt_staging_owners` check. If a client model claims a published staging name
(including by alias), it names the model and deletes nothing. If Dagster
cannot verify the current project, or the project changes during the check,
retry once it is available and stable. The job also checks the existing objects
before deleting any: each must be a view marked by the matching toolkit model.
An unmarked view (including one from an older release) or a table stops the
whole drop. Inspect that object before moving or removing it; retrying alone
does not establish ownership. The caller starts only `source_drop`.

## Raw data after an upgrade

A release can change what a client's raw data must look like in two ways. It
can rename raw schemas or local DuckDB targets
([ADR 0073](../../docs/adrs/0073-migrate-breaking-raw-schema-changes-after-an-upgrade.md)),
and it can declare a raw column that the client's tables don't have yet
([ADR 0066](../../docs/adrs/0066-add-declared-raw-columns-after-an-upgrade.md));
dlt adds such a column only on the source's next load, and until then a dbt
build that reads it fails. One job, `raw_upgrade`, does both for a source, and
one sensor starts it
([ADR 0074](../../docs/adrs/0074-run-every-after-upgrade-step-in-one-job.md)).

The `raw_upgrade_after_release` sensor ships running, ticks every 30 seconds
and starts `raw_upgrade` for each enabled source whose declared renames or
declared columns changed since that job last succeeded for it, including on a
stack's first start. A failed run is asked for again, up to three runs per
change. Job and sensor register while `client.yaml` turns on a source that
declares a rename or its columns.

A `raw_upgrade` run takes one source and works in a fixed order: it migrates
the source's legacy raw schemas, then adds the declared columns, so the
columns land on the tables the migration moved. A source that declares only
one of the two gets that one. The run loads no rows, so it starts no dbt
build. Its run metadata lists the schemas migrated and the columns added by
table. It refuses a source `client.yaml` doesn't turn on and a source with
neither a declared rename nor declared columns. It holds the source's
`analytics/exclusive-resource` tag, as every job that writes a source's data
does (`kit.dagster.hold`): a run started without it takes it, and refuses
while a run of the source is queued or running. It also refuses a run the
sensor asked for before what the source declares changed, such as before a
`client.yaml` edit; the sensor asks again.

It is not a startable job; to run it by hand, give it the source. The job refuses a source with tables under both a legacy schema and
its current one, and no job settles that yet
([ADR 0075](../../docs/adrs/0075-rehearse-raw-upgrades.md)). `source_drop`
refuses when turning the source off disables staging a client model reads.
Otherwise, on a shared warehouse, by hand: back up both copies; drop the
source's current raw schema and dlt's `<raw schema>_staging` beside it, after
confirming each holds only this source's rows; start this job for the
source; and load again the days the current schema held. The legacy copy is
kept. A reload cannot bring back rows the upstream no longer keeps, and
coverage claims those days until it finishes. Two copies in separate local
DuckDB files have no tested way out.

### Declared columns

`raw_upgrade` adds to the source's existing raw tables the columns
`analytics_ingestion.declared_columns` lists that they lack, with the types a
load would give them, all nullable. It creates no table and changes no column.
A source whose columns are inferred at load time (the registry's `inferred`
set) has none to add.

A windowed load also puts each table's declared columns in the schema dlt
checks before loading, so a source that freezes its columns loads a column a
release newly declares, and still fails on one it doesn't declare.

### Raw schema migrations

The migration from pre-2.1 schema names has expired. A lake that still
uses those names needs `raw_upgrade` on a release that supports the rename
before upgrading.

When a release renames raw schemas or local DuckDB targets,
each affected source declares the renames in its `legacy_raw_schemas` in
`analytics_client_config.sources`. A connection source with no entry has no
schema to migrate.

Before running any schema migration, `raw_upgrade` refuses legacy state
folders that still hold pending dlt load packages. On Snowflake, it executes
`ALTER SCHEMA ... RENAME TO ...`. On DuckDB and DuckLake, it verifies every
object in the legacy schema is a base table (refusing views, sequences,
non-internal functions and types, and explicit indexes), copies all base tables
(including `_dlt_*`) with their column types, defaults, and supported
constraints (`NOT NULL`, `PRIMARY KEY`, `UNIQUE`, `CHECK`; refusing
`FOREIGN KEY`), verifies exact per-table row counts, columns, and constraints,
drops the legacy schema with `CASCADE`, and records append-only `'started'` and
`'completed'` rows in `pipelines.raw_migrations`. On local DuckDB targets for
named connections, it checkpoints any WAL on `<old_target>.duckdb`, records its
SHA-256 digest in `pipelines.raw_migration_files` alongside `'started'` in the
staged copy at `<new_target>.duckdb`, completes the in-database swap, and
deletes the legacy file only after verifying the recorded digest still matches.
Interrupted DuckDB/DuckLake runs resume when the latest ledger status is
`'started'` (including finalizing `'completed'` receipts if cutover finished
before recording completion) and any local copy matches its receipt; unexpected
dual-schema states or unverified dual files raise `MigrationConflictError`
without overwriting or deleting data.

After a completed rename, the first snapshot can prune a migrated table before
that table reloads. `source_table_drop` can also delete a removed table even
if an older release reloaded only the other tables after the rename. To fill
missing definitions, the pipeline looks up the schema recorded by the last
successful dlt load before the rename and checks that the table still has
its recorded columns. It keeps newer definitions and does not copy cursors.
If neither schema identifies the named table, the job fails without deleting
it or its asset history. Check its ownership rather than retrying the drop.

Until migration completes, source loads (`kit.windowed.load` and
`kit.partitioned`), `dbt_build`, and `dbt_check` all fail
fast with `PendingMigrationError` whenever an enabled source still has an
unmigrated legacy schema, local file, or pending legacy load package.
`raw_upgrade_after_release` and
`migrate_source` also publish payload-free pending-package source names to
`ANALYTICS_MIGRATION_STATUS_FILE` when set so `transformations` can fail fast
without reading `ingestion-state`. Named connections whose name collides with a
toolkit source name, a listed or previously published pipe, another enabled connection, or
another enabled connection's canonical target name are skipped by automatic
migration rather than guessed. If two enabled sources claim the same legacy
schema or local file, neither moves it.

## Contract record

`tests/fixtures/contract.json` is ingestion's part of the repository's
`contract.json`: the coverage relation, the tagged jobs with their run
settings, each source's settings file and, under `secrets_folder.forms`, the
form for each file a person may fill in. `secrets_folder.encryption`
describes the [encrypted representation](../../docs/encrypted-source-settings.md)
of the same settings. `tests/test_contract.py` keeps it
equal to the code. After a deliberate change, review the diff and regenerate:

```sh
UPDATE_CONTRACT=1 uv run pytest tests/test_contract.py
python3 ../../scripts/contract.py --write
```

## Settings forms

Each connector's `source_declaration.py` declares each settings file a person may
fill in from a form, such as Dipper's key form
([ADR 0047](../../docs/adrs/0047-describe-each-settings-file-a-person-fills-in.md)):
its fields, which are secret, the pattern a value must match and the hosts
the loader sends the values to. The loader reads its file through the
declaration. Which BigQuery and Snowflake tables and which sheet tabs to read
are in `client.yaml`, not in the files.

## Raw schema snapshots

`tests/fixtures/raw_schema/<source>.json` lists every raw table a source
declares, with each column's dlt type and nullability. Shopify inventory
also includes dlt's own `_dlt_loads` schema because staging reads the time
of each completed batch. Every Shopify source
(from each model module's `TABLES`) and Loop Returns have one;
`tests/test_raw_schema.py` builds each from
`analytics_ingestion.declared_columns`, keeps it equal to the declarations and
fails when a Shopify model module has no snapshot. It also writes
`tests/fixtures/raw_schema_sources.json`, which names each source's snapshot
for the repository check, and `tests/fixtures/raw_schema_names.json`, which
lists each current schema and every earlier name. Regenerating keeps the
earlier names. The test requires a migration for each earlier name except
the specific pre-2.1 names retired in `tests/test_raw_schema.py`. Review the
diff and regenerate after a deliberate change with:

```sh
UPDATE_RAW_SCHEMA_SNAPSHOT=1 uv run pytest tests/test_raw_schema.py
```

The repository check `scripts/raw_columns.py` (run by
`scripts/platform ci check` and `local check`) compares the snapshots' column
names with the transformations source-field inventory, which the model checks
keep equal to the dbt source declarations. For each table a dbt source
declares, the names must match exactly, apart from dlt's `_dlt_*` columns, so
add or remove a raw column on both sides in one change. It covers the
`shopify_orders`, `shopify_customers`, `shopify_products`,
`shopify_inventory`, `shopify_sessions`, `shopify_landing_pages`,
`shopify_costs`, `shopify_inventory_history`, `shopify_gift_cards`,
`shopify_store_credit_summaries`, `shopify_store_credit_transactions`,
`shopify_subscriptions` and `loop_returns` dbt sources.
BigQuery, Snowflake and Google Sheets connections have no toolkit dbt sources. A new dbt source fails the check until it is mapped
to a snapshot or listed as not covered in the script.
