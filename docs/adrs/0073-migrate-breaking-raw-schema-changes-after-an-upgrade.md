# 0073: Migrate breaking raw schema changes after an upgrade

Date: 2026-12-01

## Status

Accepted by the owner on 2026-12-01, after legacy `<source>_raw` schemas broke
client `dbt_build` and `dbt_check` runs following an upgrade across
[0069](0069-give-named-connections-to-connectors.md). Extends
[0036](0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md) and
complements [0066](0066-add-declared-raw-columns-after-an-upgrade.md).

Amended by [0074](0074-run-every-after-upgrade-step-in-one-job.md): one job,
`raw_upgrade`, and one sensor, `raw_upgrade_after_release`, replace the job and
sensor named below.

## Context

Under [0036](0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md),
each client upgrades between pinned toolkit versions. A breaking change in a
new release can rename raw schemas or local DuckDB targets, as
[0069](0069-give-named-connections-to-connectors.md) unified legacy names such
as `shopify_orders_raw`, `loop_return_headers_raw`, and `raw_<connection>` into
`raw_<source>` and `raw_<source>_<connection>`.

Without an in-platform migration path, an upgraded client either fails dbt
models until an operator manually renames schemas in the warehouse, or keeps
writing to the new schema while stale legacy tables remain behind. DuckDB and
DuckLake also lack `ALTER SCHEMA ... RENAME` and `ALTER TABLE ... SET SCHEMA`,
and DuckLake refuses concurrent updates to the same ledger table.

## Decision

- **Declare renames once in `analytics_client_config`.** Each source with
  legacy raw schemas declares them on its `SourceDeclaration`
  ([0070](0070-declare-each-source-once-in-each-package.md)), and
  `analytics_client_config.migrations` pairs them with canonical target names
  (`raw_target_name`, `raw_dataset_name`). A named-connection source can
  declare `raw_<connection>` with the connection name as its old local target.
  A templated rename is skipped if its old target matches a toolkit source,
  a listed or previously published pipe, another enabled connection name, or
  another enabled source's canonical target. If enabled sources claim the same
  legacy schema or local file, neither rename runs.
- **Execute migrations automatically after an upgrade.** Ingestion registers
  `raw_migrations_run` and its 30-second `RUNNING` sensor
  `raw_migrations_after_upgrade` while `client.yaml` enables any source with
  declared renames. Each run carries the source's exclusive-resource tag so it
  never overlaps loads or `raw_columns_add`, retries up to three times per
  fingerprint, and asks for no `dbt_build` on completion. `raw_columns_after_upgrade`
  waits while `raw_migrations_run` is active for a source and rechecks declared
  columns once migration completes.
- **Copy-and-swap safely across backends.** Before any migration, ingestion
  refuses legacy state folders that still hold pending dlt load packages.
  Snowflake executes `ALTER SCHEMA ... RENAME TO ...`. DuckDB and DuckLake
  verify every schema object is a base table (rejecting views, sequences,
  non-internal functions and types, and explicit indexes), copy all base tables
  (including `_dlt_*`) with their column types, defaults, and supported
  constraints (`NOT NULL`, `PRIMARY KEY`, `UNIQUE`, `CHECK`; rejecting
  `FOREIGN KEY` constraints), verify exact row counts, columns, and constraints,
  drop the legacy schema with `CASCADE`, and append `'started'` / `'completed'`
  entries to `pipelines.raw_migrations`. Local connection file moves checkpoint
  the legacy database, record its SHA-256 receipt in
  `pipelines.raw_migration_files` alongside `'started'` in the staged copy
  before swapping, and delete the legacy file only when its digest still
  matches. Interrupted runs resume (and finalize `'completed'` receipts if
  cutover already completed) when the latest ledger status is `'started'` and
  local file receipts match; unexpected dual-schema states, unverified dual
  files, unsupported objects or constraints, and pending dlt load packages fail
  fast as `MigrationConflictError`.
- **Fail fast everywhere until migrated.** Source loads
  (`kit.windowed.load` and `kit.partitioned`), `raw_columns_add`, `dbt_build`,
  and `dbt_check` all fail fast with an actionable `PendingMigrationError`
  whenever an enabled source still has an unmigrated legacy schema (including
  local canonical connection DuckDB files without dbt sources), local
  connection DuckDB file, or pending legacy load package. Ingestion shares
  payload-free pending-package status (source names only) with transformations
  through `ANALYTICS_MIGRATION_STATUS_FILE` on the shared `artifacts` volume,
  while local dbt builds also scan `DBT_RAW_ROOT` metadata directly.

## Consequences

- Client upgrades across raw schema renames execute automatically in Dagster
  without manual SQL intervention or lost raw history, while loads and dbt
  runs refuse to split writes or read stale data before migration finishes.
- Ambiguous named-connection migrations (sharing a connection name across
  connectors or colliding with a toolkit source name) do not run automatically
  and still require operator action.
- DuckDB/DuckLake copy-and-swap rewrites tables once per migration and stores
  append-only migration receipts in `pipelines.raw_migrations` alongside
  `pipelines.coverage_records`.

## Alternatives considered

- **Require manual SQL renames or full source reloads on upgrade.** Rejected:
  error-prone across clients and slow for large historical stores.
- **Maintain runtime fallback views or dual-schema reads.** Rejected by
  [AGENTS.md](../../.agents/AGENTS.md): adds complexity and hides unmigrated
  state instead of completing the breaking change cleanly.
- **Run migrations inside Compose startup before Dagster.** Rejected for the
  same reason as [0066](0066-add-declared-raw-columns-after-an-upgrade.md):
  runs outside Dagster cannot serialize against loads or run on remote
  deployments.
