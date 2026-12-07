# Ingestion agent instructions

Scope: `packages/ingestion/`. Inherit the root and parent-folder agent instructions.

Owns source extraction and loading, ingestion state and recovery, and its code location.
Start with `packages/ingestion/README.md` and the local project configuration.
Each source's behaviour is on its own page in `packages/ingestion/docs/sources/`;
update that page with the source, and add a page for a new source
(`docs/adding-a-source.md`).

Enforce `engineering-standards.md#freshness-ownership`: source/loader code owns
reads, pagination and load outcomes. The Dagster consumer tracks progress,
plans windows and publishes coverage. Client schedules are not freshness targets.

## Commands

- `scripts/platform local check ingestion` runs this package's checks.
- `scripts/platform local dg ingestion <arguments>` runs `dg` against this project,
  for example `list defs`.

## Pipeline shape

Every source follows ADR 0058. A source module builds a
`kit.windowed.WindowedSource`: a manifest of `Table`s (key, and filter field
or snapshot) and `read(env, start, end)`, dlt resources for that window;
prefer a `rest_api` config with each list a `kit.rest.TableSpec`, its
columns a `kit.schema.Fields`. Callers use `kit.windowed.load`. A source
imports no orchestrator (`tests/test_source_boundary.py`) and keeps no
cursors, lookbacks, reconciliation, checkpoints, backfills, jobs, schedules
or client-specific code; client settings arrive as arguments.

A source whose API reads whole calendar days returns
`kit.windowed.read_days(...)`, a `WindowRead`, so coverage stops at the last
day that has ended in the API's time zone; do not convert a window to days
by hand.

`kit.partitioned` and `defs/sources.py` are the reference Dagster consumer,
discovering each connector's `<connector>/source_declaration.py` (ADR 0070)
and building one asset per table, daily partitions for windowed tables,
unpartitioned assets for snapshot tables, retries and schedules. Loop Returns
(`loop_returns/source.py`, `loop_returns/source_declaration.py`) is the
reference.

Keep pipeline identities and state directories explicit. Add sources through the shared windowed loader and reference consumer.
Per-source tests cover API, windowing, normalization, merge, and error/retry paths,
not per-source `test_*_dagster.py` files or description/schema checks covered
centrally (`tests/test_source_architecture.py`, `tests/test_raw_documentation.py`,
`tests/test_raw_schema.py`).
`scaffold_check` is an infrastructure diagnostic, not a data asset.
