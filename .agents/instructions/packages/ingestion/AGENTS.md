# Ingestion agent instructions

Scope: `packages/ingestion/`. Inherit the root and parent-folder agent instructions.

Owns source extraction and loading, ingestion state and recovery, and its code location.
Start with `packages/ingestion/README.md` and the local project configuration.
Each source's behaviour is on its own page in `packages/ingestion/docs/sources/`;
update that page with the source, and add a page for a new source
(`docs/adding-a-source.md`).

Enforce `engineering-standards.md#freshness-ownership`: source/loader code owns
mechanics, progress and timing evidence. Keep business freshness expectations,
thresholds and verdicts out of it. Dagster definitions in this package follow
orchestration ownership and consume transformation-owned freshness contracts.

## Commands

- `scripts/platform local check ingestion` runs this package's checks.
- `scripts/platform local dg ingestion <arguments>` runs `dg` against this project,
  for example `list defs`.

## Pipeline shape

Every source follows ADR 0058. A source module builds a
`kit.windowed.WindowedSource`: a manifest of `Table`s (key, and filter field
or snapshot) and `read(env, start, end)`, dlt resources for that window;
prefer a `rest_api` config. Callers use `kit.windowed.load`. A source imports
no orchestrator (`tests/test_source_boundary.py`) and keeps no cursors,
lookbacks, reconciliation, checkpoints, backfills, jobs, schedules or
client-specific code; client settings arrive as arguments.

`kit.partitioned` and `defs/` are the reference Dagster consumer, built only
on the manifest and `load`: one asset per table, daily partitions for
windowed tables, unpartitioned assets for snapshot tables, retries and
schedules. Loop Returns (`loop_returns/source.py`,
`defs/loop_returns.py`) is the reference. Sources not yet moved keep their
loaders; migrate one per pull request and take it off the boundary
test's `NOT_YET_MOVED` list.

Keep pipeline identities and state directories explicit. Add sources through
the dlt integration after defining their extraction and recovery contracts.
`scaffold_check` is an infrastructure diagnostic, not a data asset.
