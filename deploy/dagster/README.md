# Dagster control plane

Owns the independent control-plane dependency project, instance configuration,
and registration of the ingestion and transformation code locations.

Each instance file, `instances/<kind>/dagster.yaml`, uses PostgreSQL metadata storage, a queued run coordinator, and
DockerRunLauncher. Each run uses its code location's image, a non-root user,
bounded memory/CPU, and a fresh temporary directory. Only the webserver and
daemon receive the Docker socket. Code-location container contexts declare the
volumes and additional environment values their runs receive.

There is one instance per kind of warehouse, and they differ only in their run
limits. `instance.yaml` holds the settings once and
`scripts/dagster_instances.py` holds each instance's limit;
`python3 scripts/dagster_instances.py --write` builds the instance files, and
the repository check fails when they differ ([ADR 0060](../../docs/adrs/0060-check-a-drafts-rules-beside-any-run.md)).
`instances/duckdb/` admits one run that opens the warehouse at a time, because
a DuckDB target's runs share a working file. `instances/concurrent-writers/`,
for DuckLake, MotherDuck and Snowflake, admits four, so loads of different sources, a
build and a check of a draft run together
([ADR 0057](../../docs/adrs/0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md),
[ADR 0059](../../docs/adrs/0059-run-ducklake-loads-together.md)). Both admit
one rules check beside those runs. Compose sets `DAGSTER_HOME` to the target's
instance. Every process that opens the instance reads it, so the code
locations have it and the run launcher passes it to each run. Raising a limit
requires a measured, reviewed change.

The offline instance tests compare each concurrency limit with the tags in
`analytics_client_config.run_tags`. The control plane installs that package
so `check-concurrency.py` can exercise the coordinator with the same tags as
the jobs.

Every job but the diagnostic declares a lane, the `analytics/run-lane` run
tag: `work` for warehouse changes such as loads, history trims, builds, docs,
`source_drop`, `dbt_model_drop`, `lake_maintenance` and `lake_compaction`, `check` for `source_check`, `raw_look`, `google_sheets_tabs`, `bigquery_estimate`, `dbt_check` and
the drops of their scratch (`source_check_drop`, `dbt_check_drop`), and
`rules` for parse-only checks, including `dbt_rules` and `dbt_staging_owners`. The queued coordinator admits three work runs, one
check and one rules check, so long loads never hold every place against a
check, and two checks take turns.
Jobs in `work` and `check` also carry `analytics/uses-warehouse: true`, which
the instance limits to the warehouse's writers; `dbt_rules` only parses, so it
opens no warehouse and runs beside a load even on DuckDB.

Run monitoring stops a run past its `dagster/max_runtime` tag, and a run
without one after 6 hours (`max_runtime_seconds`), such as a backfill started
from an asset. Lake maintenance deletes a DuckLake file only once it is older
than the longest of these limits plus an hour
([ADR 0078](../../docs/adrs/0078-keep-a-week-of-ducklake-history.md)), so a
job's limit is part of that guarantee.

Jobs that share writable state declare the `analytics/exclusive-resource` run
tag with the same value. The queued coordinator admits only one run per unique
resource value, including named jobs launched manually, so the rule still holds
where the instance has room for several. The dbt build, the docs job,
`dbt_model_drop`, `source_drop` and `lake_maintenance` share the value
`dbt_project`, so no build can replace a staging relation between the
ownership check and deletion, or commit while old snapshots expire. Declare
these tags in the owning package; instance configuration stays source-agnostic.
Use the existing queue priorities to choose the next waiting run; running work
is not preempted. Long snapshots can still delay other runs.

In this stack the queued coordinator serializes competing Shopify loads.
The source itself takes a window and tables and holds no Dagster lock; an
independent caller must serialize its own writes
([ADR 0058](../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).

Smoke checks exercise the installed coordinator's configuration and admission
counter in both control services without connecting to storage or launching
runs. The webserver then runs `smoke-dagster.py` against its own GraphQL API:
it waits for both code locations to load, launches `scaffold_check` in each
and `dbt_docs` in transformations, and checks that the docs site requires its
password and serves the pages that job wrote. Artifacts and compute logs use
the persistent artifacts volume.

Every exact pin that more than one Python project declares, Dagster's
included, must match; `scripts/check-versions.sh` verifies this before package
checks. `sh scripts/pin.sh <name> <version>` changes a pin in every project
that declares it and relocks them. SQLAlchemy is pinned to 2.0.54 because Dagster 1.13.25's storage failed
under 2.1 during actual run submission.

Before a Dagster upgrade that migrates metadata storage, back up the PostgreSQL
volume and drain queued and running jobs.

```sh
./scripts/platform local up
./scripts/platform local smoke
```

See [code-location isolation](../../docs/adrs/0003-isolate-dagster-code-locations.md)
and [isolated run containers](../../docs/adrs/0004-launch-dagster-runs-in-isolated-containers.md).
