# Dagster control plane

Owns the independent control-plane dependency project, instance configuration,
and registration of the ingestion and transformation code locations.

`dagster.yaml` uses PostgreSQL metadata storage, a queued run coordinator, and
DockerRunLauncher. Each run uses its code location's image, a non-root user,
bounded memory/CPU, and a fresh temporary directory. Only the webserver and
daemon receive the Docker socket. Code-location container contexts declare the
volumes and additional environment values their runs receive.

The instance runs one run at a time on a DuckDB target, because its runs share
a working file, and four on DuckLake and Snowflake targets, so loads of
different sources, a build and a check of a draft run together
([ADR 0057](../../docs/adrs/0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md),
[ADR 0059](../../docs/adrs/0059-run-ducklake-loads-together.md)).
`max_concurrent_runs` reads `ANALYTICS_MAX_CONCURRENT_RUNS`, which Compose sets
for the target's warehouse. Every process that opens the instance reads it, so
the code locations have it and the run launcher passes it to each run. Raising
it requires a measured, reviewed change.

Every job but the diagnostic declares a lane, the `analytics/run-lane` run
tag: `work` for loads, history, reconciliation, builds and docs, and `check`
for `source_check` and `dbt_check`. The queued coordinator admits three work
runs and one check, so long loads never hold every place against a check, and
two checks take turns.

Jobs that share writable state declare the `analytics/exclusive-resource` run
tag with the same value. The queued coordinator admits only one run per unique
resource value, including named jobs launched manually, so the rule still holds
where the instance has room for several. The dbt build and the docs job share
the value `dbt_project`. Declare
these tags in the owning package; instance configuration stays source-agnostic.
Use the existing queue priorities to choose the next waiting run; running work
is not preempted. Long snapshots can still delay other runs.

Dagster is the only entry point for Shopify loads, so the shared tag on its
load and reconcile jobs is what keeps them from writing the same tables at
once. A package that adds an entry point outside Dagster must protect its state
itself, as required by
[ADR 0021](../../docs/adrs/0021-run-data-changes-as-orchestrated-pipeline-work.md).

Smoke checks exercise the installed coordinator's configuration and admission
counter in both control services without connecting to storage or launching
runs. The webserver then runs `smoke-dagster.py` against its own GraphQL API:
it waits for both code locations to load, launches `scaffold_check` in each
and `dbt_docs` in transformations, and checks that the docs site requires its
password and serves the pages that job wrote. Artifacts and compute logs use
the persistent artifacts volume.

Every exact pin that more than one Python project declares, Dagster's
included, must match; `scripts/check-versions.sh` verifies this before package
checks. SQLAlchemy is pinned to 2.0.54 because Dagster 1.13.25's storage failed
under 2.1 during actual run submission.

Before a Dagster upgrade that migrates metadata storage, back up the PostgreSQL
volume and drain queued and running jobs.

```sh
./scripts/platform local up
./scripts/platform local smoke
```

See [code-location isolation](../../docs/adrs/0003-isolate-dagster-code-locations.md)
and [isolated run containers](../../docs/adrs/0004-launch-dagster-runs-in-isolated-containers.md).
