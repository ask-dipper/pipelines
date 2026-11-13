# Roadmap

Updated 2026-11-12.

## Goal

A reliable, reusable set of data pipelines for common direct-to-consumer (D2C)
sources. It runs in Docker on one server per brand and uses open-source tools,
so a brand pays only for compute and, if it chooses Snowflake, warehouse usage.

The toolkit loads each source, cleans it into staging models, schedules the
work and checks its quality. It does not build metrics, dashboards or
business-question marts
([ADR 0039](docs/adrs/0039-focus-the-toolkit-on-source-pipelines.md)). Each
brand or project that uses it has a small **client repository** that pins a
toolkit version and holds its own configuration and custom models
([ADR 0030](docs/adrs/0030-ship-a-toolkit-with-one-deployment-per-client.md)).

| Concern | Tool | Decision |
| --- | --- | --- |
| Serving warehouse | DuckLake (default) or Snowflake, per client | [0038](docs/adrs/0038-serve-each-client-from-ducklake-or-snowflake.md) |
| Local development | DuckDB | [0028](docs/adrs/0028-develop-locally-before-shared-snowflake-release.md), [0029](docs/adrs/0029-load-every-source-into-local-duckdb.md) |
| Ingestion | dlt | [0017](docs/adrs/0017-ingest-data-with-dlt.md) |
| Orchestration | Dagster | [0012](docs/adrs/0012-orchestrate-assets-with-dagster.md) |
| Transformation | dbt Core | [0013](docs/adrs/0013-transform-data-with-dbt-core.md), [0037](docs/adrs/0037-build-marts-in-place-in-the-serving-warehouse.md) |
| Data quality | Elementary (open source) | [0033](docs/adrs/0033-check-data-quality-with-elementary.md) |
| Reverse ETL | dlt custom destinations | [0035](docs/adrs/0035-send-data-to-operational-tools-with-dlt.md) |
| Secrets | Environment files; no secret manager in the repo | [0032](docs/adrs/0032-read-secrets-from-environment-files.md) |
| Releases | Pinned toolkit versions, one client upgrade at a time | [0036](docs/adrs/0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md) |

The project has one real client so far.

## Where the repository stands

- Containers, Dagster code locations, dlt loaders and package checks work locally.
- Connectors exist for Shopify orders and customers, Loop Returns, Impact
  Radius, GoodDay inventory and Google Sheets. All stay in the toolkit.
- dbt holds only raw sources and staging models. Cube was removed under
  ADR 0039; there is no metrics or dashboard layer.
- Phase 2 split the toolkit from its clients. Each client repository keeps a
  `client.yaml`, an `.env` file and its own dbt models, and pins a toolkit
  version. The sample client in `examples/sample-client` builds on the toolkit
  images and passes its checks offline. Every source reads its credentials from
  one folder of JSON files, one per system, such as `shopify.json`.
- `client.yaml` chooses DuckLake or Snowflake, and the loaders and dbt follow
  it. Containers are not yet wired with warehouse credentials, so no live load
  has run outside a developer machine.
- There is no server deployment, Elementary or reverse ETL.

## Phases

Each phase ends with a check that a person can run. Work one phase at a time
unless a later item is independent and small.

### Phase 1: Strip back to the core (done)

Remove brand-specific and superseded code so the toolkit starts from raw loads
and staging models.

- Remove all dbt marts and intermediate models under
  `packages/transformations/dbt/models/marts/` and `models/intermediate/`, their
  mart-contract snapshots, Cube exposures, and the Cube models in
  `packages/metrics/model/`.
- Retire the specs that define those marts: Shopify order marts, order payment
  eligibility and new/repeat customer mix.
- Review each staging model: keep renames, types, keys and provenance; move any
  business rule out.
- Remove the publication mechanism (`publication.py`, `development_publication.py`
  and related checks) under ADR 0037, and the "publication group" glossary term and
  standards.
- Remove `deploy/secrets/` and every 1Password instruction under ADR 0032. Each
  service validates its required environment variables at startup.
- Leave Cube running with an empty or placeholder model so its smoke check still
  passes. (ADR 0039 later removed Cube entirely.)

**Done when** `./scripts/platform local check` passes with only raw and staging
models, and no file mentions 1Password.

### Phase 2: Split the toolkit from the client (done)

- Define the client config file: enabled sources, warehouse, schedules,
  reporting time zone and alert channels.
- Decide and build how a client repository adds dbt models on top of the
  toolkit's. (Cube definitions were dropped under ADR 0039.)
- Document every environment variable and mounted file each service needs.
- Publish versioned toolkit images under ADR 0036.
- Create a sample client repository with fixtures.

**Done when** the sample client builds against a pinned toolkit version and
passes its checks offline.

### Phase 3: Serve from DuckLake or Snowflake

- One `warehouse` setting in `client.yaml` drives dlt and dbt. *(done)*
- DuckLake support in the loaders and the dbt profile, with a Postgres catalog
  and a data folder on the server. *(done)*
- A `development` target in `scripts/platform` that wires DuckLake into Compose
  and the Dagster run containers, with the catalog in the stack's Postgres and
  the DuckDB `ducklake` and `postgres` extensions installed in the images.
  *(done)*
- Wire Snowflake credentials into the `development` target.
- Keep dbt tests running on both DuckDB and Snowflake adapters.

**Done when** the sample client loads and builds on a DuckLake development
target with a Postgres catalog, and on a Snowflake development target.

### Phase 4: Run the first client on a server

- Compose deployment for one server: Caddy with HTTPS, Postgres (separate
  databases for Dagster and the DuckLake catalog), Dagster, and the lake's
  data folder.
- Nightly backups of Postgres and the lake's data folder, taken together, with
  a tested restore.
- Turn on the client's Shopify and Loop Returns sources with their schedules.
- Update the "Current stage" section of `AGENTS.md`, because the client becomes the
  first real deployment.

**Done when** a fresh server goes from nothing to a scheduled Shopify run with
one documented command, and a restore from backup brings back the lake.

### Phase 5: Data quality with Elementary

- Add the Elementary dbt package and prove it on DuckDB, DuckLake and Snowflake.
- Volume checks on every enabled source; schema-change checks on staging.
  Freshness thresholds stay out of the toolkit; a client adds them when a
  business relies on the data.
- Dagster runs `edr` after each scheduled build to send Slack alerts and rebuild
  the report, served behind Caddy.

**Done when** a deliberately broken source on the client's development target, such
as an unexpected schema change, raises a Slack alert and shows in the report.

### Phase 6: Grow the source library

- Sources, in rough priority: Klaviyo, Meta Ads, Google Ads, GA4, Recharge or
  Stripe, Amazon Seller, TikTok Ads. Use dlt verified sources where they fit.
- Each source loads incrementally, recovers from a failed load, and has
  staging models with keys, types and personal-data classification.

**Done when** each new source has offline fixtures, staging models, docs and
tests on both adapters, and is switched on for at least one client.

### Phase 7: Reverse ETL

- dlt custom destinations run as Dagster assets, with dry-run mode and recorded
  API responses for offline tests.
- First syncs: Klaviyo profile properties and segments, then Meta conversions.

**Done when** a Klaviyo sync for the client runs on schedule, repeats without
duplicates, and its dry run matches its real run.

## Not planned

These leave the roadmap under ADR 0039. A client may build them on top of the
toolkit, and a later decision record can bring them back.

- A metrics layer such as Cube, and dashboards such as Metabase.
- Generic marts: orders, customers, cohorts and lifetime value, blended ad cost
  per new customer, contribution margin.
- Business-question outcomes, such as the client's sales overview.
