# Roadmap

Updated 2026-11-23.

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

## Current focus: raw data pipelines and their staging

Set by the owner on 2026-11-12 and widened on 2026-11-16. Work goes into
loading raw data and, again, into the staging models and published records a
reader of the warehouse relies on.

Staging work has resumed. On 2026-11-16 the owner decided that all loading and
staging for the toolkit's clients happens here, and nowhere else. A client's
own models read the toolkit's staging tables, never raw tables, so staging for
a loaded source can no longer wait. The toolkit still builds no marts, metrics
or dashboards (ADR 0039).

- **Active now:** raw loading for Phase 6. Dropping street addresses and
  phone numbers at load was skipped.
- **Done from the
  [tracking issue](https://github.com/ask-dipper/pipelines/issues/57):**
  building a client's own dbt project after its loads
  ([ADR 0044](docs/adrs/0044-build-a-clients-dbt-project-after-its-loads.md)),
  published coverage, jobs marked as safe to start
  by hand, a contract file with each release, staging for what Shopify marts
  read, for Klaviyo's account and metric definitions, for TikTok Ads, Google Ads
  and Meta Ads, and the Shopify loading options (sale costs and a lookback that
  compares before it reads).
- **Evidence:** a raw pipeline or staging model is proven on local DuckDB
  with offline fixtures, plus a read against the live source where
  credentials exist. It does not need to reach a serving warehouse yet
  ([delivery policy](docs/delivery-policy.md#current-focus-raw-reliable-and-staged)).
- **Paused, not dropped:** the rest of Phase 3 (Snowflake credentials in the
  containers and remaining warehouse acceptance), Phase 4 (server deployment),
  Phase 5 (Elementary) and Phase 7 (reverse ETL).
- **Kept open:** `client.yaml`, the client repository split and the choice of
  DuckLake or Snowflake stay as built. New raw pipelines use the shared
  ingestion target and take their switches and schedules from `client.yaml`,
  so later phases need no rework.

The reporting layer stays out of the toolkit under ADR 0039.

## Where the repository stands

- Containers, Dagster code locations, dlt loaders and package checks work locally.
- Connectors exist for Shopify orders, customers, products, inventory,
  discounts, sessions and landing pages, Loop Returns, Impact Radius,
  Klaviyo account and metrics, Roster, Gorgias, Northbeam, TikTok Ads, Google Ads, Meta Ads, GA4
  daily reports, Google Sheets, BigQuery tables, such as GoodDay inventory, and
  Snowflake tables and data shares, such as Heap's export,
  each windowed on a column or read in full as a snapshot. GA4 and Snowflake
  have not had a live read yet.
  All stay in the toolkit.
- Shopify order history loads up to seven reporting-zone days per run.
  Readers split large windows by order count to balance busy sales periods.
- Shopify catalog and inventory load as snapshots of what Shopify has now.
  Inventory covers locations, items, stock levels, transfers and shipments;
  its configurable hourly schedule is stopped by default.
- Shopify discounts load by the day they were updated, each with every
  redeem code, so an order's code joins to the deal it stood for. A
  configurable daily refresh is stopped by default.
- Shopify sale costs, the cost of goods recorded for each sale when it sold,
  load by shop-local day like sessions and have a staging model; no live
  read yet.
- Shopify gift card, store credit and subscription reports, and each store
  credit transaction, load by shop-local day the same way, each with a
  staging model; no live read yet.
- Klaviyo, on the ADR 0058 interface, loads every event with its
  attributions, the profiles behind conversions and daily flow performance
  by day, and its definitions, list and segment membership and campaign
  performance as snapshots, each with a staging model. A day of conversion events, profiles and flow figures
  loaded live in about 8 minutes; the membership sweep of a large account
  takes over an hour, so a consumer reads it less often.
- Roster loads attributions, referral rewards and clicks by day and contacts
  as a snapshot, each with a staging model; Roster's delete events leave
  deleted attributions and rewards out of staging. Ported
  from a standalone proof that ran against the live API; the port itself has
  only run against offline fixtures.
- Gorgias loads tickets, messages, customers, events and surveys by day and
  users, teams and tags as snapshots, each with a staging model; staging
  resolves merges, Gorgias's only deletes, and takes survey answers from
  events. Proven live on local DuckDB; not yet on DuckLake or Snowflake.
- Shopify sessions and landing pages replace complete shop-local days, with
  independent schedules, daily history loads and bounded gap recovery.
  Schedules start stopped; each has a staging model.
- Shopify products, collections and publications load as snapshots, read
  whole by every run on the ADR 0058 interface, and stage as Shopify has
  them now. Inventory items are staged at their current version, with a flag
  for records Shopify no longer has.
- Shopify orders load on the ADR 0058 interface, by the day each order was
  updated, with an `order_ids` snapshot that removes deleted orders. A
  five-minute refresh reads only the orders changed since its last read;
  no live read yet.
- dbt holds only raw sources and staging models. Cube was removed under
  ADR 0039; there is no metrics or dashboard layer. A `dbt_build` job builds
  a client's dbt project, its own models included, and with
  `dbt.build_after_loads` a sensor starts it after loads.
- Every source publishes how far its raw data is
  complete, one row per source in `pipelines.coverage`
  ([ADR 0041](docs/adrs/0041-publish-source-coverage-from-ingestion.md)).
  It is proven on local DuckDB and on DuckLake with a file catalog and with
  a Postgres catalog, not yet on Snowflake.
- `contract.json` lists what users may rely on, a check keeps it equal to
  the code, and load jobs that are safe to start by hand carry a tag
  ([ADR 0042](docs/adrs/0042-ship-a-contract-with-each-release.md)).
- Phase 2 split the toolkit from its clients. Each client repository keeps a
  `client.yaml`, an `.env` file and its own dbt models, and pins a toolkit
  version. The sample client in `examples/sample-client` builds on the toolkit
  images and passes its checks offline. Every source reads its credentials from
  one folder of JSON files, one per system, such as `shopify.json`.
- `client.yaml` chooses DuckLake or Snowflake, and the loaders and dbt follow
  it. The local development stack runs DuckLake with a Postgres catalog and
  has loaded a real Shopify day. It can also run a Snowflake client, and a
  read-only catalog login lets a reader outside the stack, such as Dipper,
  read a DuckLake. Full Snowflake warehouse acceptance remains unfinished. No
  live load has run outside a developer machine.
- A client's own pipes live in its repository as dlt REST API settings in
  `pipes/`, with optional Python resources that run in a process of their own.
  A draft is checked in a scratch dataset; a pipe listed in `client.yaml`
  gets a load job and a schedule, and a failed run says which step and
  resource failed and what the API answered (ADRs
  [0049](docs/adrs/0049-run-a-clients-own-pipes-from-its-repository.md) to
  [0051](docs/adrs/0051-run-a-pipes-python-in-a-process-of-its-own.md),
  [0056](docs/adrs/0056-say-why-a-pipes-run-failed.md)).
- dbt jobs read the client's project from its repository's `transform/`
  folder, and `dbt_check` builds a draft in a scratch namespace
  ([0045](docs/adrs/0045-let-dbt-jobs-read-the-client-project-from-its-repository.md),
  [0052](docs/adrs/0052-keep-a-clients-dbt-project-in-transform.md)).
- Runs queue in lanes, one run per lane. On Snowflake a check runs beside a
  load, and loads of different sources run together
  ([0054](docs/adrs/0054-run-a-check-beside-a-load-where-the-warehouse-allows.md),
  [0057](docs/adrs/0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md)).
  A load logs its progress while it runs.
- `raw_look` reads a raw dataset's tables, columns and a few rows
  ([0055](docs/adrs/0055-look-at-a-raw-dataset-through-a-job.md)).
- `google_sheets_tabs` lists a spreadsheet's tabs, each by ID and title, and
  `google_sheets_tab_drop` deletes the table one tab loaded
  ([0068](docs/adrs/0068-name-a-google-sheets-tab-by-its-id.md)).
- [Dipper](https://github.com/ask-dipper/dipper) drives all of the above for
  a client: turning sources and pipes on, schedules, loads and dbt checks.
- There is no server deployment, Elementary or reverse ETL.

## Phases

Each phase ends with a check that a person can run. Phase numbers are stable
names, not the working order; the current focus above says which phase is
active.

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

### Phase 3: Serve from DuckLake or Snowflake (remaining wiring paused)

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

### Phase 4: Run the first client on a server (paused)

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

### Phase 5: Data quality with Elementary (paused)

- Add the Elementary dbt package and prove it on DuckDB, DuckLake and Snowflake.
- Volume checks on every enabled source; schema-change checks on staging.
  Freshness thresholds stay out of the toolkit; a client adds them when a
  business relies on the data.
- Dagster runs `edr` after each scheduled build to send Slack alerts and rebuild
  the report, served behind Caddy.

**Done when** a deliberately broken source on the client's development target, such
as an unexpected schema change, raises a Slack alert and shows in the report.

### Phase 6: Grow the source library (active)

- First, comprehensive Shopify raw data beyond orders and customers. Products,
  variants, collections and publications load, as do inventory locations,
  items, levels, transfers and shipments, and code and automatic discounts
  with their redeem codes. Continue with the remaining entity
  groups in the Shopify coverage issue; purchase orders still need additional
  API access.
- Then new sources, in rough priority: Klaviyo, Meta Ads, Google Ads, GA4,
  Recharge or Stripe, Amazon Seller, TikTok Ads. Use dlt verified sources where
  they fit.
- Each source loads incrementally, recovers from a failed load, and describes
  every raw table and column.
- Staging models with keys, types and personal-data classification for each
  loaded source, starting with what Shopify marts read, then Klaviyo, then
  one ads platform. A scheduled run for a client comes later.

**Done for the current focus when** each source has offline fixtures, raw
table documentation, a Dagster asset with a schedule a client can set, a
passing load into local DuckDB, and staging models that pass on DuckDB.

**Fully done when** each source also has staging models with tests on both
adapters, and is switched on for at least one client.

### Phase 7: Reverse ETL (paused)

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
