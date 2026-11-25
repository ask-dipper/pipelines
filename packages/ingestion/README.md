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

## Pages

| Page | What it covers |
| --- | --- |
| [Client configuration](docs/client-configuration.md) | The `client.yaml` blocks each source reads, schedules and lanes |
| [A client's own pipes](docs/pipes.md) | Pipes a client keeps in its repository: checks, loads, Python resources |
| [Adding a source](docs/adding-a-source.md) | Everything a new source needs, in order |

[Getting source credentials](docs/credentials/README.md) says where each
settings file goes and how to get what goes in it.

Each source has a page of its own in `docs/sources/`:

- [Shopify orders](docs/sources/shopify-orders.md)
- [Shopify customers](docs/sources/shopify-customers.md)
- [Shopify products](docs/sources/shopify-products.md)
- [Shopify inventory](docs/sources/shopify-inventory.md)
- [Shopify sessions, landing pages, sale costs, inventory history, gift cards, store credit and subscriptions](docs/sources/shopify-sessions.md)
- [Shopify discounts](docs/sources/shopify-discounts.md)
- [Loop Returns headers](docs/sources/loop-returns.md)
- [GA4 reports](docs/sources/ga4.md)
- [Impact Radius actions](docs/sources/impact-radius.md)
- [TikTok Ads](docs/sources/tiktok-ads.md)
- [Klaviyo](docs/sources/klaviyo.md)
- [Roster](docs/sources/roster.md)
- [Google Ads](docs/sources/google-ads.md)
- [Meta Ads](docs/sources/meta-ads.md)
- [BigQuery tables](docs/sources/bigquery.md)
- [Google Sheets captures](docs/sources/google-sheets.md)

## Published coverage

Every source records how far its raw data is complete in `pipelines.coverage`,
one table in the warehouse beside the raw schemas, with one row per source
([ADR 0041](../../docs/adrs/0041-publish-source-coverage-from-ingestion.md)).

| Column | Meaning |
| --- | --- |
| `source` | The source, such as `shopify.orders` |
| `complete_until` | UTC instant. Every change the source made before it is loaded |
| `recorded_at` | UTC instant the source last published |

`complete_until` is not the newest row's time or the time a run finished. A
shop with no orders since Monday is still complete until a few minutes ago,
and a run that is catching up on history is complete only as far as it has
read. It says nothing about history before the source's configured start.

`kit.coverage.publish` writes the row. A source calls it after the loads its
claim describes have completed, and it refuses while a load package is
pending, so a row never claims data that is not there. A run that fails
leaves the earlier row. A row only moves forward, so rereading an older
window changes nothing. The record is written after the load, not inside it,
because a dlt load is not one transaction on DuckLake or Snowflake.

`pipelines.coverage` is a view. Each publish appends one row to
`pipelines.coverage_records`, and the view shows the furthest claim per
source. Sources publish at the same time, and DuckLake refuses concurrent
updates of one table; appends never conflict. Read the view, not the records.

| `source` | A run publishes | `complete_until` |
| --- | --- | --- |
| `shopify.orders`, `shopify.customers` | On `refresh`; customers also on `sweep` | The window's end less the two-minute lag |
| `shopify.products`, `shopify.discounts` | On `refresh` and `sweep` | The same, for the entity that is least complete |
| `shopify.inventory` | Every run | The sweep's end less the lag, for the entity that is least complete |
| `shopify.sessions`, `shopify.landing_pages`, `shopify.costs`, `shopify.inventory_history`, `shopify.gift_cards`, `shopify.store_credit_summaries`, `shopify.store_credit_transactions`, `shopify.subscriptions` | On a refresh, not a single day | The run's end, or the start of the oldest closed day still missing |
| `klaviyo` | Every sweep of every Klaviyo table | When the sweep started |
| `klaviyo.activity` | A `klaviyo_activity_load` of recent days, not requested days | The end of the last day read, or when the run started if that day is today |
| `roster` | A routine `roster_load`, not requested days or a reread | When the run started |
| `tiktok_ads`, `google_ads`, `meta_ads` | Every run that reads a report | The end of the last report day read, or when the run started if that day is today |
| `ga4` | Every run that reads a day | The end of yesterday in the property's time zone |
| `bigquery.<connection>` | Every run | When the run started |
| `google_sheets` | Every run | When the run started |
| `loop_returns` | Every run once every earlier day has loaded | The window's end, never after the run started |

The Shopify rules live once, in `shopify.load_cycle`. A lookback, a history
load and a re-extraction reread one window, so they publish nothing. A
rejected record does not hold the row back: the run read its whole window, and
the `open_rejects` check warns while a reject is open and fails after 24
hours. Report days follow `kit.window.complete_until`.
TikTok Ads and Google Ads take a report day to end in `reporting_time_zone`,
as their loads do for "today".

Impact Radius publishes nothing. It runs by hand over the last window before
the run, so nothing shows that two runs left no gap between them.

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
load on a new kind of warehouse. Nothing prunes `coverage_records` yet.

## Jobs that may be started by hand

A job that a person or an outside tool may start carries the tag
`analytics/startable: "true"` (`analytics_client_config.run_tags.STARTABLE`,
[ADR 0042](../../docs/adrs/0042-ship-a-contract-with-each-release.md)).
Dagster's API reports each job's tags, description and run settings, so a
tool can list the tagged jobs and build a run without knowing the toolkit.

| Tagged | Jobs |
| --- | --- |
| Yes | Every source's load: `<source>_dlt_load` for Shopify, `loop_returns_load`, and each kit source's job, such as `klaviyo_load`, `klaviyo_activity_load` or `bigquery_<connection>_load` |
| No | `shopify_orders_reconcile_counts`, `shopify_customers_reconcile` and `roster_reread`, which mark or purge records; the `*_history` jobs, which need a partition; `scaffold_check` |

A tagged job is a load that is safe to repeat. Every tagged job has a
description, and each of its run settings has one. A source that `client.yaml`
does not list registers no job. `tests/test_contract.py` holds the list.

## Contract record

`tests/fixtures/contract.json` is ingestion's part of the repository's
`contract.json`: the coverage relation, the tagged jobs with their run
settings, each source's settings file and, under `secrets_folder.forms`, the
form for each file a person may fill in. `tests/test_contract.py` keeps it
equal to the code. After a deliberate change, review the diff and regenerate:

```sh
UPDATE_CONTRACT=1 uv run pytest tests/test_contract.py
python3 ../../scripts/contract.py --write
```

## Settings forms

`analytics_ingestion.settings_forms` declares each settings file a person may
fill in from a form, such as Dipper's key form
([ADR 0047](../../docs/adrs/0047-describe-each-settings-file-a-person-fills-in.md)):
its fields, which are secret, the pattern a value must match and the hosts
the loader sends the values to. The loader reads its file through the
declaration. BigQuery's and Google Sheets' files also list tables and tabs, so
they have no form.

## Raw schema snapshots

`tests/fixtures/raw_schema/<source>.json` lists every raw table a source
declares, with each column's dlt type and nullability. Every Shopify source
(from each model module's `TABLES`) and Loop Returns have one;
`tests/test_raw_schema.py` keeps each equal to the declarations and fails when
a Shopify model module has no snapshot. Review the diff and regenerate after a
deliberate change with:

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
`shopify_subscriptions` and `loop_return_headers` dbt sources.
GoodDay is not covered: its BigQuery tables keep the columns read at run time,
so ingestion declares none. A new dbt source fails the check until it is mapped
to a snapshot or listed as not covered in the script.
