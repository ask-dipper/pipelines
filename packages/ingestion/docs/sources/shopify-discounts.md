# Shopify discounts
`analytics_ingestion.shopify.discount_source` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
that lets an order's discount code be joined to the deal it stood for. The
code location registers it when `client.yaml` lists `shopify_discounts`. The
credential needs the `read_discounts` scope.

## What it loads

Dataset `SHOPIFY_DISCOUNTS_RAW`, two tables:

| Table | Nested tables | Kind |
| --- | --- | --- |
| `discounts` | `__tags`, `__classes`, `__buyers`, `__items`, `__countries`, `__metafields` | Windowed on `updated_at`, merged on `(shop_id, discount_id)` |
| `discount_codes` | none | Read through `discounts`, merged on `(shop_id, code_id)` |

`discounts` holds code and automatic discounts: type, title, value, minimum,
limits, combining rules, `starts_at` and `ends_at`. Status and usage counts
are not read; `starts_at` and `ends_at` say when a discount applies. Every
child row carries its discount's keys, so no reader needs dlt's `_dlt_*`
keys. A nested table no row has needed yet is created empty, so a reader
finds it. Metafield values are collected unless the namespace can hold
credentials (`secret`, `$app:`, `multipass`, `password`, `token`).

To find what an order's code meant, match `discount_codes.code`. After a
discount is deleted, Shopify lets a new discount reuse its codes, so one code
can belong to more than one discount; prefer the discount whose `starts_at`
and `ends_at` cover the order.

## How it reads

`windowed()` is the source: the manifest above and one dlt source with a
resource per table. A load of `[start, end)` searches `discountNodes` for
discounts whose `updated_at` falls in the window, sorted by ID, reads each
one's metafields and item lists to their last page, and merges it as Shopify
has it now; its nested rows are replaced with it. For each code discount it
read, the load then reads every redeem code and merges them. Asked for
`discount_codes` alone, it still reads the window's discounts, without
storing them. Any caller loads it with
`kit.windowed.load(windowed(), env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor, version or evidence.

Each page of discounts, and of a discount's codes, is a new search after the
last ID read (`id:>N`), so no read relies on a cursor past Shopify's
25,000-node limit. The source reads GraphQL with the Shopify client every
Shopify source shares (`shopify.client`), which spends Shopify's query cost
and retries throttled and failed requests, rather than with dlt's
`rest_api`: a discount's item lists and metafields are nested connections
that each need their own pages.

| Module | Responsibility |
| --- | --- |
| `discount_model` | Table and column declarations |
| `discount_queries` | Pinned selections and page sizes |
| `discount_parse` | Source discount and redeem code to rows |
| `discount_source` | The manifest, the reads and the dlt resources |
| `defs/shopify_discounts.py` | The reference Dagster consumer |

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/shopify_discounts/discounts` and `raw/shopify_discounts/discount_codes`
  are partitioned by day in the reporting time zone, from `history_start`.
  Today is a partition too, read up to the moment the run starts.
- `shopify_discounts_load` is startable by hand for either table and any
  range of days, and is serialized on the `shopify-discounts`
  exclusive-resource tag. A failed window is retried twice.
- A `schedule` block adds `shopify_discounts_refresh_schedule`, stopped at
  first. Each tick reads yesterday and today, and skips while a run of the
  job is active.
- Coverage (`shopify_discounts` in `pipelines.coverage`) moves to a window's
  end once both tables have every day through it.

Backfill every day from `history_start` before turning on the schedule: orders
often use codes of discounts last changed long ago.

## Known limits

- A discount deleted in Shopify stays in the tables as it was last read.
  Shopify does not list deleted discounts, and the source keeps no sweep.
- Shopify does not always advance a discount's `updated_at` when an app adds
  codes to it. Those codes load when a later change, or a reload of the day
  the discount was last updated, reads the discount again.
- A code removed from a discount stays in `discount_codes`.
- Every load reads every code of each code discount it reads. A bulk discount
  can hold hundreds of thousands of codes, about one request per 250.
- A discount deleted while its children are read is left out of that load.
- A field missing from a node Shopify returns fails the load, since it means
  the API changed.

## Settings

In `client.yaml`, under `sources.shopify_discounts`:

- `history_start`: required; the first day of discount updates, as
  `YYYY-MM-DD` in the reporting time zone.
- `schedule.refresh`: optional; `daily` or slower
  ([cadences](../client-configuration.md#schedules-and-lanes)).

`shopify.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds the shop domain and
Admin API token, as for every Shopify source. `SHOPIFY_DISCOUNTS_DATASET`
names the raw schema (default `SHOPIFY_DISCOUNTS_RAW`). Local runs load
`<state root>/shopify_discounts/local/shopify_discounts.duckdb`; the pipeline
is `shopify_discounts_dlt_<environment>_<shop>`.
