# Shopify products
`analytics_ingestion.shopify.product_source` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
whose tables are all snapshots. The code location registers it when
`client.yaml` lists `shopify_products`. The credential needs the
`read_products` and `read_publications` scopes.

## What it loads

Dataset `raw_shopify_products`, three tables, each with the tables dlt nests
under it:

| Table | Nested tables | Kind |
| --- | --- | --- |
| `products` | `__tags`, `__option_values`, `__media`, `__metafields`, `__publications`, `__variants`, `__variants__selected_options`, `__variants__metafields` | Snapshot on `(shop_id, product_id)` |
| `collections` | `__rules`, `__metafields`, `__products`, `__publications` | Snapshot on `(shop_id, collection_id)` |
| `publications` | `__channels` | Snapshot on `(shop_id, publication_id)` |

Every child row carries its record's keys, so no reader needs dlt's `_dlt_*`
keys. A nested table no row has needed yet is created empty, so a reader
finds it. Metafield values are collected unless the namespace can hold
credentials (`secret`, `$app:`, `multipass`, `password`, `token`).
Inventory items, levels and locations belong to the inventory source.

## How it reads

ID searches start without an ID filter. Only a real page boundary adds one.
A search warning stops the read rather than accepting a possibly ignored filter.

`windowed()` is the source: the manifest above and one dlt source with a
resource per table. A load ignores its window. Each resource pages its Admin
GraphQL connection sorted by ID, so a record changed during the read keeps
its place and is read once. After 20,000 products or collections, before
Shopify's 25,000-node paging limit, a new search starts after the last ID read
(`id:>N`, `extract.listing`). A resource reads every nested connection to its
last page and replaces the table with what it read. Any caller loads it with
`kit.windowed.load(windowed(), env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor, version or evidence.

The source reads GraphQL with the Shopify client every Shopify source shares
(`shopify.client`), which spends Shopify's query cost and retries throttled
and failed requests, rather than with dlt's `rest_api`: a product's variants,
media and metafields are nested connections that each need their own pages.

| Module | Responsibility |
| --- | --- |
| `product_model` | Table and column declarations |
| `product_queries` | Pinned selections and page sizes |
| `product_parse` | Source product, collection and publication to rows |
| `product_source` | The manifest, the reads and the dlt resources |
| `source_declaration`, `defs/sources.py` | The source's declaration, and the reference Dagster consumer built from it |

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/shopify_products/products`, `raw/shopify_products/collections` and
  `raw/shopify_products/publications` are unpartitioned; every run that
  includes one reads it in full.
- `shopify_products_load` is startable by hand for any of the three tables,
  and is serialized on the `shopify-products` exclusive-resource tag. A
  failed read is retried twice.
- A `schedule` block adds `shopify_products_refresh_schedule`, stopped at
  first. Each tick reads all three tables, and skips while a run of the job
  is active.
- Coverage (`shopify_products` in `pipelines.coverage`) moves to a run's
  start once every table has been read since.

Another orchestrator can call the same `load` on its own schedule.

## Known limits

- The tables hold the catalog as Shopify has it now. Shopify keeps no past
  versions, and the source keeps none either.
- Each load reads the whole catalog. A catalog of a few thousand products
  takes a few hundred requests; a large one may want a slower `refresh`.
- A record deleted while its children are read is left out of that load. A
  record changed while its children are read can hold children of both
  states until the next load.
- A field missing from a node Shopify returns fails the load, since it means
  the API changed.
- A publication with more than one page of sales channels fails the load.

## Settings

In `client.yaml`, under `sources.shopify_products`:

- `schedule.refresh`: optional; `hourly` or slower
  ([cadences](../client-configuration.md#schedules-and-lanes)).

`shopify.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds the shop domain and
Admin API token, as for every Shopify source. The raw schema is
`raw_shopify_products`. Local runs load
`<state root>/shopify_products/local/shopify_products.duckdb`; the pipeline is
`shopify_products_dlt_<environment>_<shop>`.
