# Shopify products

The product catalog is a third Shopify source with its own pipeline, dataset
and state. It loads two entities with the shared load cycle
([ADR 0024](../../../../docs/adrs/0024-load-shopify-orders-with-dlt-incremental-merge.md)):
products with their variants, and collections with their products. A full
sweep also loads the shop's publications and sales channels. The credential
needs the `read_products` and `read_publications` scopes.

| Module | Responsibility |
| --- | --- |
| `product_model` | Table and column declarations |
| `product_queries` | Pinned 2026-10 selections, page sizes and the query version |
| `product_parse` | Source product, collection and publication to rows |
| `product_source` | The catalog reader: child completion of products and collections; publications |
| `defs/shopify_products.py` | Asset, one job, two schedules (stopped by default) |

| Setting | Meaning |
| --- | --- |
| `sources.shopify_products` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | First refresh start (instant with offset, whole seconds). No `schedule` block means no schedules |
| `schedule.refresh` | Refresh [cadence](../client-configuration.md#schedules-and-lanes), `hourly` or slower. Required in a `schedule` block |
| `SHOPIFY_PRODUCTS_DATASET` | Raw schema (default `SHOPIFY_PRODUCTS_RAW`) |

Local runs load `<state root>/shopify_products/local/shopify_products.duckdb`.
The pipeline is `shopify_products_dlt_<environment>_<shop>`, and the job
carries `analytics/exclusive-resource=shopify-products`. Staging reads the
current version of each product, its variants and their options.

## Versions are kept

Shopify serves only the current catalog, so the source keeps versions. The
key of `products` and `collections` is the record ID and `updated_at`, and
every child row carries both.

A record loads as a version only when its content differs from the content
last read. `content_hash` is a SHA-256 of the parsed record and its children,
without any `updated_at` field. Shopify advances a product's `updatedAt` when
its stock changes, but this source reads no stock quantities, so a sale adds
no version. Inventory is a separate source.

- `updated_at` of a version is Shopify's `updatedAt` when a run first read
  that content. A version lasts until the next version of the record.
- `product_observations` and `collection_observations` hold one row per
  record: its newest `updated_at`, the hash of its content and when a run last
  read it (`_observed_at`).
- History starts at the first load and holds only content a run read. A record
  that changes twice between two refreshes keeps the second change only.
- Content that changes without a new `updatedAt`, such as the products of a
  smart collection, replaces the version with the same `updated_at`.
- A change to the query documents or the parser can change every hash, so the
  next run loads a version of every record.

| Tables | Content |
| --- | --- |
| `products`, `products__tags`, `products__option_values`, `products__media`, `products__metafields`, `products__publications` | A product version and its children |
| `products__variants`, `products__variants__selected_options`, `products__variants__metafields` | The variants of a product version |
| `collections`, `collections__rules`, `collections__metafields`, `collections__products`, `collections__publications` | A collection version, its rules and its products in order |
| `publications`, `publication_channels` | Publications and sales channels, one set per sweep |
| `product_observations`, `collection_observations` | One row per record: the last read |
| `product_batch_evidence` | One row per entity per successful run |
| `shopify_product_rejects`, `shopify_collection_rejects` | Versions that failed the field contract |

Metafield values are collected unless the namespace can hold credentials
(`secret`, `$app:`, `multipass`, `password`, `token`). Inventory items, levels
and locations belong to the inventory source.

## Product loading

Launch a run by hand with the `shopify_products_dlt_load` job:

```yaml
ops:
  raw__shopify__shopify_products_raw:
    config:
      kind: sweep            # refresh | reextract | sweep
      start: "2026-10-01T00:00:00+00:00"
      end: "2026-10-02T00:00:00+00:00"
```

| Schedule | Cadence | Run |
| --- | --- | --- |
| `shopify_products_dlt_refresh_schedule` | `schedule.refresh` | `refresh`; skips while a product run is active |
| `shopify_products_dlt_sweep_schedule` | Daily, in the 01:00 hour | `sweep` |

A `reextract` reads an explicit window by `updated_at` and leaves the refresh
cursors alone. A sweep reads every record, including those Shopify changes
while it runs, so it can read a record newer than the run's `end`. It also
reads again what does not advance `updatedAt`, such as the products of a
smart collection. The asset has one reject check per entity,
`open_product_rejects` and `open_collection_rejects`; a refresh reads open
rejects again by ID. A reject closes when a run reads a version at least as
new whole, or when a later complete sweep shows the record is gone.

## Deleted products and collections

The source has no reconcile job and never removes rows. A record whose
`_observed_at` in its observations table is before the `observed_started_at`
of the latest sweep of its entity with `completeness = 'complete'` in `product_batch_evidence` no longer
exists in Shopify. Each run writes one evidence row per entity, so compare
products only with rows where `entity = 'products'`. A sweep is `partial` when
it rejected a record, or when a record vanished or kept changing during the
read. A complete sweep also closes the open rejects of records it did not
load.

Children beyond a connection's first page come from later requests. The reader
then reads the record again, and if it changed meanwhile, loads the new
version instead, so a version never holds children of two versions. A
collection's products are the exception: Shopify can change them without
advancing `updatedAt`.
