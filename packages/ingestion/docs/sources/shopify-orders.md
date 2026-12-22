# Shopify orders

`analytics_ingestion.shopify.order_source` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
that loads raw Shopify orders with their lines, refunds, payment
transactions, discounts, shipping charges, taxes, sales agreements,
fulfillment orders, fulfillments, metafields, attribution and the retail
location of POS orders. The code location registers it when `client.yaml`
lists `shopify_orders`. The credential needs `read_orders`,
`read_all_orders`, `read_locations`,
`read_merchant_managed_fulfillment_orders` and
`read_third_party_fulfillment_orders`: Shopify filters fulfillment orders by
the last two rather than refusing them, so a load without them fails.
`read_locations` reads an order's retail location (Shopify also accepts
`read_inventory` for it; the source asks for `read_locations` so one list
covers it).

## What it loads

Dataset `raw_shopify_orders`, two tables:

| Table | Nested tables | Kind |
| --- | --- | --- |
| `orders` | `__lines`, `__refunds`, `__transactions`, `__tags`, `__discount_codes`, `__discount_applications`, `__tax_lines`, `__shipping_lines`, `__agreements`, `__custom_attributes`, `__metafields`, `__fulfillment_orders`, `__fulfillments` and their own children | Windowed on `updated_at`, merged on `(shop_id, order_id)` |
| `order_ids` | none | Snapshot of every order ID Shopify has, replaced by each load; prunes `orders` |

`tests/fixtures/raw_schema/shopify_orders.json` lists every table and column
with its type, and the [raw field contract](../../../../docs/specs/20261009-shopify-raw-ingestion.md)
defines them. Every row carries `shop_id` and its ancestors' IDs, so no
reader needs dlt's `_dlt_*` keys. Amounts are exact decimals. A merge
replaces an order's children as a whole, and a nested table no row has
needed yet is created empty, so a reader finds it.

`order_ids` lists every order Shopify has, which is how deletions are found:
Shopify has no deletion feed. When a load replaces `order_ids`, it deletes
from `orders` and its nested tables every order the list no longer names
(`kit.prune`). An order whose `updated_at` is at or after the moment the load
started is kept, since it may have been created after the listing passed it.

`orders.retail_location_id` and `retail_location_name` hold where a retail
order was created or completed, not where it shipped from. Both are null for
online orders and for draft POS orders marked as paid in Admin, and for
orders loaded before the field existed until their days are reloaded.

Orders hold contact email, phone and addresses; the shared
[write policy](../adding-a-source.md#write-policy) removes the job files of
each loaded package.

## How it reads

The shared Shopify client rejects search warnings even when data is present.
If GraphQL returns only internal server errors, the client discards any partial
data and retries the same page within the existing request budget.

If a key listing would delete every eligible order row for a shop, the load fails
before pruning. Check the account and the complete key listing before retrying.

`windowed()` is the source: the manifest above and one dlt source with a
resource per table. A load of `[start, end)` searches `orders` for orders
whose `updated_at` falls in the window, 50 a request with the first page of
each child connection, then:

- follows lines, discount applications, shipping lines, agreements and their
  sales to the last page;
- reads fulfillment, metafield and attribution data (including
  `fulfillmentsCount` and up to five fulfillments inline) for fifty orders a
  request, and every refund's lines, adjustments, shipping and transactions
  for fifty;
- merges each order as Shopify has it now.

Windows wider than fifteen minutes split into up to eight disjoint `updated_at`
sub-windows listed side by side, and each listed page's follow-up reads run in
a bounded worker pool (twelve workers, at most twenty-four pages in flight)
over pooled keep-alive HTTPS connections with gzip compression. The
client's threads share one model of Shopify's cost bucket, from each
answer's `throttleStatus`: before sending a query, a thread reserves the
points that kind of query last asked for and waits until the bucket,
refilling at its restore rate, would hold them. Threads take turns instead
of being throttled together, on a Standard 2,000-point bucket as on Plus.
The client logs its request counts by kind, throttled requests, query cost and the
lowest available points to `analytics_ingestion.shopify` every minute, and
once more when the load's last page is read.

`order_ids` lists current order IDs, 250 a request, whatever the update window.
When a shop has more than one page of orders spanning at least an hour, the
listing splits `created_at` into up to sixty-four sub-windows plus an open
tail slice, scheduled newest-first across sixteen workers so skewed recent
order volume stays parallel instead of stalling on one straggler.
If the caller supplies a retention floor, both reads omit orders placed before
it. They use the processed instant, or the creation instant if unavailable.
The ID listing asks Shopify only for orders processed or created on or after
the floor, so it reads the retained orders, not the shop's whole history.
The cutoff applies before follow-up reads and is independent of the update
window. Any caller loads it with `kit.windowed.load(windowed(), env,
(start, end), tables)`; it imports no orchestrator and keeps no cursor,
version or evidence.

A history trim (`shopify.history_trim`) deletes by date in the warehouse and
asks Shopify nothing. The trim contract lists the reporting consequences under
`drop_jobs.jobs.source_history_trim.warnings` for callers to show before confirmation.
It removes `orders` rows placed before the cutoff, their
nested rows, and those orders' `order_ids` rows. An `order_ids` row whose
order never loaded into `orders` stays until the next load replaces the list.
That is safe: pruning deletes only `orders` rows missing from `order_ids`, so
an extra ID deletes nothing, and no dbt model reads `order_ids`. The next load
lists only retained IDs, because the trim's apply step sets `retain_from`.

The listing is sorted by creation time (`sortKey: CREATED_AT`). Order IDs do
not follow creation time, so a listing sorted by ID cannot restart after the
last ID read. A search follows its own cursor, and after 20,000 nodes, before
Shopify's 25,000-node cursor limit, a new search starts at the second the last
order read was created (`created_at:>=`) and skips the orders of that second
already read (`extract.listing`). No order is skipped or read twice; an order
out of creation order, or a search that brings no new order, fails the load.
An order that
changes or is deleted while its children are read is left out of that load;
its change gives it an `updated_at` in a later window, which reads it. When an
order's inline fulfillments reach the array limit, the source paginates
`FulfillmentOrder.fulfillments` and checks the result against Shopify's exact
`fulfillmentsCount`. An order that breaks the field contract, whose
transactions or fulfillments Shopify does not count exactly, or whose refunds
reach the selection's limit fails the load, since its rows would be wrong.

| Module | Responsibility |
| --- | --- |
| `order_model` | Order and line fields, nested table paths and the full table map |
| `order_field` | Builders that pair a field’s raw columns with its Shopify reader |
| `order_commercial_fields` | Taxes, shipping, discounts and sales agreements |
| `order_payment_fields` | Refunds, their child rows and payment transactions |
| `order_parse` | `parse_order` checks completeness and assembles the order and its nested rows |
| `retail_location` | The order's retail location columns |
| `order_queries` | Order selections and page sizes |
| `queries` | Shared API version, shop identity, pagination and search windows |
| `order_extras`, `order_extras_fields`, `fulfillment_fields`, `field_specs` | Each page's fulfillment, metafield and attribution reads, and their columns |
| `order_streams` | Splits a window into slices and reads orders and order IDs in parallel |
| `order_source` | The manifest, the reads and the dlt resources |
| `source_declaration`, `defs/sources.py` | The source's declaration, and the reference Dagster consumer built from it |

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/shopify_orders/orders` is partitioned by day in the reporting time
  zone, from `history_start`. Today is a partition too, read up to the
  moment the run starts. `raw/shopify_orders/order_ids` is unpartitioned;
  every run that selects it lists every order.
- `shopify_orders_load` is startable by hand for either table and any range
  of days, and is serialized on the `shopify-orders` exclusive-resource tag.
  A failed window is retried twice.
- A `schedule` block adds `shopify_orders_refresh_schedule`, stopped at
  first, with an incremental refresh. At any cadence faster
  than daily, it reads only `orders` for today (plus any
  incomplete or missed prior day, a bounded span at a time) from five minutes
  before the end of that day's last read, skipping while a run is active, and
  pairs with `shopify_orders_daily_audit_schedule`, which queues behind active
  loads once a day to reread yesterday and today. At `daily` or `weekly`,
  `shopify_orders_refresh_schedule` reads `orders` over yesterday and today
  with no daily audit schedule. At every cadence the block also adds
  `shopify_orders_weekly_audit_schedule`, on while the refresh schedule is,
  which alone lists
  every `order_id`, early each Sunday, so a deleted order leaves raw within a
  week.
- Coverage (`shopify_orders` in `pipelines.coverage`) moves to a window's
  end once `orders` has every day through it. `order_ids` only removes
  deleted orders, so it does not hold coverage back.

Backfill every day from `history_start` before turning on the schedule:
launch a backfill of `raw/shopify_orders/orders` over its partitions. Each
run reads up to three days. A sale day of about 105,000 orders reads in some
20,000 requests; each load may make 200,000 and run six hours, so backfill a
week of large sales in shorter ranges.

## Settings

In `client.yaml`, under `sources.shopify_orders`:

- `history_start`: required; the first day of order updates, as
  `YYYY-MM-DD` in the reporting time zone.
- `schedule.refresh`: optional; `every_5_minutes` or slower
  ([cadences](../client-configuration.md#schedules-and-lanes)).
- `schedule.audits.daily.at`: optional quoted `"HH:MM"` time of day for
  `shopify_orders_daily_audit_schedule` when `schedule.refresh` is faster
  than `daily`.

`shopify.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds the shop domain and
Admin API token, as for every Shopify source; a missing or empty file fails
definition load, naming the file and never its contents.
The raw schema is `raw_shopify_orders`.
Local runs load `<state root>/shopify_orders/local/shopify_orders.duckdb`,
the file local dbt attaches; the pipeline is
`shopify_orders_dlt_<environment>_<shop>`.
