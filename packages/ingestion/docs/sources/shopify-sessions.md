# Shopify sessions, landing pages, sale costs, inventory history and finance reports

These independent ShopifyQL sources use the existing `shopify.json` credential,
Admin API version and shared destination. They require `read_reports` and the
store's applicable protected-data access; inventory history also needs
`read_inventory` and `read_products`. They do not depend on an orders load.
The queries and boundary parsing adapt Dipper's report readers; this toolkit
owns loading and configuration.

| Source | Raw table and grain | Counts |
| --- | --- | --- |
| `shopify_sessions` | `sessions`: shop, UTC hour, device, country, traffic type, marketing channel and bot classification | Sessions, sessions adding to cart, reaching checkout and completing checkout |
| `shopify_landing_pages` | `landing_pages`: shop-local day, entry-page type, safe path and bot classification | Sessions, bounces, page views, sessions adding to cart and completing checkout |

These are aggregate counts, not individual visits or distinct visitors. Bots
remain in raw with `is_bot`; explicit unknown classifications remain null,
never human. Missing selected fields and unrecognized classifications fail.
Landing-page page views count all pages viewed during sessions starting there,
not only views of the entry page. No conversion-rate or business filters run.

Landing paths retain case and lose query strings and fragments. Only `/` and
public paths under `/products`, `/collections`, `/pages` and `/blogs`, with
simple ASCII handle segments, are kept. Encoded paths and other paths become
null. Counts for identical groups after sanitization are combined. No customer
or session identifiers, full URLs, precise locations or raw report error text
are retained. The source preserves Shopify's historical measurement definitions;
reading an old date does not reconstruct information Shopify did not collect.

## Sale costs

`shopify_costs` loads the cost of goods Shopify recorded for each product
sale when it sold. Shopify fixes that cost at the sale, so a later change of
an item's cost leaves earlier sales alone. The order API does not return it;
ShopifyQL's `sales` schema does. The source runs like the two above: whole
shop-local days, each replaced by a complete read, with the same schedule,
history and recovery.

| Source | Raw table and grain | Values |
| --- | --- | --- |
| `shopify_costs` | `costs`: shop, shop-local day and sale | `cost`, an exact decimal in `currency_code`, the shop's currency |

- `sale_id` is the `sale_id` of a row in the orders source's
  `orders__agreements__sales`. A refund is its own sale, on the day it
  happens.
- Only product lines carry a cost. A sale with no recorded cost has no row:
  the cost is unknown, not zero. A recorded cost of zero keeps its row.
- No margin or profit is computed.
- The query was read against a live shop in Dipper's pipe, which this
  adapts. This toolkit has not yet run it against a live shop.

## Gift cards, store credit and subscriptions

Four sources read ShopifyQL's finance schemas, one shop-local day at a time,
on the same machinery as the reports above. Three are Shopify's own daily
totals with no card, customer or subscription identity; store credit
transactions are one row per movement.

| Source | Raw table and grain | Values |
| --- | --- | --- |
| `shopify_gift_cards` | `gift_cards`: shop, shop-local day and gift card currency | Starting, issued, sold, adjusted, disabled, ending and net-change liability; cards issued, adjusted and disabled |
| `shopify_store_credit_summaries` | `store_credit_summaries`: shop, shop-local day and store credit currency | Starting, ending and net-change store credit balance |
| `shopify_store_credit_transactions` | `store_credit_transactions`: shop and transaction (`store_credit_id`) | Credited, debited and expired value; event, source, expiry, customer, order and B2B company |
| `shopify_subscriptions` | `subscriptions`: shop and shop-local day | Active subscriptions at the day's last measurement, subscriptions added and canceled |

- Amounts are exact decimals in `currency_code` with Shopify's signs. A null
  amount is one Shopify did not give, not zero.
- On a day with no activity Shopify returns an empty group without a currency;
  it gets no row. A group without a currency that has values fails the day.
- Transaction times come from ShopifyQL's `second` dimension, read in the
  shop's time zone when Shopify gives no offset, and stored in UTC.
  Customer, order and company numbers become Admin API global IDs. Customer
  names and emails are not read; `store_credit_source` can be a staff
  member's name and is marked personal data in staging.
- `subscriptions` counts Shopify subscription contracts, made by whichever
  subscription app the shop uses. It is not app billing.
- ShopifyQL has no `usage_events` schema in API version 2026-10, so nothing
  reads one.
- The queries follow Shopify's published 2026-10 schemas. This toolkit has
  not yet run them against a live shop.

## Inventory history

`shopify_inventory_history` loads Shopify's own daily stock snapshots, which
the Admin API keeps no history of. It reads ShopifyQL's
`inventory_by_location` schema one shop-local day at a time:

```text
FROM inventory_by_location
  SHOW starting_inventory_units_at_location, ending_inventory_units_at_location
  GROUP BY inventory_item_id, inventory_location_id
  SINCE <day> UNTIL <day>
```

| Source | Raw table and grain | Values |
| --- | --- | --- |
| `shopify_inventory_history` | `inventory_history`: shop, shop-local day, inventory item and location | `starting_units` and `ending_units` |

- `inventory_item_id` and `location_id` are global IDs, the same as in the
  `shopify_inventory` source's `inventory_items` and `locations`.
- Units can be negative. A value Shopify leaves out stays null, not zero.
  Today's `ending_units` are the units when the day was read.
- Shopify snapshots only items whose inventory it tracks. How far back it
  keeps them is Shopify's to decide; a day before its history loads empty.
- It runs exactly like the reports above: whole days, each replaced by a
  complete read.
- The query follows Shopify's documented schema. This toolkit has not yet
  run it against a live shop.

## How it reads

Each report is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)):
`analytics_ingestion.shopify.report_source.windowed(kind)` is a manifest of one
table, windowed on `day`, and any caller loads it with
`kit.windowed.load(windowed(kind), env, (start, end))`. It imports no
orchestrator and keeps no cursor, catch-up or load evidence.

ShopifyQL groups by the shop's own calendar, from the shop's `ianaTimezone`.
A window `[start, end)` reads every shop-local day it touches, each whole, and
replaces those days of the shop in the table with one dlt delete-insert merge
scoped to the shop and days read. Groups Shopify no longer reports go, a day
with no rows is left empty, and other shops and days stay intact. Reading a
window twice is harmless. When the reporting time zone differs from the
shop's, adjacent windows share a shop day and each reads it whole. A caller
that supplies a retention floor excludes shop days before that date, even
when the window touches them.

`day` stays the shop's calendar date: a shop-local day is not a UTC day, so
it cannot be converted to one, as with Google Ads and Meta Ads dates. Every
row also carries `shop_time_zone`, the day's bounds as UTC instants
(`day_start`, `day_end`) and `is_day_closed`, whether the day had ended when
it was read; an open day's figures are partial. Every other time, such as a
session `hour` or a transaction's `occurred_at`, is a UTC instant.

Each query fetches all pages in a stable group order. Duplicate groups,
partial responses, invalid counts and out-of-day rows fail the load, which
leaves the days already loaded as they were. Paging a changing Shopify report
is not a point-in-time snapshot, and Shopify can still revise a closed day, so
callers reread recent days.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`,
`defs/sources.py`) runs each listed report:

- `raw/shopify_<report>/<report>`, such as `raw/shopify_sessions/sessions`, is
  partitioned by day in the reporting time zone from `history_start`. Today is
  a partition too, read up to the moment the run starts.
- `shopify_<report>_load` is startable by hand for any range of days. A failed
  window is retried twice.
- A `schedule` block adds `shopify_<report>_refresh_schedule`, stopped at first.
  When `schedule.refresh` is faster than `daily` (`shopify_sessions`,
  `shopify_costs`, `shopify_store_credit_transactions`,
  `shopify_inventory_history`), ticks read today's partition (and any
  recoverable gap) and pair with `shopify_<report>_daily_audit_schedule`,
  which queues behind active loads once a day to reread yesterday and today.
  At `daily` or `weekly`, `shopify_<report>_refresh_schedule` reads yesterday
  and today with no daily audit schedule. Every tick draws from a shared
  ShopifyQL budget.
- Coverage (`shopify_<report>` in `pipelines.coverage`) moves to the end of
  the last shop day that had finished when a window read it, once every day
  through it has loaded. The shop's calendar decides this, not the reporting
  time zone: a reporting day that ends at 21:00 in the shop reads the shop's
  day three hours short and does not claim it. `is_day_closed` says the same
  for one row, so a reader that trusts coverage needs no filter on it.

Backfill every day from `history_start` before turning on the schedule, and
reload older days when Shopify revises them.

## Settings

In `client.yaml`, under `sources.shopify_<report>`:

- `history_start`: required; the first day of report history, as `YYYY-MM-DD`
  in the reporting time zone.
- `schedule.refresh`: optional; no faster than the fastest refresh below
  ([cadences](../client-configuration.md#schedules-and-lanes)).
- `schedule.audits.daily.at`: optional quoted `"HH:MM"` time of day for
  `shopify_<report>_daily_audit_schedule` when `schedule.refresh` is faster
  than `daily`.

| Source | Fastest refresh | Raw schema |
| --- | --- | --- |
| `shopify_sessions` | `every_15_minutes` | `raw_shopify_sessions` |
| `shopify_landing_pages` | `daily` | `raw_shopify_landing_pages` |
| `shopify_costs` | `hourly` | `raw_shopify_costs` |
| `shopify_gift_cards` | `daily` | `raw_shopify_gift_cards` |
| `shopify_store_credit_summaries` | `daily` | `raw_shopify_store_credit_summaries` |
| `shopify_store_credit_transactions` | `hourly` | `raw_shopify_store_credit_transactions` |
| `shopify_subscriptions` | `daily` | `raw_shopify_subscriptions` |
| `shopify_inventory_history` | `hourly` | `raw_shopify_inventory_history` |

`shopify.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds the shop domain and
Admin API token, as for every Shopify source. Each report loads
`raw_shopify_<report>`. Local runs load
`<state root>/shopify_<report>/local/shopify_<report>.duckdb`. Each source has a
staging model in the transformations package.

Offline checks exercise paging, privacy normalization, empty replacement,
shop/day isolation and daylight-saving bounds in DuckDB. Bounded read-only
validation on 2026-11-13 compared sessions and landing pages on 2026-11-11
and 2025-01-15 with independently grouped daily totals: every selected count
matched, including a multi-page sessions day. These samples do not prove all
historical dates or that late revisions are final.
