# Shopify sessions, landing pages, sale costs and finance reports
# Shopify sessions, landing pages, sale costs and inventory history

These independent ShopifyQL sources use the existing `shopify.json` credential,
Admin API version and shared destination. They require `read_reports` and the
store's applicable protected-data access; inventory history also needs
`read_inventory` and `read_products`. They do not depend on an orders load.
The queries and boundary parsing adapt Dipper's report readers; this toolkit
owns loading, configuration and recovery. No new dependencies are required.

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
- No margin or profit is computed. It publishes coverage as `shopify.costs`.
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

## Configuration and schedules

List any of these sources in `client.yaml` to register its asset and manual job.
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
  complete read, with the same schedule, history and recovery. It publishes
  coverage as `shopify.inventory_history`.
- The query follows Shopify's documented schema. This toolkit has not yet
  run it against a live shop.

## Configuration and schedules

List any of the four sources in `client.yaml` to register its asset and manual job.
The optional `schedule` uses the standard `start` instant and `refresh`
[cadence](../client-configuration.md#schedules-and-lanes).
The optional `history_start` is a quoted `YYYY-MM-DD` shop-local date, unlike
the order history setting's timestamp.

| Source | Fastest refresh | Default raw schema |
| --- | --- | --- |
| `shopify_sessions` | `hourly` | `SHOPIFY_SESSIONS_RAW` |
| `shopify_landing_pages` | `daily` | `SHOPIFY_LANDING_PAGES_RAW` |
| `shopify_costs` | `hourly` | `SHOPIFY_COSTS_RAW` |
| `shopify_gift_cards` | `daily` | `SHOPIFY_GIFT_CARDS_RAW` |
| `shopify_store_credit_summaries` | `daily` | `SHOPIFY_STORE_CREDIT_SUMMARIES_RAW` |
| `shopify_store_credit_transactions` | `hourly` | `SHOPIFY_STORE_CREDIT_TRANSACTIONS_RAW` |
| `shopify_subscriptions` | `daily` | `SHOPIFY_SUBSCRIPTIONS_RAW` |
| `shopify_inventory_history` | `hourly` | `SHOPIFY_INVENTORY_HISTORY_RAW` |

Schedules start stopped and tick in `reporting_time_zone`. Extraction days use
the shop's `ianaTimezone` returned by Shopify, even when it differs from that
reporting zone. UTC hour values preserve daylight-saving repeated hours.

Each source has its own kit state folder and local DuckDB file, for example
`shopify_sessions/local/shopify_sessions.duckdb`. Override the schemas with
`SHOPIFY_SESSIONS_DATASET` or `SHOPIFY_LANDING_PAGES_DATASET`. Warehouse selection
still comes from `client.yaml`. Each source has a staging model in the transformations package.
still comes from `client.yaml`. Each of the four has a staging model in the transformations package.

A refresh reads yesterday and today, bounded by the calendar date of
`schedule.start`, then at most one older missing closed day since that seed.
It checks each day's successful-load evidence, not the latest loaded date, so
newer successful days cannot hide gaps. Each successful refresh reports
`missing_closed_days` and `oldest_missing_day` for the backlog still left after
that run. Large initial histories should use the manual history job rather than
waiting for one catch-up day per refresh.
Older days already marked complete are not reread automatically; use history
reloads to repair revisions outside the two-day refresh window.

## Manual loads and history

Launch `shopify_sessions_dlt_load` with:

```yaml
ops:
  raw__shopify__shopify_sessions_raw:
    config:
      day: "2026-10-12"
```

For landing pages, replace `sessions` with `landing_pages` in both names. Supply
`day` to reload one day, or `start` to run the refresh and catch-up flow from
that instant's day; not both. With neither, the run refreshes from
`schedule.start` in `client.yaml`. Without one it is refused: a guessed start
could publish coverage across days that never loaded.
`end` defaults to execution time, or accepts an explicit offset-aware cutoff.
`kind` may be omitted; scheduled refreshes set it to `refresh`, its only value.
Future shop-local days fail before report extraction.

With `history_start`, `shopify_sessions_history` and
`shopify_landing_pages_history` register daily partitions. Select date labels
in Dagster to backfill a range; each run reads one day. The reporting zone
controls partition availability, not interpretation of the date label. The
loader still rejects a date that is future in the shop's zone. History uses
lower queue priority, allowing scheduled loads between days. All jobs retain
the source writer tag and a 20-minute runtime limit. Do not run loaders outside
the serialized Dagster path against maintained state.

## Replacement, evidence and recovery

Each query fetches all pages in a stable group order. Duplicate groups, partial
responses, invalid counts and out-of-day rows fail before that day changes.
Paging a changing Shopify report is not a point-in-time snapshot; recent days
are reread to pick up revisions.

Each complete day replaces only its shop/day, in one dlt delete-insert merge.
Groups that disappear are removed; an empty day clears its old rows. Other
shops and days stay intact. Only one day's rows are held in memory.

`sessions_report_days` and `landing_pages_report_days` each hold their report's
latest successful receipt per shop/day: run ID, shop
time zone, requested UTC bounds, observation time, row count, API version,
extraction revision and `is_closed`. A closed day has ended at the run cutoff;
that does not mean Shopify can no longer revise it or that its data is fresh.
Data rows carry their observation, run, API version and extraction revision.

Pending dlt packages finish before a fresh source read. A receipt is written
only after the day's rows load. If the process stops between data and receipt,
rerun that day: replacement is safe and missing evidence leaves it eligible for
catch-up. Previously successful days stay loaded when a later day fails.
Completed package payloads are removed by the shared write policy; failed
packages retain their recovery files. Do not delete pending state to recover.

Offline checks exercise paging, privacy normalization, empty replacement,
shop/day isolation, daylight-saving bounds, gap catch-up and interrupted loads
in DuckDB. Bounded read-only validation on 2026-11-13 compared both reports on
2026-11-11 and 2025-01-15 with independently grouped daily totals: every selected
count matched, including a multi-page sessions day. These samples do not prove
all historical dates or that late revisions are final. DuckLake and Snowflake
execution, deployment and staged models remain deferred.
