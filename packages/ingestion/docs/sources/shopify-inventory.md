# Shopify inventory

`analytics_ingestion.shopify.inventory_source` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
whose tables are all snapshots. The code location registers it when
`client.yaml` lists `shopify_inventory`. The credential needs the
`read_inventory`, `read_inventory_shipments`, `read_inventory_transfers`,
`read_locations` and `read_products` scopes.

## What it loads

Dataset `raw_shopify_inventory`, five tables, each with the tables dlt nests
under it:

| Table | Nested tables | Kind |
| --- | --- | --- |
| `locations` | | Snapshot on `(shop_id, location_id)` |
| `inventory_items` | `__country_harmonized_system_codes` | Snapshot on `(shop_id, inventory_item_id)` |
| `inventory_levels` | | Snapshot on `(shop_id, inventory_level_id)` |
| `inventory_transfers` | `__tags`, `__line_items`, `__shipments` | Snapshot on `(shop_id, inventory_transfer_id)` |
| `inventory_shipments` | `__line_items` | Snapshot on `(shop_id, inventory_shipment_id)` |

A level is the stock of one item at one location, with a quantity and
Shopify's `updatedAt` for each of the eight quantity states. Every child row
carries its record's keys, so no reader needs dlt's `_dlt_*` keys. A nested
table no row has needed yet is created empty. `updated_at` on locations, items
and levels is Shopify's `updatedAt`; transfers and shipments have none.

The tables hold current stock only. For daily stock history, load
[inventory history](shopify-sessions.md#inventory-history), Shopify's own
daily snapshots.

## How it reads

`windowed()` is the source: the manifest above and one dlt source with a
resource per table. A load ignores its window. Shopify does not advance a
level's `updatedAt` for every stock change, and transfers and shipments have
no `updatedAt`, so nothing can select only what changed. Each resource pages
its Admin GraphQL connection, levels location by location, reads every nested
connection to its last page, and replaces the table with what it read. Any
caller loads it with `kit.windowed.load(windowed(), env, (start, end),
tables)`; it imports no orchestrator and keeps no cursor, version or
evidence.

| Module | Responsibility |
| --- | --- |
| `inventory_model` | Table and column declarations |
| `inventory_queries` | Pinned 2026-10 selections and page sizes |
| `inventory_parse` | Source location, item, level, transfer and shipment to rows |
| `inventory_source` | The manifest, the reads and the dlt resources |
| `source_declaration`, `defs/sources.py` | The source's declaration, and the reference Dagster consumer built from it |

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/shopify_inventory/<table>` for each of the five tables is
  unpartitioned; every run that includes one reads it in full.
- `shopify_inventory_load` is startable by hand for any of the tables, and is
  serialized on the `shopify-inventory` exclusive-resource tag. A failed read
  is retried twice.
- A `schedule` block adds `shopify_inventory_refresh_schedule`, stopped at
  first. Each tick reads every table, and skips while a run of the job is
  active.
- Coverage (`shopify_inventory` in `pipelines.coverage`) moves to a run's
  start once every table has been read since.

A read of one Shopify store with 22 locations and 15,514 levels took about one
minute.

## Known limits

- The tables hold inventory as Shopify has it now, and keep no past versions.
- A record or location deleted while it is read is left out of that load.
- A field missing from a node Shopify returns fails the load, since it means
  the API changed. So does an inventory item that stocks more than one
  variant.
- Shopify pages at most 25,000 nodes of a connection. Inventory items and a
  location's levels page by cursor alone, since Shopify documents no ID order
  for them to restart a search from, so a shop with more variants than that
  may not finish a load.

## Settings

In `client.yaml`, under `sources.shopify_inventory`:

- `schedule.refresh`: optional; `hourly` or slower
  ([cadences](../client-configuration.md#schedules-and-lanes)).

`shopify.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds the shop domain and
Admin API token, as for every Shopify source. The raw schema is
`raw_shopify_inventory`. Local runs load
`<state root>/shopify_inventory/local/shopify_inventory.duckdb`.
