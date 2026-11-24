# Shopify inventory

Inventory is a fourth Shopify source with its own pipeline, dataset and state.
Every run is a sweep: it reads all locations, inventory items, inventory
levels, transfers and shipments through the shared load cycle, one cycle per
entity. Levels are read location by location. The credential needs the
`read_inventory`, `read_inventory_shipments`, `read_inventory_transfers`,
`read_locations` and `read_products` scopes.

| Module | Responsibility |
| --- | --- |
| `inventory_model` | Table and column declarations |
| `inventory_queries` | Pinned 2026-10 selections, page sizes and the query version |
| `inventory_parse` | Source location, item, level, transfer and shipment to rows |
| `inventory_source` | The sweep reader: paged reads, child completion, rejects |
| `defs/shopify_inventory.py` | Asset, one job, one sweep schedule (stopped by default) |

| Setting | Meaning |
| --- | --- |
| `sources.shopify_inventory` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | Start of the first run's window. No `schedule` block means no schedule |
| `schedule.refresh` | Sweep [cadence](../client-configuration.md#schedules-and-lanes), `hourly` or slower. Required in a `schedule` block |
| `SHOPIFY_INVENTORY_DATASET` | Raw schema (default `SHOPIFY_INVENTORY_RAW`) |

Local runs load `<state root>/shopify_inventory/local/shopify_inventory.duckdb`.
The job `shopify_inventory_dlt_load` carries
`analytics/exclusive-resource=shopify-inventory`. Launch it by hand with
`ops.raw__shopify__shopify_inventory_raw.config` set to `start` and `end`
(`kind` is always `sweep`; a sweep checks `start` and reads everything). Staging reads the current version of each inventory item.

A record loads as a version only when its content hash differs from the last
read, as for products. Shopify gives inventory levels no reliable change
time, so the `updated_at` of every inventory version is the second the run
read it, and `shopify_updated_at` keeps Shopify's value. Stock history
therefore resolves to the sweep cadence: two sales between sweeps make one
version. For daily stock before the first sweep, load
[inventory history](shopify-sessions.md#inventory-history). A sweep of one Shopify store with 22 locations and 15,514 levels
takes about one minute.

| Tables | Content |
| --- | --- |
| `locations` | A location version |
| `inventory_items`, `inventory_items__country_harmonized_system_codes` | An item version: cost, customs data, tracking |
| `inventory_levels` | The stock of one item at one location, in every quantity state |
| `inventory_transfers`, `inventory_transfers__tags`, `inventory_transfers__line_items`, `inventory_transfers__shipments` | A transfer version and its children |
| `inventory_shipments`, `inventory_shipments__line_items` | A shipment version and its line items |
| `<record>_observations` | One row per record: the last read |
| `inventory_batch_evidence` | One row per entity per successful run |
| `shopify_<record>_rejects` | Versions that failed the field contract |

The asset has one reject check per entity, such as
`open_inventory_level_rejects`. Deleted records follow the product rule: a
record whose `_observed_at` is before the latest complete sweep of its entity
no longer exists in Shopify.
