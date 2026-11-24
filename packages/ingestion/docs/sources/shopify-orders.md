# Shopify orders

`analytics_ingestion.shopify` loads raw Shopify orders, lines, refunds, payment
transactions, discounts, shipping charges, taxes, sales agreements,
fulfillment orders, fulfillments, metafields and order attribution into the
environment's raw dataset with dlt, as defined by the
[rebuild specification](../../../../docs/specs/20261013-shopify-orders-dlt-rebuild.md)
and [ADR 0024](../../../../docs/adrs/0024-load-shopify-orders-with-dlt-incremental-merge.md). The [raw field contract](../../../../docs/specs/20261009-shopify-raw-ingestion.md)
defines the tables and columns.

| Module | Responsibility |
| --- | --- |
| `queries`, `client` | Pinned 2026-10 queries; GraphQL client with a request/time/byte budget |
| `model` | Source rows to raw tables with exact decimals and ancestor IDs |
| `order_extras`, `order_extras_fields`, `fulfillment_fields`, `field_specs` | Each page's fulfillment, metafield and attribution reads, and their raw columns and child tables |
| `source` | The orders reader: paged reads of count-balanced pieces in parallel, follow-up completion and rejects |
| `pipeline` | Column hints, write settings, append tables, declared child tables and the dlt pipeline every Shopify source uses |
| `columns` | Column builders and the column groups every Shopify raw contract shares: shop and batch IDs, provenance, rejects, observations, metafields and entity evidence |
| `graphql`, `parse` | Selections (nested connections, follow queries, money and metafields) and value parsers (money, numbers, tags, metafields) the sources share |
| `windows` | Reads of a root connection by `updated_at` under Shopify's 25,000-node cap, and the root readers of customers, products and discounts |
| `load_cycle` | What every source shares: the Shopify connection, run report and dlt resources, and the run steps (reject re-reads, the window load, evidence and reject closure) written through `kit.writes` |
| `dagster` | `build_load_definitions`: each load source's asset, manual job, resource, exclusive-resource tag and schedules, built from its `LoadSpec`; the `open_rejects` check |
| `settings` | Credential, target and dataset selection for every Shopify source: `<SOURCE>_DATASET`, default `<SOURCE>_RAW` |
| `reconcile` | Monthly count comparison and confirmed-deletion marks |
| `lookback` | For a comparing lookback: the listing of order IDs and change times, raw's change times, and the orders to read |
| `extract` | Shop identity, order counts and cursor paging shared by the two above |
| `defs/shopify_orders.py` | Dagster assets, three jobs and three schedules (all stopped by default) |

Each Shopify model module (`model`, `customer_model`, `product_model`,
`inventory_model`, `discount_model` and `report_model`) exports `TABLES`, every
raw table its source writes (including rejects and evidence tables) with its
columns. Each dataset, table and column carries a description. `Column`
requires one, and `tests/test_raw_documentation.py` fails for a missing or
blank description. dlt-managed tables and `_dlt_*` columns are excluded.

A committed snapshot records each source's `TABLES`; see
[Raw schema snapshots](../../README.md#raw-schema-snapshots).

## Configuration

Configuration is explicit; nothing falls back to production.

| Setting | Meaning |
| --- | --- |
| `sources.shopify_orders` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | The first refresh's start (instant with offset, whole seconds). Later refreshes resume from the dlt cursor. No `schedule` block means no schedules |
| `schedule.refresh` | Refresh [cadence](../client-configuration.md#schedules-and-lanes), `every_5_minutes` or slower. Required in a `schedule` block |
| `refresh_workers` | Concurrent readers per scheduled run (default 4, at least 1). Four keep a refresh inside its tick at about four times the 2026-08-18 peak hour |
| `lookback` | How a lookback reads its window: `reread` (default) reads every order changed in it; `compare` lists their IDs and change times first and reads in full only the orders raw lacks or holds at an older change time. See [comparing lookbacks](#comparing-lookbacks) |
| `history_start` | Optional instant with offset. Adds the [weekly history job](#history-loads), starting with the week that holds it. Without it the job does not register |
| `ANALYTICS_ENVIRONMENT` | `local` loads DuckDB under the state root; `development`/`production` load the warehouse `client.yaml` names; `ci` is refused |
| `shopify.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` | `shop_domain` (`<shop>.myshopify.com`) and `access_token`. Shopify customers read the same file. The token needs `read_orders`, `read_all_orders`, `read_merchant_managed_fulfillment_orders` and `read_third_party_fulfillment_orders` |
| `ANALYTICS_INGESTION_STATE_ROOT` | Durable state root shared by every source (default `/var/lib/analytics/ingestion`) |
| `SHOPIFY_ORDERS_DATASET` | Raw schema (default `SHOPIFY_ORDERS_RAW`) |
| `DUCKLAKE_CATALOG_HOST`, `DUCKLAKE_CATALOG_PORT`, `DUCKLAKE_CATALOG_DATABASE`, `DUCKLAKE_CATALOG_USER`, `DUCKLAKE_CATALOG_PASSWORD_PATH`, `DUCKLAKE_DATA_PATH` | The DuckLake's Postgres catalog, the file holding the catalog password, and the absolute folder for its Parquet files, when `warehouse: ducklake` |
| `SNOWFLAKE_*` | Account, user, role, database, warehouse and key path, when `warehouse: snowflake` |

The destination, state folder and crash recovery come from the shared kit
target (see [Adding a source](../adding-a-source.md#adding-a-source)). dlt keeps the
`shopify_orders_dlt_<environment>_<shop>` working directory under
`<state root>/shopify_orders/<environment>/` and its cursor state in the
destination. Keep the state volume: a load package
left by a killed run waits there until the next run loads it. Local Compose
mounts the developer's own settings folder and writes
`<state root>/shopify_orders/local/shopify_orders.duckdb`, the file local dbt
attaches; see [live local loads](../../../../deploy/compose/README.md#live-local-loads-adr-0029).
A missing or empty `shopify.json` fails the run before any read; the error names
the file, never its contents.

## Fulfillment and attribution

Extraction revision 5 adds each order's fulfillment orders (with their lines
and holds), fulfillments (with their lines and tracking numbers), metafields,
custom attributes, note, sales channel and app, and customer journey: the
first and last visit with landing page, referrer and UTM parameters. They are
read beside each page of orders in batched reads and land in `orders` and its
child tables. An order that changes while they are read waits for a later
read. Orders loaded before revision 5 get this data only when read again, for
example by the history job. See the
[raw contract](../../../../docs/specs/20261009-shopify-raw-ingestion.md#fulfillment-and-attribution-revision-5).

## Line fulfillment evidence
Extraction revision 4 adds nullable source `unfulfilled_quantity`,
`non_fulfillable_quantity`, and `requires_shipping` on `orders__lines`.
New reads require these fields. Old rows stay null until re-observed. The source
preserves these quantities without applying cancellation or refund formulas.
See the [raw contract](../../../../docs/specs/20261009-shopify-raw-ingestion.md#line-fulfillment-evidence-revision-4)
for query provenance and the required separate re-extraction operation.

## Loading

`shopify/source.py` pages orders 50 at a time, completes each order with
follow-up reads, parses it with the field contract and loads it with dlt `merge`
on `(shop_id, order_id)`. Refresh runs keep a dlt `updated_at` cursor with a
two-minute lag; lookback reads an explicit `[start, end)` window by
`updated_at`, and a [history load](#history-loads) reads one week by
`created_at`. Shopify stops a search near 25,000 orders, so a search that
reaches that many continues as a new search from the `updated_at` second of its
last order; one second holding 25,000 orders fails the run. An order that fails the field contract is written to
`shopify_order_rejects` and the rest of the run loads; any other incomplete
order fails the run before anything is written. A reject stays open until a
version at least as new loads, or until [count reconciliation](#count-reconciliation)
marks the order `unavailable` after the reject. Each refresh first re-reads open rejects by ID
(an `id:` search, 50 per request) in a separate load without the cursor, and
an order that fails again at the same version is not recorded twice. The
`open_rejects` asset check warns while any reject is open and fails once one
has been open for 24 hours.

Before writing evidence, a successful run creates every declared order child
table that does not exist yet, empty. dlt creates a nested table only when a
loaded row first needs it, so a short window without refund duties would
otherwise leave dbt with no table to read.

Every Shopify source runs the same cycle, defined once in `load_cycle`: finish
a package a crashed run left, re-read open rejects on refresh, load the window,
then create missing child tables and append evidence. Each source supplies a
reader and its table declarations. Products, discounts and inventory declare
their per-entity evidence table and the cycle writes its row; orders and
customers supply their own evidence rows. Each source maps its run types onto
three read modes: `refresh` (the cursor), `bounded` (an explicit window on one
date field) and `sweep` (everything before the end). The cycle builds the dlt
resources, so the record and reject tables, run metadata columns and Dagster
run metadata are written the same way for every source. `tests/test_shopify_raw_output.py` compares what both
sources write with a committed snapshot. Orders hold contact email, phone and addresses; the shared
[write policy](../adding-a-source.md#write-policy) removes the job files of each loaded package.
On local DuckDB, the shared cycle keeps one connection open after the write
policy accepts the settings, avoiding repeated database startup between dlt
clients. It closes on success or failure; each load still commits separately
and loader workers keep their own connections. The file lock stays held during
the source read, so external readers must wait for the cycle to finish.
Snowflake and DuckLake connection handling is unchanged.

The `shopify_orders_dlt_load` job keeps raw orders current; the schedules
below run it. To re-read the orders updated in a window by hand, for example
after an outage, launch it with a `lookback` run:

```yaml
ops:
  raw__shopify__shopify_orders_raw:
    config:
      kind: lookback         # refresh | lookback
      start: "2026-08-18T16:19:00+00:00"
      end: "2026-08-18T16:29:00+00:00"
      workers: 4             # concurrent readers (default 4)
```

Every Shopify load job takes the same settings, all optional. With none, the
run refreshes the source from where the last run stopped until now (inventory
sweeps). The first refresh starts at `schedule.start` in `client.yaml`;
without one it is refused, since reading all history by default could take
hours. With a `start`, and an `end` that defaults to now, the run rereads
that window: a `lookback` for orders, a `reextract` for customers, products
and discounts. `kind` overrides either default. Only orders take `workers`.

### Comparing lookbacks

A lookback exists for orders Shopify showed after the refresh had read past
them. Nearly every order in its window is already in raw at the version
Shopify lists, so reading each in full again changes nothing. With
`lookback: compare` in `client.yaml`
([ADR 0043](../../../../docs/adrs/0043-let-an-orders-lookback-compare-before-it-reads.md)),
a lookback instead:

1. lists the ID and `updatedAt` of every order with a change time in the
   window, 250 per request;
2. reads from raw the change time of every order changed since the window's
   start;
3. reads in full, by ID, only the orders raw lacks or holds at an older
   change time.

It applies to every lookback, scheduled or started by hand, and changes
nothing else: the cursor stays put, the window is recorded in
`ingestion_batches`, and no coverage is published. The materialization also
reports `listed`, the number of orders the listing found.

It trusts that Shopify moves `updatedAt` when an order changes, as every
refresh does. It does not refresh an order whose content changed at an
unchanged `updatedAt`; a [history load](#history-loads) rewrites a week in
full. It does nothing about an order raw holds that Shopify no longer lists;
[count reconciliation](#count-reconciliation) finds those. The listing's cost
was measured on another pipeline of the same shop, not yet by this toolkit.

The `raw/shopify/shopify_orders_raw` materialization reports orders, rejects,
re-reads, open rejects, pages, requests, throttled requests, requested and
actual query cost, the lowest available throttle points and extraction seconds.
After the orders load succeeds, a second load appends one `ingestion_batches`
row with the covered window, so a failed run leaves no evidence and
`window_end` can be trusted.

## Scheduling

With a `schedule` block for `shopify_orders` in `client.yaml`, the code
location adds three schedules, all stopped at first. All three run in the
client's `reporting_time_zone`, the same calendar dbt uses for order dates.

| Schedule | Cadence | Run |
| --- | --- | --- |
| `shopify_orders_dlt_refresh_schedule` | `schedule.refresh` | `refresh` from the dlt cursor; the first reads from `schedule.start`. Priority 10 |
| `shopify_orders_dlt_lookback_schedule` | Daily, in the 01:00 hour | `lookback` over the last 26 hours, cursor untouched, [rereading or comparing](#comparing-lookbacks), for orders Shopify indexed after the two-minute lag. Priority -5 |
| `shopify_orders_reconcile_counts_schedule` | Sunday, in the 04:00 hour | Count reconciliation, below. Priority -5 |

Each scheduled run reads its window with `refresh_workers` concurrent
readers. A window holding at most 2,000 orders per reader is split into one
even time slice per reader. A larger one is halved by time, using Shopify's
order counts, until no piece holds more than a sixteenth of the window's
orders at eight readers (`1 / (2 × workers)`) or 2,000, and each reader takes
the next piece until none remain. A sale day therefore cannot leave one
reader most of a run; the counts add one request to a small window. Readers hand each page to dlt as they read it, so a run's
memory does not grow with its window; when an order is read twice, the merge
keeps the newest `updated_at`. A failure anywhere discards the run's extract
and its cursor. Each reader may read up to 1 GiB of source data in one hour of
active time and 5,000 requests, enough for a month at eight readers. A refresh
tick skips while any `shopify_orders_dlt_load` run is queued or running;
lookback and reconcile queue instead, since they run once. Both jobs carry the
`analytics/exclusive-resource=shopify-orders` tag, so Dagster runs one at a
time.

## Count reconciliation

`shopify_orders_reconcile_counts` compares Shopify's exact `ordersCount` per UTC
creation month with raw orders not marked unavailable, up to the latest complete
refresh's `window_end`. Only months that differ read their raw orders directly
by ID, 250 per request, so a month raw barely covers costs almost nothing. A raw
order that two direct reads miss is marked `unavailable` in
`order_source_status`, and a marked order that a read returns is marked
`available`; raw rows are never removed. An `unavailable` mark closes the
order's older rejects. Reconciliation reads only orders raw holds, so the
reject of an order that never loaded stays open after Shopify deletes it.
More than 500 candidates marks nothing
and fails the run, since that suggests lost access rather than deletions.
Shopify's count minus the raw orders it still returns is the gap a
[history load](#history-loads) must fill. The `counts_match` check fails while any gap or unconfirmed absence
remains. A deletion and a gap in the same month cancel in the counts, so
neither is found until one of them changes. It takes no run config, so it can
also be launched by hand. It refuses to start while the orders pipeline has a
pending package, or a loaded package with failed jobs, because dlt would load
that package in place of the new marks. The next load run finishes the package.

## History loads

With `history_start` set, the `shopify_orders_history` job reloads the orders
created in one week, Monday to Monday in the reporting time zone. It has one
Dagster partition per finished week, from the week that holds
`history_start`; the refresh covers the current week. To load or reload
history, open the job in Dagster, choose **Materialize** or **Launch
backfill**, and pick a first and last week. Each week runs on its own, one at
a time, with eight readers, and the partition grid shows which weeks have
loaded. A run takes its week from its partition, so a launch needs only the
partition. Rerun failed weeks from the backfill page. A range that starts or ends
mid-week loads those whole weeks: a week's orders load together or not at
all, so the grid never marks a week loaded that is not.

A history load never moves the refresh cursor. It rewrites the week's orders
by key, so reloading a week replaces its rows and never duplicates them. Use
it for a new brand's history, after a change to the query or parsing that
affects existing rows ([ADR 0021](../../../../docs/adrs/0021-run-data-changes-as-orchestrated-pipeline-work.md)),
and for gaps found by [count reconciliation](#count-reconciliation). For a new
brand, set `history_start` to the first order's week and `schedule.start` to
the start of the current week, so the two meet without a gap.

Weeks follow the calendar, not order volume, so the busiest week sets the
size. On 2026-11-13 the client's busiest week, 125,336 orders with 105,383 of them
on one sale day, loaded in 24 minutes at eight readers; its neighbours, 31,686
and 102,575 orders, took 6 and 18 minutes. Each reader may run an hour, so a
week of about twice that volume still fits.

## Recovery

A run killed mid-load leaves a dlt load package on the ingestion volume. The
next run loads it before extracting its own window, so the retry still records
evidence for that window. Dagster run monitoring fails a run whose container
dies and retries it once. A package that can never load (for example after a
destination table was dropped) blocks every run until it is discarded with
`pipeline.drop_pending_packages()` from the ingestion container.

The runtime reserves `/var/lib/analytics/ingestion` for pipeline working state.
Each future source must declare pipeline identity, destination credentials,
checkpoint ownership, and recovery behavior explicitly. Remote containers
receive the warehouse configuration and a read-only credential mount (the
DuckLake catalog password or the Snowflake key); source code must
parse those values into the destination's credential contract.

See [ingestion](../../../../docs/adrs/0017-ingest-data-with-dlt.md) and
[code-location isolation](../../../../docs/adrs/0003-isolate-dagster-code-locations.md).
