# VeraCore
`analytics_ingestion.veracore` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
for VeraCore, the order management and warehouse system a 3PL runs. The code
location registers it once for each connection `client.yaml` lists under
`veracore`, one per VeraCore system
([ADR 0067](../../../../docs/adrs/0067-let-any-source-have-named-connections.md)).
Each connection loads on its own, and toolkit staging reads every enabled
one in one set of `stg_veracore__*` views, with the connection's name in
`connection`.

## What it loads

Nine tables and their nested tables in the connection's dataset,
`raw_veracore_<connection>`, from VeraCore's REST Public.Api. Six come from
its list endpoints and three from Dynamic Reporting:

| Table | Endpoint | Kind | Key |
| --- | --- | --- | --- |
| `orders`, `orders__products` | `Orders` | Windowed on when the order was assigned to a processing stream, plus every unprocessed order | `id` |
| `warehouse_orders`, `warehouse_orders__items` | `GetWarehouseOrders` | Windowed on `warehouse_order_utc_created_date`, when the shipping order was created | `warehouse_order_id` |
| `packages`, `packages__items` | `GetPackages` | Windowed on `shipping__utc_recorded_as_shipped`, when the package was recorded as shipped | None (see below) |
| `canceled_orders`, `canceled_orders__items` | `GetCanceledOrders` | Windowed on `order_dates__utc_complete_date`, when the order was canceled in full | `order_id` |
| `offers` | `Offers` | Snapshot | `id` |
| `inventory`, `inventory__warehouse_balances` | `GetInventoryDetails` | Snapshot: available stock per offer and warehouse | `id` |
| `inventory_balances` | Report `Inventory (By Warehouse)` | Snapshot kept by day: on hand, marked, unavailable and available pieces per product version and warehouse | None |
| `backorders_detail` | Report `Backorders Detail` | Snapshot: open backorders per order and product | None |
| `receipts` | The report `receipts_report` names | Windowed on `transaction_date_time`, when the receipt was posted | None |

Only the columns declared in `veracore.tables` load. Every other field is
dropped before dlt sees it, including the ship-to and ordered-by names,
street addresses, phones and emails; a package keeps its ship-to city, state,
postal code and country. Identities, times and flags stay VeraCore's text
(a flag is `0` or `1`); quantities are whole numbers and freight and
weights exact decimals. Staging gives each its type. An order's comments
are dropped with its names and addresses, and every column read from a
report is text.

## How it reads

`source.source(name)` is connection `name`'s source: the manifest above and
one dlt `rest_api` config. Each read first signs in with the web service user
(`POST api/Login`) and sends the token it gets as a bearer token. Windowed
tables send the window as VeraCore's `startDate` and `endDate`, in UTC whole
seconds. VeraCore reads them as `[start, end)`, so back-to-back windows
neither overlap nor leave a gap. Packages page 1,000 at a time until a page
comes back empty, and a paged request takes its window only as
`request.startDate` and `request.endDate` (VeraCore answers 400 to plain
`startDate` once `request.page` is sent). Warehouse orders and canceled
orders do not page, and VeraCore refuses a range holding 5,000 or more
orders, which one busy day such as Black Friday does. So those two lists ask
for the whole window first, and a dlt paginator asks for each refused range
again as its two halves, earlier half first, until every range fits. A
normal day is one request; a range is never split below one second, the
smallest VeraCore's whole-second bounds allow. VeraCore sends the refusal as
HTTP 400 with `Error` set. A refusal carrying partial rows fails the read.
Each successful list must explicitly contain its array. Only a paged package
response can use `ShippingUnits: null` to mark the end.

For `api/Orders` only, an HTTP 500 on a dated range longer than one hour
uses the timeout split budget below. A 404 is empty only for `All` periods
of at least one day with both `Orders: []` and the vendor's specific
“unable to retrieve any orders” error for `All`. All other 404s fail the
read, including missing routes and unconfirmed waiting lists.
A transient HTTP 503 retries the same request, not two halves.
Retry from the last confirmed interval. Orders, warehouse orders and canceled orders also
split dated requests when VeraCore reports `Execution Timeout Expired`.
Each table read allows seven timeout splits in total, enough to divide a
week into eight parts. Another timeout, an unsplittable request, an error
on a paged list or any other error fails the read rather than skipping rows.
Any caller loads it with `kit.windowed.load`; it imports no orchestrator and
keeps no dlt state of its own.

### Orders

Warehouse orders lack an order's classification (its store, campaign and
source) and the physical products of a kit; `Orders` has both. VeraCore
filters that list by when an order was assigned to its processing stream, a
time its rows do not carry and an unprocessed order does not have. So each
read first asks for every unprocessed order (`request.status=Unprocessed`),
then for the window's orders of any status
(`request.streamAssignedUTCStartDate` and `EndDate`), halved like the other
order lists when VeraCore refuses a range, and merges both on `id`. An
unprocessed order is therefore read by every run, and its row is replaced
once the window that holds its stream assignment is read. An order assigned
between the two requests is read twice and loads once. The dated response
wins, including its products, even if the date range was split.

Multi-box orders can repeat identical shipments and shipping units. Each
identical shipment counts once per order and each identical unit once per
shipment, before removing addresses. Items and products are not deduplicated.
An order marked Canceled can have only some lines canceled. Preserve zero
and nonzero quantities; do not use the header alone to classify lines. Check
canceled items, packages and open backorders for fulfillment evidence.

An order nests its shipments, their shipping units, their items (offers) and
each item's products. `orders__products` flattens them: one row per product
of an offer of a shipping unit, with the shipment's ship-to city, state,
postal code and country and the carrier it asked for. An offer VeraCore
lists no product for, which is every offer that is not a kit, loads as its
own product.

### Reports

VeraCore has no list endpoint for stock by warehouse and version, open
backorders or receipts, so each is read from a Dynamic Reporting report:
`POST api/reports` starts a task, `GET api/reports/<task>/status` is asked
every 2 seconds, and `GET api/reports/<task>` returns the rows once the
status is `Done`. A new task answers `Created`, which VeraCore's
documentation does not list; that, `Pending`, `Processing` and `Running`
are waited through for up to 15 minutes. `Request too Large` (a result over
VeraCore's 100 MB limit), any other status and a report still running after
the wait fail the read. Reporting is slow on large results, which is why
orders and packages stay on the list endpoints.

A report is defined in the VeraCore system, so a connection's settings file
can name another report for a table. A column loads from the report column
of its name or alias; a report without one of a table's
[required columns](../credentials/veracore.md#reports) fails the read, any
other declared column it lacks is empty, and every other report column is
dropped, including names, emails and street addresses.

- `inventory_balances` sends no filter and keeps one copy per day. Each row
  carries `_snapshot_date`, the day the read starts in the client's reporting
  time zone, even on a historical request, and a later read of the same day replaces only that
  day's copy (dlt's `delete-insert` on `_snapshot_date`). A report with no
  rows adds no copy, and an earlier copy of the same day stays. Copies are
  never trimmed: the table grows by one copy of the report a day.
- `backorders_detail` asks for orders of every date, since the report's own
  filter keeps 30 days, and is replaced in full.
- `receipts` asks for the window's days through the report's
  `Transaction Date & Time` filter. VeraCore filters whole days in the
  server's time zone, so the days asked for are one wider on each side.
  The report gives a receipt no ID, so a read replaces every receipt
  stamped with a time it lists, as packages are replaced. A connection
  without `receipts_report` asks for nothing, and its table stays empty.

Warehouse and canceled orders merge on their key, with their nested rows,
so a reread window replaces each row with its latest state. Packages have no
key: VeraCore leaves `ShippingUnitId` empty, and the boxes of one shipment
can share a tracking number or be identical. So a reread window replaces
every package stamped with a time it lists, with its items (dlt's
`delete-insert` on `shipping__utc_recorded_as_shipped`), and identical boxes
stay separate rows. Staging keys a package on dlt's row ID, which changes
when its day is read again.

Item lists are keyed by their place in VeraCore's list (`_dlt_list_idx`),
not by `order_line_number`, which VeraCore often leaves empty. Offers,
inventory and backorders are replaced in full by every read that includes
them; inventory balances replace only the day's copy.

## Changes after a row's window

- **Cancellations.** VeraCore keeps a shipping order whose order it later
  cancels; `canceled_orders` lists each order canceled in full, by the time
  it was canceled. `stg_veracore__warehouse_orders` marks such orders
  `is_canceled` with `canceled_at`. A partial cancellation is not listed.
- **Voids.** A voided package keeps its row with `void_indicator` set when its
  window is read after the void. `stg_veracore__packages` and
  `stg_veracore__package_items` leave voided packages out; raw keeps them. A
  void made after the last read of the package's day is seen only when that
  day is read again.
- **Order status.** A warehouse order's `order__current_order_status` is the
  order's status when its window was last read. Use packages and
  cancellations for what happened since.
- **Deleted offers** leave `offers` with the next read, since it is replaced.
- **Orders.** An order's row in `orders` is as of its last read: every run
  while it is unprocessed, then whenever the window holding its stream
  assignment is read. `current_order_status` does not move after that, so
  use packages and cancellations for what happened since.
- **Stock history.** `inventory_balances` keeps the last read of each day,
  so it answers what VeraCore held in each warehouse on a day the daily
  audit or a refresh read it. `backorders_detail`, `inventory` and `offers`
  hold only the last read.
- **Voided receipts** leave `receipts` when their day is read again.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/veracore/<connection>/orders`, `warehouse_orders`, `packages`,
  `canceled_orders` and `receipts` are daily-partitioned in the client's
  reporting time zone, from `history_start` through today.
  `raw/veracore/<connection>/offers`, `inventory`, `inventory_balances` and
  `backorders_detail` are unpartitioned and read in full by every run that
  includes them.
- `veracore_<connection>_load` is startable by hand for any partition or
  range, and is serialized on the `veracore-<connection>` exclusive-resource
  tag. A failed window is retried in place. One connection's failure, such
  as a rejected sign-in, never fails another's job.
- A connection's `schedule` block adds
  `veracore_<connection>_refresh_schedule`, stopped at first. A daily or
  weekly tick reads the last 3 days and today as one window, with offers,
  stock and the reports.
- A refresh faster than daily incrementally reads today's orders, warehouse
  orders, packages and cancellations: a sign-in and about five requests,
  more on a day of 5,000 or more orders. It leaves offers, stock and the
  three report tables to `veracore_<connection>_daily_audit_schedule`, which
  reads the last 3 days and today with them once a day, at
  `schedule.audits.daily.at` or between 06:00 and 06:59. VeraCore asks that
  inventory be read once a day, after the day's orders, not through the day,
  and a report is too slow to run every few minutes.
- The lane is sub-hourly. VeraCore publishes no request limit, and the
  toolkit has not measured one: start at `hourly` and go faster once the 3PL
  that runs the system agrees.
- A first load is a Dagster backfill of the days you want.
- Coverage (`veracore.<connection>` in `pipelines.coverage`) moves to a
  window's end once every table has every earlier day.

Another orchestrator can call the same `load` with its own windows.

## Settings

Ingestion masks the password in failed sign-in messages and the issued
bearer token in API and report errors. Neither is shown when displaying
the connection or report request.

In `client.yaml`, under `sources.veracore.<connection>`, one block per
VeraCore system:

```yaml
sources:
  veracore:
    east:
      history_start: 2024-01-01
      schedule: {refresh: daily}
    west:
      history_start: 2025-06-01
```

- The connection's name, `east` here, names its dataset, `raw_veracore_east`, and its
  settings file (`veracore_east.json`). It is scoped to the VeraCore connector.
  `history_start` or `schedule` directly under `veracore`
  fails, asking for a connection name.
- `history_start`: the first day of orders, warehouse orders, packages,
  cancellations and receipts, `YYYY-MM-DD`, in the reporting time zone.
- `schedule.refresh`: optional; `every_5_minutes`, `every_15_minutes`,
  `every_30_minutes`, `hourly`, `daily` or `weekly`.
- `schedule.audits.daily.at`: optional, with a refresh faster than daily;
  when the daily read of offers, stock and the reports starts, such as
  `"04:30"`.

`veracore_<connection>.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `host`,
`username`, `password` and `system_id`, and optionally the report names
`inventory_report`, `backorders_report` and `receipts_report` (see
[VeraCore credentials](../credentials/veracore.md)). `ANALYTICS_ENVIRONMENT`
selects the target: local runs load
`<state root>/veracore_<connection>/local/veracore_<connection>.duckdb`,
and development and production load the warehouse `client.yaml` names.
