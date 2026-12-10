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

Five tables and their nested tables in the connection's dataset,
`raw_veracore_<connection>`, from VeraCore's REST Public.Api:

| Table | Endpoint | Kind | Key |
| --- | --- | --- | --- |
| `warehouse_orders`, `warehouse_orders__items` | `GetWarehouseOrders` | Windowed on `warehouse_order_utc_created_date`, when the shipping order was created | `warehouse_order_id` |
| `packages`, `packages__items` | `GetPackages` | Windowed on `shipping__utc_recorded_as_shipped`, when the package was recorded as shipped | None (see below) |
| `canceled_orders`, `canceled_orders__items` | `GetCanceledOrders` | Windowed on `order_dates__utc_complete_date`, when the order was canceled in full | `order_id` |
| `offers` | `Offers` | Snapshot | `id` |
| `inventory`, `inventory__warehouse_balances` | `GetInventoryDetails` | Snapshot: available stock per offer and warehouse | `id` |

Only the columns declared in `veracore.tables` load. Every other field is
dropped before dlt sees it, including the ship-to and ordered-by names,
street addresses, phones and emails; a package keeps its ship-to city, state,
postal code and country. Identities, times and flags stay VeraCore's text
(a flag is `0` or `1`); quantities are whole numbers and freight and
weights exact decimals. Staging gives each its type.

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
HTTP 400 with `Error` set. Any other response whose
`Error` is set, or the refusal on a list that pages, fails the read rather
than loading nothing.
Any caller loads it with `kit.windowed.load`; it imports no orchestrator and
keeps no dlt state of its own.

Warehouse and canceled orders merge on their key, with their nested rows,
so a reread window replaces each row with its latest state. Packages have no
key: VeraCore leaves `ShippingUnitId` empty, and the boxes of one shipment
can share a tracking number or be identical. So a reread window replaces
every package stamped with a time it lists, with its items (dlt's
`delete-insert` on `shipping__utc_recorded_as_shipped`), and identical boxes
stay separate rows. Staging keys a package on dlt's row ID, which changes
when its day is read again.

Item lists are keyed by their place in VeraCore's list (`_dlt_list_idx`),
not by `order_line_number`, which VeraCore often leaves empty. Offers and inventory are
replaced in full by every read that includes them.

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

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/veracore/<connection>/warehouse_orders`, `packages` and
  `canceled_orders` are daily-partitioned in the client's reporting time
  zone, from `history_start` through today.
  `raw/veracore/<connection>/offers` and `inventory` are unpartitioned and
  read in full by every run that includes them.
- `veracore_<connection>_load` is startable by hand for any partition or
  range, and is serialized on the `veracore-<connection>` exclusive-resource
  tag. A failed window is retried in place. One connection's failure, such
  as a rejected sign-in, never fails another's job.
- A connection's `schedule` block adds
  `veracore_<connection>_refresh_schedule`, stopped at first. A daily or
  weekly tick reads the last 3 days and today as one window, with offers and
  stock.
- A refresh faster than daily incrementally reads today's warehouse orders,
  packages and cancellations: a sign-in and about three requests, more on a
  day of 5,000 or more orders. It leaves offers and stock to
  `veracore_<connection>_daily_audit_schedule`, which reads the last 3 days and
  today with both once a day, at `schedule.audits.daily.at` or between 06:00
  and 06:59. VeraCore asks that inventory be read once a day, after the day's
  orders, not through the day.
- The lane is sub-hourly. VeraCore publishes no request limit, and the
  toolkit has not measured one: start at `hourly` and go faster once the 3PL
  that runs the system agrees.
- A first load is a Dagster backfill of the days you want.
- Coverage (`veracore.<connection>` in `pipelines.coverage`) moves to a
  window's end once every table has every earlier day.

Another orchestrator can call the same `load` with its own windows.

## Settings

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
- `history_start`: the first day of warehouse orders, packages and
  cancellations, `YYYY-MM-DD`, in the reporting time zone.
- `schedule.refresh`: optional; `every_5_minutes`, `every_15_minutes`,
  `every_30_minutes`, `hourly`, `daily` or `weekly`.
- `schedule.audits.daily.at`: optional, with a refresh faster than daily;
  when the daily read of offers and stock starts, such as `"04:30"`.

`veracore_<connection>.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `host`,
`username`, `password` and `system_id` (see
[VeraCore credentials](../credentials/veracore.md)). `ANALYTICS_ENVIRONMENT`
selects the target: local runs load
`<state root>/veracore_<connection>/local/veracore_<connection>.duckdb`,
and development and production load the warehouse `client.yaml` names.
