# Extensiv
`analytics_ingestion.extensiv` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
for Extensiv 3PL Warehouse Manager, formerly 3PL Central, the warehouse
system a 3PL runs. The code location registers it once for each connection
`client.yaml` lists under `extensiv`, one per customer at one facility
([ADR 0067](../../../../docs/adrs/0067-let-any-source-have-named-connections.md)).
Each connection loads on its own, and toolkit staging reads every enabled
one in one set of `stg_extensiv__*` views, with the connection's name in
`connection`.

## What it loads

Three tables and their nested tables in the connection's dataset,
`raw_extensiv_<connection>`, from Extensiv's REST API at
`https://secure-wms.com/`:

| Table | Endpoint | Kind | Key |
| --- | --- | --- | --- |
| `order_billing`, `order_billing__charges` | `GET orders` with `BillingDetails` | Same last-modified window as orders | `read_only__order_id` |
| `orders`, `orders__items`, `orders__packages` | `GET orders` | Windowed on `read_only__last_modified_date`, when the order last changed | `read_only__order_id` |
| `receivers`, `receivers__items` | `GET inventory/receivers?receiverType=4`, receipts and returns | Windowed on `read_only__last_modified_date`, when the receipt last changed | `read_only__receiver_id` |
| `stock` | `GET inventory/stocksummaries` | Snapshot: each item's quantities in the facility | `item_identifier__id`, `qualifier` |

Only the columns declared in `extensiv.tables` load. Every other field is
dropped before dlt sees it, including every name, company, street line,
phone, email and free-text note or description; an order keeps only its
ship-to city, state, postal code and country. Each value is parsed as its
column's type before it loads: identities and statuses are whole numbers,
quantities, weights and invoice amounts exact decimals (JSON numbers are
read as decimals, never floats), and times UTC timestamps. An ID sent as
text reads as the same number, in paging and scope checks too. A value
that does not fit fails the read, naming the field but not the value: a
list or object, a time that is not one, an ID outside the 64-bit range the
raw `bigint` column holds, or an amount with more than 9 decimal places,
which the raw `decimal(38, 9)` column would round.

Orders include the invoice number. Allocated primary quantity is the sum of
whole, nonnegative allocations only if the order uses primary units, the
original and requested quantities agree and the sum does not exceed them.
An empty list gives zero; uncertain quantities stay null.

A second paged read with the same filters requests billing details. Each
order replaces all its charges, even if none remain. Staging keys details by
connection, order and zero-based charge and detail positions. Sum charge
amounts, not repeated subtotals. A missing rate or unit count uses the subtotal
only for a single line, including charges with no details. Other incomplete
amounts stay null. Free-text billing labels, unit descriptions, ship-to
names and companies are not loaded.

The raw `orders__packages` table keeps `tracking_number`, `carrier` and `ship_date` (UTC) separately for each parcel. Missing values stay null, even when the order has a tracking number.

Order lines and packages come with the order (`detail=All`;
`itemdetail=Allocations` gives the units reserved per line), so there are no per-order requests. Extensiv leaves
`packages` out of some shipped orders; such an order loads with none. A list
that is present but not a list of objects fails the read, since merging the
order would otherwise delete its packages or lines. So does a line or
package without its ID, or one sent twice in a record. An order or receipt
without its last-modified time fails the read too, since merging it would
replace a known time with none.

## How it reads

`source.source(name, settings)` is connection `name`'s source: the manifest
above and one dlt `rest_api` config. Each read first signs in with the
REST API client (`POST AuthServer/api/Token`, HTTP Basic with the client ID
and secret, and the account's `user_login_id`) and sends the token it gets as
a bearer token. The token lasts an hour, so a longer read signs in again 5
minutes before it expires. A refused sign-in fails the read without naming
the secret.

- **Scope.** Every order and receiver request filters on the connection's
  customer and facility (`rql=readOnly.customerIdentifier.id==<id>;
  readOnly.facilityIdentifier.id==<id>;...`). A row of any other customer or
  facility fails the read before anything loads. Stock can be filtered only
  by facility and its rows name no customer, so before asking for stock with
  a token, including one renewed mid-read, the read lists the customers that
  token sees, and fails unless Extensiv reports exactly one, this customer.
  Orders and receivers don't need that list.
  A stock row without a qualifier reads as unqualified, `''`.
- **Days.** Extensiv writes times in the facility's clock without an offset
  and filters on them the same way. So a window asks for every facility day
  it touches, `[first day 00:00, last day + 1 00:00)`
  (`kit.windowed.read_days` with `time_zone`), and a day that a daylight
  saving change makes 23 or 25 hours long is still one day. Each time is
  converted to UTC; an hour that a fall-back repeats reads as its first, and
  a time in the hour that a spring-forward skips reads with the offset
  before the change.
- **Pages.** Lists page 500 rows at a time. Orders and receivers sort by
  ID, and each next page asks for IDs past the last one read
  (`readOnly.orderId=gt=<id>`), so a record that is changed mid-read
  moves no other across pages; a record changed after its page was read
  is in a later window, since its last-modified time moves. They stop on a
  page that holds every record left. An ID not past the one before it,
  even inside a page, fails the read, since paging past it could skip a
  record. Extensiv can't sort stock or page it past an ID, and pages by
  number would shift when an item leaves or joins mid-read. So stock is
  read in item-ID ranges (`itemId=ge=<id>;itemId=lt=<id>`) of at most one
  page each: the first answer covers every ID, and a range holding more than
  a page splits at the middle ID of the page it sent, or around its one ID,
  until each part fits. Each range is one answer, so an item there
  throughout the read is never skipped. Stock is held until its read ends:
  when the ranges hold fewer or more rows than the first answer counted, as
  when stock changes mid-read or a row has no item ID, stock is read again,
  up to 3 times, and then the read fails. More than a page of one item, or
  an item outside the range asked for, fails the read. A failed read
  replaces no stock. Neither list asks for the empty page after the last.
  A page with fewer or more rows than `totalResults` promises (or than a
  full page, for stock), or a record sent twice in a read, fails the read.
- **Errors.** dlt retries 429s and server errors. Any other error answer
  fails the read rather than loading nothing.

Orders and receivers merge on their key, with their nested rows, so a reread
window replaces each with its latest state, and reading a window twice
changes nothing. Stock is replaced in full by every read that includes it.
Any caller loads it with `kit.windowed.load`; it imports no orchestrator and
keeps no dlt state of its own.

A connection's raw dataset is named for the connection, not its customer.
Changing `customer_id` or `facility_id` under the same name would leave the
old customer's orders and receipts in place beside the new one's, all
staged as that connection. To read another customer or facility, add a new
connection, or turn the old one off and drop it with `source_drop`, which
deletes its raw dataset, before reusing its name.

## Changes after a row's window

Extensiv moves an order's or receipt's `lastModifiedDate` when it changes,
so the change is listed on the day it happened, and the read of that day
replaces the row. Until then, the row is as it was when last read. An order
deleted in Extensiv keeps its last row.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/extensiv/<connection>/orders`, `order_billing` and `receivers` are daily-partitioned
  in the client's reporting time zone, from `history_start` through today.
  `raw/extensiv/<connection>/stock` is unpartitioned and read in full by
  every run that includes it.
- `extensiv_<connection>_load` is startable by hand for any partition or
  range, and is serialized on the `extensiv-<connection>` exclusive-resource
  tag. A failed window is retried in place. One connection's failure never
  fails another's job.
- A connection's `schedule` block adds
  `extensiv_<connection>_refresh_schedule`, stopped at first. A daily tick
  reads yesterday and today as one window, and a weekly tick reads today and
  the 7 days before it, so ticks overlap. Each reads stock too.
- The lane is daily.
- A first load is a Dagster backfill of the days you want.
- Coverage (`extensiv.<connection>` in `pipelines.coverage`) moves to a
  window's end once every table has every earlier day. It stops at the last
  facility midnight a read has passed (`kit.windowed.read_days`), so when
  the facility's time zone differs from the reporting one, every requested
  partition can be loaded while coverage shows an earlier time. Stock read
  less often than orders can hold it back further.

Another orchestrator can call the same `load` with its own windows.

## Settings

In `client.yaml`, under `sources.extensiv.<connection>`, one block per
customer and facility:

```yaml
sources:
  extensiv:
    east:
      customer_id: "12"
      facility_id: "3"
      time_zone: America/New_York
      history_start: 2024-01-01
      schedule: {refresh: daily}
```

- The connection's name, `east` here, names its dataset,
  `raw_extensiv_east`, and its settings file (`extensiv_east.json`).
  A setting directly under `extensiv` fails, asking for a connection name.
- `customer_id` and `facility_id`: the Extensiv customer and facility
  (warehouse) IDs, whole numbers above 0.
- `time_zone`: the facility's IANA time zone, such as `America/New_York`.
  Extensiv writes and filters its times in it.
- `history_start`: the first day of orders and receipts, `YYYY-MM-DD`, in the
  reporting time zone.
- `schedule.refresh`: optional; `daily` or `weekly`.

`extensiv_<connection>.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds
`client_id`, `client_secret` and `user_login_id` (see
[Extensiv credentials](../credentials/extensiv.md)). `ANALYTICS_ENVIRONMENT`
selects the target: local runs load
`<state root>/extensiv_<connection>/local/extensiv_<connection>.duckdb`,
and development and production load the warehouse `client.yaml` names.
