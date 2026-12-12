# Loop Returns headers and lines
`analytics_ingestion.loop_returns` is the reference windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
The code location registers it when `client.yaml` lists `loop_returns`.

## What it loads

The `returns` table in `raw_loop_returns` holds the
shop, return and Shopify order IDs, state, created and updated times,
currency and six exact-decimal amounts. Each row keeps only those header
fields, the columns `source.RETURNS` declares (a `kit.rest.TableSpec`):
customer, address, tracking and free-text comments are never loaded. A
record without its IDs, state, times or currency fails the read before
anything loads. Loop writes a value it does not have, such as an amount, as
`""` or `N/A`; both load as null. A value of another type, such as an
amount that is not a number, fails the load. Keep the dataset separate from
any wider returns table.

The same response supplies `returns__return_lines` and `returns__exchange_lines`.
Staging joins each to its parent for shop, return, order and currency. The
line key within a return is `line_item_id` or `exchange_id`; a missing or
duplicate identifier fails the read. Each merge replaces both lists, so a
removed line disappears without another API request. A line refund and its
header total are different views of the same money; never sum both.

## How it reads

`source.windowed(shop_id)` is the source: a manifest with one windowed table,
`returns`, keyed on `(shop_id, return_id)` and filtered on `updated_at`, and a
dlt `rest_api` config for
`GET /warehouse/return/list` with `filter=updated_at`, `from`/`to` set to the
window (padded by a second, as the API's bounds may be exclusive),
`paginate=true` and 750 rows a page, waiting up to 180 seconds for each
page. It asks once for each return state (`open`, `closed`, `cancelled`,
`expired`, `review`): the list takes one state a request and, asked for
none, leaves cancelled and in-review returns out. Any caller loads it with `kit.windowed.load`; it imports no
orchestrator. dlt follows `nextPageUrl`, retries
failed requests, and merges rows on `(shop_id, return_id)`. A return changed
again later is read again in its new window and lands once, at its latest
state. The API's bare `[]` for an empty first page loads nothing.

It keeps no dlt state of its own, so there is nothing to resume or repair.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/loop_returns/returns` is daily-partitioned in the client's
  reporting time zone, from `history_start` through today. Today's partition
  reads up to the moment its run starts.
- `loop_returns_load` is startable by hand for any partition or range, and is
  serialized on the `loop-returns` exclusive-resource tag. A failed window is
  retried twice.
- A `schedule` block adds `loop_returns_refresh_schedule`, stopped at first,
  skipping while a run of the job is active. At `hourly`, it runs an
  incremental refresh of today's returns (and any recoverable gap) from five
  minutes before the end of that day's last read, and pairs with
  `loop_returns_daily_audit_schedule`, which queues behind active loads once a
  day to reread yesterday and today. At `daily` or `weekly`, the refresh reads
  yesterday and today with no daily audit schedule.
- A first load is a Dagster backfill of the days you want, run from the
  asset's page. It runs two days per run (`days_per_run`), each run reading
  its days as one window.
- A run started by hand without days catches up from the last loaded day. It
  refuses when the load is more than four days behind and asks for a history
  load.
- Coverage (`loop_returns` in `pipelines.coverage`) moves to a window's end
  once every earlier day has loaded.

Another orchestrator can call the same `load` with its own windows.

Loop does not delete returns; it cancels them. A cancelled return's update
is read like any other, so `returns` holds it as `cancelled`.

## Settings

In `client.yaml`, under `sources.loop_returns`:

- `shop_id`: the Shopify Shop GID the returns belong to.
- `history_start`: the first day of returns, `YYYY-MM-DD`, in the reporting
  time zone.
- `schedule.refresh`: optional; `hourly` or slower.
- `schedule.audits.daily.at`: optional quoted `"HH:MM"` time of day for
  `loop_returns_daily_audit_schedule` when `schedule.refresh` is `hourly`.

`loop_returns.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `api_key`, a Loop
API key with the Returns scope. `ANALYTICS_ENVIRONMENT` selects the target;
local runs load `<state root>/loop_returns/local/loop_returns.duckdb`.

## Before the first real run

Offline tests prove the paging, merge and window bounds. Confirm against the
live API that `filter=updated_at` is accepted and that `nextPageUrl` keeps
the `from`, `to` and `filter` values, by loading one day and comparing its
return IDs with a bounded read in Loop.
