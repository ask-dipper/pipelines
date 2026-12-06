# Google Search Console
`analytics_ingestion.google_search_console` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
It reads one Search Console property's performance data and sitemaps through
the Search Console API (`webmasters/v3`), as one dlt `rest_api` config. The
code location registers it when `client.yaml` lists `google_search_console`.

## What it loads

Into the dataset `raw_google_search_console`:

| Table | Kind | One row per | Holds |
| --- | --- | --- | --- |
| `site_daily` | windowed on `date` | Day, country, device | Google's accurate property totals |
| `page_daily` | windowed on `date` | Day, page, country, device (aggregated by page) | Performance by page |
| `query_daily` | windowed on `date` | Day, query, page, country, device | Performance by query |
| `search_appearance_daily` | windowed on `date` | Day, search appearance (rich results and so on) | Performance by result type |
| `sitemaps` | snapshot | Submitted sitemap | Replaced in full by each load that includes it |
| `sites` | snapshot | The property | The service account's permission level |

Each performance row holds `clicks`, `impressions`, `ctr` and `position`
(average topmost position) for web search, with the property's `site_url`.
`query_daily` leaves out the queries Google anonymizes, and Google keeps at
most 50,000 rows a day for it, so its sums fall below `site_daily`. Staging
models `stg_google_search_console__*` rename and type every table but
`sites`.

## How it reads

`source.windowed()` is the source: the manifest above, `TABLES`, and the
reads behind it. Any caller loads it with `kit.windowed.load(source, env,
(start, end), tables)`; it imports no orchestrator and keeps no dlt state.

- **Days.** Search Console labels its days in Pacific time. A window
  `[start, end)` reads every Pacific day it touches with the Search Analytics
  `query` method, `dataState: all`, so fresh, still-changing days load too.
- **Paging.** dlt pages with `startRow` and `rowLimit` (25,000) until a page
  is empty.
- **Replacement.** Each performance table merges with `delete-insert` on the
  property and day: a day read again is replaced whole, so a day Google
  finalizes keeps only its final rows. Search Console deletes nothing else.
- **Search appearance.** Search Console groups search appearance with no
  other dimension, so `search_appearance_daily` is read one day at a time.
- **Late data.** Google publishes a day two to three days late and revises
  fresh days, so a caller rereads the `LATE_DAYS` (4) days before today.
- **Auth.** `kit.google.GoogleAuth` signs each request with the service
  account and refreshes the token when due.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- One asset per table, `raw/google_search_console/<table>`. The performance
  tables are daily-partitioned in the reporting time zone, from
  `history_start` through today; `sites` and `sitemaps` are unpartitioned.
- `google_search_console_load` is startable by hand for any partition, range
  or table. A failed window or snapshot is retried twice.
- A `schedule` block adds `google_search_console_refresh_schedule` at the
  `schedule.refresh`
  [cadence](../client-configuration.md#schedules-and-lanes), `daily` or
  `weekly`, stopped at first. Each tick reads today and the 4 days before it
  as one window, with the snapshots.
- A first load is a Dagster backfill of the days you want. Search Console
  keeps 16 months; days before that load nothing.
- Coverage (`google_search_console` in `pipelines.coverage`) moves to the end
  of the window's last finished Pacific day, once every table has every
  earlier day, so a reporting zone east of Pacific never claims a Pacific day
  still in progress. Recent days are fresh data and may still change.

## Settings

In `client.yaml`, under `sources.google_search_console`:

- `history_start`: the first day, `YYYY-MM-DD`, in the reporting time zone.
- `schedule.refresh` (optional): `daily` or `weekly`.

`google_search_console.json` holds `site_url`, the property, and
`service_account`, a key with access to it
([credentials](../credentials/google-search-console.md)). A load writes
`raw_google_search_console` in
`<state root>/google_search_console/<environment>/google_search_console.duckdb`
locally, or the client's warehouse remotely.

## Before the first real run

Offline tests prove the paging, the day replacement and the Pacific days.
Load one day and compare `site_daily`'s clicks with the Search Console
Performance report for that day.
