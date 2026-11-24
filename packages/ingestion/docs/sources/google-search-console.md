# Google Search Console
`analytics_ingestion.google_search_console` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-load-each-source-as-a-window-dagster-chooses.md)).
The code location registers it when `client.yaml` lists
`google_search_console`.

## What it loads

Into the dataset `raw_google_search_console`, for one Search Console
property:

| Table | Grain | Kind |
| --- | --- | --- |
| `site_daily` | Day, country, device | Windowed: Google's accurate totals |
| `page_daily` | Day, page, country, device (aggregated by page) | Windowed |
| `query_daily` | Day, query, page, country, device | Windowed |
| `search_appearance_daily` | Day, search appearance (rich results and so on) | Windowed |
| `sitemaps` | Submitted sitemap | Snapshot, replaced each run |
| `sites` | The property and the service account's permission | Snapshot, replaced each run |

Each performance row holds `clicks`, `impressions`, `ctr` and `position`
(average topmost position) for web search. `query_daily` leaves out the
queries Google anonymizes, and Google keeps at most 50,000 rows a day for it,
so its sums fall below `site_daily`. Staging models
`stg_google_search_console__*` rename and type every table but `sites`.

## How it reads

`source.read(env, site_url, start, end)` is one dlt `rest_api` config over the
Search Console API (`webmasters/v3`), signed in with a service account
(`kit.google.GoogleAuth`, which refreshes the token when due).

- Search Console labels its days in Pacific time. A window reads every
  Pacific day it touches with the Search Analytics `query` method,
  `dataState: all`, so fresh, still-changing days load too.
- dlt pages with `startRow` and `rowLimit` (25,000) until a page is empty.
- Each table merges with `delete-insert` on the property and day: a day read
  again is replaced whole, so a day Google finalizes keeps only its final rows.
- Search Console groups search appearance with no other dimension, so
  `search_appearance_daily` is read one day at a time.

It keeps no dlt state of its own, so there is nothing to resume or repair.

## How it runs

`kit.partitioned` builds everything else:

- `raw/google_search_console/google_search_console_raw` is daily-partitioned
  in the client's reporting time zone, from `history_start` through today.
- `google_search_console_load` is startable by hand for any partition or
  range. A failed window is retried twice.
- A `schedule` block adds `google_search_console_refresh_schedule`, stopped at
  first. Each tick reads today and the four days before it, since Google
  revises its last two or three days.
- A first load is a Dagster backfill of the days you want. Search Console
  keeps 16 months; days before that load nothing.
- Coverage (`google_search_console` in `pipelines.coverage`) moves to a
  window's end once every earlier day has loaded. Recent days are fresh data
  and may still change.

## Settings

In `client.yaml`, under `sources.google_search_console`:

- `site_url`: the property, `sc-domain:example.com` for a domain property or
  a URL prefix ending in `/`, such as `https://www.example.com/`.
- `history_start`: the first day, `YYYY-MM-DD`, in the reporting time zone.
- `schedule.refresh`: optional; `daily` or slower.

`google_search_console.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds
`service_account`, a service account key with access to the property
([credentials](../credentials/google-search-console.md)). Local runs load
`<state root>/google_search_console/local/google_search_console.duckdb`.

## Before the first real run

Offline tests prove the paging, the day replacement and the Pacific days.
Load one day and compare `site_daily`'s clicks with the Search Console
Performance report for that day.
