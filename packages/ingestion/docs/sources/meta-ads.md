# Meta Ads
`analytics_ingestion.meta_ads` provides four windowed sources
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
under the shared `meta_ads` connector that read one ad account from Meta's
Marketing API (Graph API v27.0) with dlt's REST client:

- `meta_ads_objects` — ad account, campaigns, ad sets, ads, listed IDs,
  creatives, and library images and videos.
- `meta_ads_insights` — daily ad-level insights and their nested action tables.
- `meta_ads_breakdowns` — daily ad-level breakdowns (age/gender, placement,
  device) and their nested action tables.
- `meta_ads_hourly` — hourly ad-level delivery insights.

The code location registers each source listed in `client.yaml`. Staging reads
each source's tables as its own dbt source (`meta_ads_objects`,
`meta_ads_insights`, `meta_ads_breakdowns`, `meta_ads_hourly`).

## What it loads

Each source loads its own dataset (`raw_<source>`):

### `meta_ads_objects` (`raw_meta_ads_objects`)

| Table | Content | Kind |
| --- | --- | --- |
| `ad_accounts` | The ad account: currency and time zone | Snapshot: one row, replaced on every read |
| `campaigns`, `ad_sets`, `ads` | Objects changed in the window, archived ones included | Windowed on `updated_time`, merged on `id` |
| `campaign_ids`, `ad_set_ids`, `ad_ids` | Every id Meta lists now, with when the listing began | Snapshot, replaced on every read |
| `listings` | When each ids table's latest listing began | Written with each ids table, merged on `listed_table` |
| `ad_creatives` | The creative each of those ads shows | Read through `ads`, merged on `id` |
| `ad_images`, `ad_videos` | Library images and videos those creatives name | Read through `ad_creatives`, merged on `id` |

### `meta_ads_insights` (`raw_meta_ads_insights`)

| Table | Content | Kind |
| --- | --- | --- |
| `ad_insights` | Daily ad-level delivery, spend and video metrics | Windowed on `date_start`, merged on `ad_id`, `date_start` |

### `meta_ads_breakdowns` (`raw_meta_ads_breakdowns`)

| Table | Content | Kind |
| --- | --- | --- |
| `ad_insights_age_gender`, `ad_insights_placement`, `ad_insights_device` | Daily ad delivery split by age and gender, by platform and placement, and by device platform | Windowed on `date_start`, merged on the key and the breakdown values |

### `meta_ads_hourly` (`raw_meta_ads_hourly`)

| Table | Content | Kind |
| --- | --- | --- |
| `ad_insights_hourly` | Spend, impressions and clicks by hour of the account's day | Windowed on `date_start`, merged on the key and the hour |

- **Actions.** Conversions, their values and their cost per action land in
  nested tables (`ad_insights__actions`, `__action_values`,
  `__cost_per_action_type` in `raw_meta_ads_insights`; the age, placement and
  device tables in `raw_meta_ads_breakdowns` carry the first two), one row per
  action type, with columns for the 1-day click, 7-day click and 1-day view
  windows. Meta stopped returning the 7-day and 28-day view windows on
  2026-01-12. Three-second video views are the `video_view` action.
- **Video metrics.** Plays, ThruPlays, 25 to 100% watched, 30-second views
  and average watch time are columns; Meta reports each as a list, and the
  source keeps its `video_view` figure.
- **Creatives.** A creative's `image_hash` and `video_id` name the library
  image and video it shows; images and videos found in its story or asset
  feed spec are read too.
- **Values.** Dates are in the ad account's time zone and money values are
  exact decimals in its currency. Budgets are in the currency's minor units,
  such as cents. Nested settings, such as targeting, are JSON columns.
- **Empty tables.** A read creates every table it is asked for, the nested
  action tables included, so staging finds one empty rather than missing.

## How it reads

Graph errors preserve the final HTTP status. A 429 or a Meta throttle code
raises `MetaRateLimit` (a `MetaApiError`), even when the HTTP response looks
like an access denial. Other permission failures remain ordinary API errors.

`source.META_ADS_OBJECTS`, `source.META_ADS_INSIGHTS`,
`source.META_ADS_BREAKDOWNS`, and `source.META_ADS_HOURLY` are the four
sources: each has its manifest and one dlt source per window. Any caller loads
one with `kit.windowed.load(source, env, (start, end), tables)`; they import
no orchestrator and keep no cursor. Every table merges on its key (snapshots
replace), so reading a window twice is harmless. Every source fetches the ad
account object so insight sources know `timezone_name`; only `meta_ads_objects`
writes `ad_accounts`.

- **Objects** are filtered with Meta's `filtering` on `updated_time` inside
  `[start, end)`, so a one-day window reads only that day's changes.
- **Deletes.** Meta keeps a deleted object as `DELETED` but no longer lists
  it, and rejects `DELETED` as a status filter. So `campaign_ids`,
  `ad_set_ids` and `ad_ids` list every id Meta has now, ids only, each row
  with `listed_at`, when the listing began, and are replaced on every read.
  Each listing also writes its start to `listings`, one row per ids table,
  once every page is read, so a listing that finds nothing still counts.
  Raw keeps a deleted object's row; staging marks its `status` and
  `effective_status` `DELETED` when the latest listing left it out and it
  was last read before that listing began. Its row stays, because insights
  still name it.
- **Creatives, images and videos** are looked up through the window's ads,
  fifty at a time: creatives by node id (`GET /{id}`, skipping `code 100,
  subcode 33` unreadable objects), library images through `adimages?hashes=`,
  and library videos through `advideos` with `id IN` filtering (so non-library
  or page-owned videos the token cannot inspect directly are omitted instead
  of failing with code 10). Changing an ad's creative changes the ad, so the
  window finds every creative newly in use.
- **Insights** read every ad account day the window touches, in the
  account's time zone: a UTC day touches two Los Angeles days. Each
  breakdown is its own request, because Meta allows these breakdowns only on
  their own. Reach is left out of the breakdowns, since it does not add up
  across rows. Meta keeps 13 months of hourly data, so `meta_ads_hourly`
  refuses windows starting earlier than 390 days ago (`HOURLY_RETENTION`),
  and reports no conversions or video by hour.
- **Requests.** Pages hold 100 rows, 50 for ads and 500 for insights, and
  each insights request asks for one day. Meta takes about as long to answer
  an insights page whatever it holds, 6 to 20 seconds for a breakdown, so
  bigger pages mean a shorter read; the breakdown tables are also read side
  by side. Meta answers bigger requests, hourly insights over a week and
  pages of 2,500 breakdown rows especially, with HTTP 500 "An unknown error
  occurred" (code 1) or "Please reduce the amount of data". dlt's session retries HTTP 429,
  server errors and Meta's passing faults (codes 1 and 2, "Service
  temporarily unavailable", even as HTTP 400), with a timeout. Meta reports
  throttling as HTTP 400, which is not retried: the window fails with Meta's
  own message.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs
each source independently while serializing them against Meta's ad-account
rate limit:

- Every table except `ad_accounts` and the three id listings in
  `meta_ads_objects` is a daily-partitioned asset (`raw/<source>/<table>`) in
  the client's reporting time zone, from `history_start` through today. Those
  four snapshots are unpartitioned: `ad_accounts` is read in full by each
  daily or weekly refresh, and the three id listings only by
  `meta_ads_objects_weekly_audit_schedule`, early each Sunday. A
  creative, image or video asset reads its parents for the day without storing
  them.
- Each source exposes a startable `<source>_load` job
  (`meta_ads_objects_load`, `meta_ads_insights_load`,
  `meta_ads_breakdowns_load`, `meta_ads_hourly_load`), serialized on the shared
  `meta-ads` API-budget tag (`analytics/api-budget: meta-ads`). Run monitoring
  stops a run after two hours.
- A `schedule` block adds `<source>_refresh_schedule`, stopped at first, and
  for `meta_ads_objects`, `meta_ads_insights`, and `meta_ads_hourly` when set
  to `hourly`, adds `<source>_daily_audit_schedule` (queuing behind active
  loads once a day). Each source has its own reread overlap and history-load
  chunk size:

| Source | `rerun_days` (audit / daily refresh) | `days_per_run` (history load) |
| --- | --- | --- |
| `meta_ads_objects` | 2 | 14 |
| `meta_ads_insights` | 7 | 7 |
| `meta_ads_breakdowns` | 3 (7d weekly audit) | 2 |
| `meta_ads_hourly` | 2 | 7 |

- Because Meta revises conversions for up to seven days (`7d_click`),
  `meta_ads_insights` rereads the last seven days and today (on its daily
  audit when `hourly`, or on every refresh when `daily`/`weekly`).
  `meta_ads_breakdowns` rereads the last three days and today on every
  refresh, and the last seven on `meta_ads_breakdowns_weekly_audit_schedule`,
  early each Sunday. At
  `hourly`, `meta_ads_objects` runs a narrow incremental refresh of today's
  updated ad objects (plus recovery) using `READ_FROM` while leaving
  `ad_accounts` to `meta_ads_objects_daily_audit_schedule`; `meta_ads_insights`
  and `meta_ads_hourly` read today (day-grain) on hourly ticks and reread
  their `rerun_days` on `<source>_daily_audit_schedule`. At `daily` or `weekly`,
  `<source>_refresh_schedule` reads `ad_accounts` and `rerun_days` directly
  with no daily audit schedule. Each audit schedule is on while its
  source's refresh schedule is. Every scheduled run also extends back to the earliest
  incomplete or missed day, a bounded span at a time, so missed ticks do not
  leave silent gaps.
- For coverage ([ADR 0041](../../../../docs/adrs/0041-publish-source-coverage-from-ingestion.md)),
  `meta_ads_insights`, `meta_ads_breakdowns`, and `meta_ads_hourly` publish the
  end of the last completed ad-account calendar day held in full (rather than
  a partial day's `window_end`), whereas `meta_ads_objects` publishes at the end
  of its `updated_time` window (held back by its snapshots).
- A first load is a Dagster backfill of the days you want. Meta keeps about
  37 months of daily insights and 13 months of hourly insights.

Another orchestrator can call the same `load` with its own windows.

## Known limits

- A creative, image or video edited without its ad changing is read again
  only when a later window's ads name it.
- Conversions Meta revises after the last refresh of their day are seen only
  when that day is read again.

## Settings

Meta errors keep the status, code and throttling advice. Ingestion masks
the access token if Meta repeats it in the message.

In `client.yaml`, list any combination of `sources.meta_ads_objects`,
`sources.meta_ads_insights`, `sources.meta_ads_breakdowns`, and
`sources.meta_ads_hourly`:

- `history_start`: the first day to load, `YYYY-MM-DD`, partitioned at midnight
  in the client's `reporting_time_zone`. For insight sources, each window reads
  every ad-account day it touches; for `meta_ads_objects`, `updated_time` is
  filtered at those reporting-zone midnight bounds directly. When the ad
  account's time zone is ahead of `reporting_time_zone` (for example a Tokyo
  ad account with an `America/Los_Angeles` reporting zone, where Jan 1
  midnight LA is 17:00 Jan 1 Tokyo), pick an earlier `history_start` date so
  the full first account day is covered. Because `meta_ads_objects` filters
  `campaigns`, `ad_sets`, and `ads` on `updated_time` rather than delivery
  date, set `meta_ads_objects.history_start` early enough to cover when the
  campaigns, ad sets, and ads referenced by insights were last updated (or
  retain older objects copied from an existing dataset). Set
  `meta_ads_hourly.history_start` to a `reporting_time_zone` date whose midnight
  falls at or after the ad-account-zone cutoff midnight (390 account-calendar
  days back, `HOURLY_RETENTION`) — `meta_ads_hourly` checks the first account
  day each window touches and refuses earlier dates (e.g. with
  `America/New_York` reporting and an `America/Los_Angeles` account, start one
  day after the LA cutoff date because NY midnight falls at 21:00 on the prior
  LA day) — and keep `meta_ads_insights` and `meta_ads_breakdowns` within Meta's
  ~37-month replay window even when migrating older rows from `raw_meta_ads`
  (keep copied older history in raw, since Meta rejects insight requests older
  than ~37 months with error 3018 and backfills would otherwise fail).
- `schedule.refresh`: optional; `hourly`, `daily`, or `weekly` for
  `meta_ads_objects`, `meta_ads_insights`, and `meta_ads_hourly`; `daily` or
  `weekly` for `meta_ads_breakdowns`. On accounts where `meta_ads_hourly` is
  active alongside `meta_ads_insights` and `meta_ads_breakdowns`, watch Meta's
  shared `meta-ads` ad-account quota when running `meta_ads_hourly` hourly
  (its full-day hourly insights queries consume more API score than daily
  insights).
- `schedule.audits.daily.at`: optional quoted `"HH:MM"` time of day for
  `<source>_daily_audit_schedule` when `schedule.refresh` is `hourly`.

`meta_ads.json` is shared by all four sources and holds `access_token` and
`ad_account_id`, the `act_` ID of the ad account
([credentials](../credentials/meta-ads.md)). Use a system user token from Meta
Business Settings with the `ads_read` permission on that ad account; it covers
insights, breakdowns and the image and video library. Local runs load
`<state root>/<source>/local/<source>.duckdb`.
