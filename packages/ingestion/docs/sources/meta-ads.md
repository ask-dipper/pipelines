# Meta Ads
`analytics_ingestion.meta_ads` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
that reads one ad account from Meta's Marketing API (Graph API v27.0) with
dlt's REST client. The code location registers it when `client.yaml` lists
`meta_ads`. Staging reads its tables as the `meta_ads` dbt source.

## What it loads

Dataset `raw_meta_ads`:

| Table | Content | Kind |
| --- | --- | --- |
| `ad_accounts` | The ad account: currency and time zone | Snapshot: one row, replaced on every read |
| `campaigns`, `ad_sets`, `ads` | Objects changed in the window, archived ones included | Windowed on `updated_time`, merged on `id` |
| `campaign_ids`, `ad_set_ids`, `ad_ids` | Every id Meta lists now, with when the listing began | Snapshot, replaced on every read |
| `ad_creatives` | The creative each of those ads shows | Read through `ads`, merged on `id` |
| `ad_images`, `ad_videos` | Library images and videos those creatives name | Read through `ad_creatives`, merged on `id` |
| `ad_insights` | Daily ad-level delivery, spend and video metrics | Windowed on `date_start`, merged on `ad_id`, `date_start` |
| `ad_insights_age_gender`, `ad_insights_placement`, `ad_insights_device` | The same days split by age and gender, by platform and placement, by device platform | Windowed on `date_start`, merged on the key and the breakdown values |
| `ad_insights_hourly` | Spend, impressions and clicks by hour of the account's day | Windowed on `date_start`, merged on the key and the hour |

- **Actions.** Conversions, their values and their cost per action land in
  nested tables (`ad_insights__actions`, `__action_values`,
  `__cost_per_action_type`; the age, placement and device tables carry the
  first two), one row per action type, with columns for the 1-day click,
  7-day click and 1-day view windows. Meta stopped returning the 7-day and
  28-day view windows on 2026-01-12. Three-second video views are the
  `video_view` action.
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

`source.META_ADS` is the source: the manifest above and one dlt source per
window. Any caller loads it with
`kit.windowed.load(META_ADS, env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor. Every table merges on its key, so reading a
window twice is harmless.

- **Objects** are filtered with Meta's `filtering` on `updated_time` inside
  `[start, end)`, so a one-day window reads only that day's changes.
- **Deletes.** Meta keeps a deleted object as `DELETED` but no longer lists
  it, and rejects `DELETED` as a status filter. So `campaign_ids`,
  `ad_set_ids` and `ad_ids` list every id Meta has now, ids only, each row
  with `listed_at`, when the listing began, and are replaced on every read.
  Raw keeps a deleted object's row; staging marks its `status` and
  `effective_status` `DELETED` when the latest listing left it out and it
  was last read before that listing began. Its row stays, because insights
  still name it.
- **Creatives, images and videos** are looked up by id through the window's
  ads, fifty at a time (`?ids=` and `adimages?hashes=`). Changing an ad's
  creative changes the ad, so the window finds every creative newly in use.
  One unreadable id fails Meta's whole lookup, so the lookup is asked again
  one id at a time and an id Meta will not show this token is skipped.
- **Insights** read every ad account day the window touches, in the
  account's time zone: a UTC day touches two Los Angeles days. Each
  breakdown is its own request, because Meta allows these breakdowns only on
  their own. Reach is left out of the breakdowns, since it does not add up
  across rows. Meta keeps 13 months of hourly data, so the hourly read starts
  no earlier than 390 days ago, and reports no conversions or video by hour.
- **Requests.** Pages hold 100 rows, or 50 for ads, and each insights
  request asks for one day. Meta answers bigger requests, hourly insights
  over a week especially, with HTTP 500 "An unknown error occurred" (code 1)
  or "Please reduce the amount of data". dlt's session retries HTTP 429,
  server errors and Meta's passing faults (codes 1 and 2, "Service
  temporarily unavailable", even as HTTP 400), with a timeout. Meta reports
  throttling as HTTP 400, which is not retried: the window fails with Meta's
  own message.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- Every table but `ad_accounts` and the three id listings is a
  daily-partitioned asset (`raw/meta_ads/<table>`) in the client's reporting
  time zone, from `history_start` through today. Those four are
  unpartitioned, read in full by each refresh. A creative, image or video asset reads its parents for the
  day without storing them.
- `meta_ads_load` is startable by hand for any tables and days, and is
  serialized on the `meta-ads` exclusive-resource tag. Run monitoring stops a
  run after two hours.
- A `schedule` block adds `meta_ads_refresh_schedule`, stopped at first.
  Because Meta revises conversions after the fact, each tick rereads the
  last seven days and today.
- A first load is a Dagster backfill of the days you want. Meta keeps about
  37 months of insights.

Another orchestrator can call the same `load` with its own windows.

## Known limits

- A creative, image or video edited without its ad changing is read again
  only when a later window's ads name it.
- Conversions Meta revises after the last refresh of their day are seen only
  when that day is read again.

## Settings

In `client.yaml`, under `sources.meta_ads`:

- `history_start`: the first day to load, `YYYY-MM-DD`, in the ad account's
  time zone.
- `schedule.refresh`: optional; `daily` or `weekly`.

`meta_ads.json` holds `access_token` and `ad_account_id`, the `act_` ID of the
ad account ([credentials](../credentials/meta-ads.md)). Use a system user
token from Meta Business Settings with the `ads_read` permission on that ad
account; it covers insights, breakdowns and the image and video library.
Local runs load `<state root>/meta_ads/local/meta_ads.duckdb`.
