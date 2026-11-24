# Meta Ads
`meta_ads.source.load_meta_ads(env)` reads one ad account
from Meta's Marketing API (Graph API v27.0) with dlt's REST client. It loads
the client's warehouse remotely and local DuckDB locally. Staging reads its
tables as the `meta_ads` dbt source. With `meta_ads` listed in `client.yaml`, the code location registers the
`meta_ads_load` job. A `schedule` block adds `meta_ads_refresh_schedule` at
the `schedule.refresh` [cadence](../client-configuration.md#schedules-and-lanes): `daily` or `weekly`.

- **Objects.** Each run reads the ad account and every campaign, ad set, ad,
  ad creative, library image (`ad_images`) and library video (`ad_videos`),
  including archived ones. Meta rejects `DELETED` as a status filter, so
  deleted objects are not listed; rows already loaded stay. Each table
  merges on `id`, so a rerun updates rows in place. Nothing is deleted. A creative's `image_hash` and
  `video_id` name the library image and video it shows.
- **Insights.** Daily ad-level delivery and spend merge on `ad_id` and
  `date_start`. Conversions, their values and their cost per action land in
  `ad_insights__actions`, `ad_insights__action_values` and
  `ad_insights__cost_per_action_type`, one row per action type, with columns
  for the 1-day click, 7-day click and 1-day view windows. Meta stopped
  returning the 7-day and 28-day view windows on 2026-01-12. Video metrics
  (plays, ThruPlays, 25 to 100% watched, 30-second views and average watch
  time) are columns of `ad_insights`; Meta reports each as a list, and the
  loader keeps its `video_view` figure. Three-second video views are the
  `video_view` action in `ad_insights__actions`.
- **Breakdowns.** The same days are read again split by age and gender
  (`ad_insights_age_gender`), by platform and placement
  (`ad_insights_placement`) and by device platform (`ad_insights_device`),
  one request and one table each, because Meta allows these breakdowns only
  on their own. Each holds spend, impressions, clicks, link clicks and video
  metrics, with actions and action values in nested tables; reach is left
  out, since it does not add up across rows and Meta drops it with
  breakdowns after 13 months. `ad_insights_hourly` holds spend, impressions
  and clicks by hour in the ad account's time zone; Meta reports no
  conversions or video metrics by hour and keeps 13 months of hourly data,
  so older days are not asked for. Each merges on `ad_id`, `date_start` and
  its breakdown values.
- **Window.** Days are in the ad account's time zone, which Meta reports, so
  today and the day of `schedule.start` are read there
  ([report windows](../adding-a-source.md#report-windows)). The first run starts on that day, or 28
  days back without a schedule. Because Meta revises conversions after the
  fact, each later run rereads the 28 days before the last covered day, and no
  run starts before `schedule.start`. A run reads at most 90 days, so a long
  history loads over several runs. Meta keeps about 37 months of insights, so
  a run never starts more than 1,080 days ago.
- **Recovery.** The last covered day is saved in dlt state with the load, so a
  failed run never skips days. A run without local state takes the saved state
  from the warehouse first. A failed load keeps its package, and the next
  run loads it before reading again.
- **Requests.** Pages hold 500 rows, or 50 for ad creatives, whose large
  specs make Meta answer bigger pages with HTTP 500. dlt's default HTTP
  session retries HTTP 429 and server errors and gives each request a timeout. Meta reports throttling as HTTP 400, which
  is not retried: the run fails with Meta's own message, and the next run
  resumes from the last loaded day.
- **Values.** Dates are in the ad account's time zone and money values are
  exact decimals in its currency, as `ad_accounts` records. Budgets are in the
  currency's minor units, such as cents. Nested settings, such as targeting,
  are JSON columns.
- **Empty tables.** A run creates every table, the nested action tables
  included, even with nothing to read, so staging finds it empty rather than
  missing.

`meta_ads.json` holds `access_token` and `ad_account_id`, the `act_` ID of the
ad account. Use a system user token from Meta Business Settings with the
`ads_read` permission on that ad account; it covers insights, breakdowns and
the image and video library. Locally, the run loads `raw_meta_ads`
in `<state root>/meta_ads/local/meta_ads.duckdb`.
