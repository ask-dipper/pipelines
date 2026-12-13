# TikTok Ads
`analytics_ingestion.tiktok_ads` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
It reads one advertiser account through the TikTok API for Business
(Marketing API) v1.3. This is not the TikTok for Developers API that serves a
creator's own videos. It uses dlt's REST client rather than the declarative
REST API source, because a window splits into report chunks and errors arrive
in the response body. Staging reads these tables as the `tiktok_ads` dbt
source. The code location registers it when `client.yaml` lists
`tiktok_ads`.

## What it loads

| Table | Kind | Read | Key |
| --- | --- | --- | --- |
| `campaigns` | snapshot | `campaign/get/` | `campaign_id` |
| `ad_groups` | snapshot | `adgroup/get/` | `adgroup_id` |
| `ads` | snapshot | `ad/get/`; image IDs in `ads__image_ids` | `ad_id` |
| `videos` | snapshot | `file/video/ad/search/`, the creative library's videos | `video_id` |
| `images` | snapshot | `file/image/ad/search/`, the creative library's images | `image_id` |
| `identities` | snapshot | `identity/get/`, the accounts ads post as | `identity_id` |
| `spark_ad_posts` | snapshot | `tt_video/list/`, TikTok posts authorized for Spark Ads | `item_id` |
| `ad_daily_report` | windowed on `stat_time_day` | `report/integrated/get/`, basic ad report by day, with video engagement | `ad_id`, `stat_time_day` |
| `ad_hourly_report` | windowed on `stat_time_hour` | The same, by hour | `ad_id`, `stat_time_hour` |
| `ad_age_gender_daily_report` | windowed on `stat_time_day` | Audience report by day, age band and gender | plus `age`, `gender` |
| `ad_platform_daily_report` | windowed on `stat_time_day` | Audience report by day and device platform | plus `platform` |
| `ad_placement_daily_report` | windowed on `stat_time_day` | Audience report by day and placement | plus `placement` |

Ads join to the creative library on `video_id` and through `ads__image_ids`
to `image_id`, to Spark Ads posts on `tiktok_item_id` = `item_id`, and to
identities on `identity_id`. Every report carries video engagement: plays,
2- and 6-second views, 25/50/75/100% views and average watch time.

## How it reads

`source.windowed(time_zone)` is the source: the manifest above, `TABLES`, and
the reads behind it. Any caller loads it with `kit.windowed.load(source, env,
(start, end), tables)`; it imports no orchestrator and keeps no dlt state.

- **Snapshot tables** are read in full by every load that includes them and
  replace the table. TikTok leaves deleted campaigns, ad groups and ads out
  unless asked, so every request asks for all statuses: deleted entities stay
  listed with their status.
- **Reports** read every day the window `[start, end)` touches in
  `time_zone`, in requests of at most 30 days, TikTok's limit for daily
  reports, or one day for the hourly report, and merge on their keys, so
  reading a day again replaces it. Report days and hours are in the
  advertiser account's time zone; pass that zone. Deleted ads' spend stays in
  the reports. A report row TikTok stops returning stays.
- **Late conversions.** TikTok updates attributed conversions for days after
  the fact, so a caller rereads the 7 days before today (the declaration's
  `rerun_days`).
- **Errors.** TikTok answers most errors, including rate limits, with HTTP 200
  and a nonzero `code` in the body. The load fails with that code and message,
  never the token. dlt's default session retries HTTP rate limits and server
  errors and gives each request a timeout.
- **Fields.** Only the documented fields in `tiktok_ads.listings` and
  `tiktok_ads.reports` are kept, all as source text. Metric values stay TikTok's strings, in the account currency.
- **Empty tables.** A load creates every table it reads, even one with
  nothing in it, so staging finds it empty rather than missing.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it
with the client's `reporting_time_zone`:

- One asset per table, `raw/tiktok_ads/<table>`. The reports, the hourly
  one included, are daily-partitioned in the reporting time zone, from `history_start` through
  today; today's partition reads up to the moment its run starts. The
  snapshot tables are unpartitioned, and every run that includes them reads
  them in full.
- `tiktok_ads_load` is startable by hand for any partition, range or table,
  and is serialized on the `tiktok-ads` exclusive-resource tag. A failed
  window or snapshot is retried twice.
- A `schedule` block adds `tiktok_ads_refresh_schedule` at the
  `schedule.refresh` [cadence](../client-configuration.md#schedules-and-lanes),
  `hourly`, `daily`, or `weekly`, stopped at first. At `hourly`, ticks refresh
  today's daily and hourly report partitions (plus any recoverable gap),
  skipping while a run is active, and pair with
  `tiktok_ads_daily_audit_schedule` (which queues behind active loads once a
  day to reload the snapshots and reread today and the 7 days before it). The
  three audience reports split every ad's day several ways, so an hourly
  refresh leaves them to the daily audit (the declaration's `reads`). At `daily` or `weekly`, each tick reads today,
  the 7 days before it, and snapshots with no daily audit schedule.
- A first load is a Dagster backfill of the days you want, run from the
  assets' page.
- Coverage (`tiktok_ads` in `pipelines.coverage`) moves to the end of the
  window's last finished day, in the reporting time zone, once every report has
  every earlier day and each snapshot table has loaded; a day still in
  progress is read but not claimed.

## Settings

TikTok can return an error in a successful HTTP response. Ingestion masks
echoes of the `Access-Token` header in both API and HTTP errors.

In `client.yaml`, under `sources.tiktok_ads`:

- `history_start`: the first day of reports, `YYYY-MM-DD`, in the reporting
  time zone.
- `schedule.refresh` (optional): `hourly`, `daily`, or `weekly`.
- `schedule.audits.daily.at` (optional): quoted `"HH:MM"` time of day for
  `tiktok_ads_daily_audit_schedule` when `schedule.refresh` is `hourly`.

`tiktok_ads.json` holds `access_token`, a long-term advertiser access token,
and `advertiser_id`, the numeric ad account ID as a string
([credentials](../credentials/tiktok-ads.md)); the token needs the Ads
Management, Reporting, Creative Management and TikTok Accounts scopes. A load writes `raw_tiktok_ads`
in `<state root>/tiktok_ads/<environment>/tiktok_ads.duckdb` locally, or the
client's warehouse remotely.

Not yet verified against the live API: the requested metric and entity field
names, the `primary_status` filter on `campaign/get/` and `ad/get/` (documented
for ad groups), the rate limit codes, whether an `end_date` on the
advertiser's tomorrow is accepted for accounts behind UTC, the `placement`
audience dimension, `identity/get/` answering under `data.identity_list`, and
whether a 30-day ad-level audience request stays under TikTok's size limit
(code 40067). Check them in the first live load.
