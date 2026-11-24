# TikTok Ads
`tiktok_ads.source.load_tiktok_ads(env)` reads one advertiser account through
the TikTok API for Business (Marketing API) v1.3. This is not the TikTok for
Developers API that serves a creator's own videos. It uses dlt's REST client
rather than the declarative REST API source, because the report window comes
from saved state, splits into chunks, and errors arrive in the response body.
Staging reads these tables as the `tiktok_ads` dbt source. With `tiktok_ads` listed in
`client.yaml`, the code location registers the `tiktok_ads_load` job, which
run monitoring stops after 1800 seconds. A `schedule` block adds
`tiktok_ads_refresh_schedule` at the `schedule.refresh`
[cadence](../client-configuration.md#schedules-and-lanes): `daily` or `weekly`.

| Table | Read | Key |
| --- | --- | --- |
| `campaigns` | `campaign/get/`, in full every run | `campaign_id` |
| `ad_groups` | `adgroup/get/`, in full every run | `adgroup_id` |
| `ads` | `ad/get/`, in full every run; image IDs in `ads__image_ids` | `ad_id` |
| `videos` | `file/video/ad/search/`, the creative library's videos | `video_id` |
| `images` | `file/image/ad/search/`, the creative library's images | `image_id` |
| `identities` | `identity/get/`, the accounts ads post as | `identity_id` |
| `spark_ad_posts` | `tt_video/list/`, TikTok posts authorized for Spark Ads | `item_id` |
| `ad_daily_report` | `report/integrated/get/`, basic ad report with video engagement | `ad_id`, `stat_time_day` |
| `ad_age_gender_daily_report` | The same, audience report by age band and gender | plus `age`, `gender` |
| `ad_platform_daily_report` | The same, audience report by device platform | plus `platform` |
| `ad_placement_daily_report` | The same, audience report by placement | plus `placement` |

Ads join to the creative library on `video_id` and through `ads__image_ids`
to `image_id`, to Spark Ads posts on `tiktok_item_id` = `item_id`, and to
identities on `identity_id`. Video engagement covers plays, 2- and 6-second
views, 25/50/75/100% views and average watch time, in every report.

- **Report window.** Every report in a run reads the same days. A run given
  `start` and `end` reads just those days and leaves the saved place alone, so
  Dagster can backfill or retry any range. Otherwise, since TikTok updates
  attributed conversions for days after the fact, each run re-reads the 7
  days before the last day it covered, up to today in `reporting_time_zone` ([report windows](../adding-a-source.md#report-windows)). The
  first run starts on the day of `schedule.start`, or 7 days back without a
  schedule, and no run reads before it. After missed runs the next run catches
  up from the last covered day, at most 180 days per run; later runs continue
  from there. Each request spans at most 30 days, TikTok's limit for daily
  reports. Report days are in the advertiser account's time zone.
- **Updates and deletions.** TikTok leaves deleted campaigns, ad groups and
  ads out of entity lists and reports unless asked, so every request asks for
  all statuses. Deleted entities therefore stay listed with their status, and
  deleted ads' spend stays in the report. Rows merge on their keys and nothing
  is deleted: a report row TikTok stops returning stays.
- **Errors.** TikTok answers most errors, including rate limits, with HTTP 200
  and a nonzero `code` in the body. The run fails with that code and message,
  never the token, and the next run repeats the window. dlt's default session
  retries HTTP rate limits and server errors and gives each request a timeout.
- **Fields.** Only the documented fields in `tiktok_ads.listings` and
  `tiktok_ads.reports` are kept, all as source text. Metric values stay
  TikTok's strings, in the account currency.
- **Empty tables.** A run creates every table, even one with nothing to read,
  so staging finds it empty rather than missing.
- **Recovery.** The last covered day is dlt state that loads with the package.
  A failed load keeps its package, and the next run loads it before reading
  again.

`tiktok_ads.json` holds `access_token`, a long-term advertiser access token,
and `advertiser_id`, the numeric ad account ID as a string. Create a developer
app in the [TikTok API for Business portal](https://business-api.tiktok.com/portal),
request the Ads Management, Reporting, Creative Management (library videos
and images) and TikTok Accounts (identities and Spark Ads posts) scopes, and
authorize it for the ad account to get the token. A token issued before those
scopes were added must be authorized again. The run loads `raw_tiktok_ads` in
`<state root>/tiktok_ads/<environment>/tiktok_ads.duckdb` locally, or the
client's warehouse remotely.

Not yet verified against the live API: the requested metric and entity field
names, the `primary_status` filter on `campaign/get/` and `ad/get/` (documented
for ad groups), the rate limit codes, whether an `end_date` on the
advertiser's tomorrow is accepted for accounts behind UTC, the `placement`
audience dimension, `identity/get/` answering under `data.identity_list`, and
whether a 30-day audience request at ad level stays under TikTok's size limit
(code 40067). Check them in the first live load.
