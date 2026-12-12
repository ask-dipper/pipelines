# Google Ads
`analytics_ingestion.google_ads` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
It reads one Google Ads account through Google Ads API v26. Each read is one
Google Ads Query Language (GAQL) query sent to the REST `googleAds:search`
method, through dlt's REST client, which follows `nextPageToken`. The source
does not use dlt's verified `google_ads` source: that source is a preliminary
stub with four replace-only tables and no performance metrics, and it adds the
`google-ads` SDK. Staging reads these tables as the `google_ads` dbt source.
The code location registers it when `client.yaml` lists `google_ads`.

## What it loads

| Table | Kind | Read | Key |
| --- | --- | --- | --- |
| `customer` | snapshot | `customer` | `customer_id` |
| `campaigns` | snapshot | `campaign` with its budget | `campaign_id` |
| `ad_groups` | snapshot | `ad_group` | `ad_group_id` |
| `ads` | snapshot | `ad_group_ad` | `ad_group_id`, `ad_id` |
| `campaign_daily` | windowed on `date` | `campaign` metrics by day | `campaign_id`, `date` |
| `ad_network_daily` | windowed on `date` | `ad_group_ad` metrics split by serving network | `ad_group_id`, `ad_id`, `ad_network_type`, `date` |
| `ad_daily` | windowed on `date` | `ad_group_ad` metrics by day | `ad_group_id`, `ad_id`, `date` |
| `shopping_product_daily` | windowed on `date` | `shopping_performance_view` by campaign, product and day | `campaign_id`, `product_item_id`, `date` |
| `keyword_daily` | windowed on `date` | `keyword_view` by keyword and day | `ad_group_id`, `criterion_id`, `date` |
| `geo_daily` | windowed on `date` | `geographic_view` by campaign, country and day | `campaign_id`, `country_criterion_id`, `location_type`, `date` |

Every row also carries `customer_id`. Each report has impressions, clicks,
`cost_micros` (millionths of the account currency), conversions, conversion
value, all conversions, all conversion value and view-through conversions,
except `shopping_product_daily`: Google refuses view-through conversions on
`shopping_performance_view` (`PROHIBITED_METRIC_IN_SELECT_OR_WHERE_CLAUSE`).

## How it reads

`source.windowed(time_zone)` is the source: the manifest above, `TABLES`, and
the reads behind it. Any caller loads it with `kit.windowed.load(source, env,
(start, end), tables)`; it imports no orchestrator and keeps no dlt state.

- **Snapshot tables** are read in full by every load that includes them,
  including removed campaigns, ad groups and ads with their `REMOVED` status,
  and replace the table.
- **Reports** read every day the window `[start, end)` touches in
  `time_zone`, with `segments.date BETWEEN` the first and last, and merge on
  their keys, so reading a day again replaces it. Report days are in the Ads
  account's time zone, which the `customer` table records; pass that zone.
  A report row Google stops returning stays.
- **Late conversions.** Google keeps attributing conversions to past days for
  the conversion window, 30 days by default, so a caller rereads the
  `LATE_DAYS` (30) days before today to see them.
- **Totals.** `campaign_daily` is the only report with all Performance Max
  spend. Use `ad_network_daily` instead of `ad_daily` for a network split;
  adding both reports counts the same performance twice. Performance Max has no ad or keyword rows, so `ad_daily` and
  `keyword_daily` do not add up to it. `geo_daily` stays at campaign level,
  because Google splits it by ad group when an ad group field is selected, and
  Performance Max has no ad groups.
- **Errors.** Google answers errors with an HTTP status and a JSON `error`.
  The load fails with that status and message, each Google Ads error code and
  message, such as
  `authorizationError=CLOUD_PROJECT_NOT_APPROVED_FOR_PRODUCTION`, and the
  request ID, never the token. A row that lacks one of its table's keys also
  fails the load, naming the table and key, before anything is saved. dlt's
  default session retries rate limits (HTTP 429) and server errors and gives
  each request a timeout.
- **Fields.** Only the fields in `google_ads.tables` are kept, all as source
  text. Google sends 64-bit integers such as `cost_micros` as strings, so they
  stay exact. Lists, such as an ad's `final_urls`, are kept as JSON text.
- **Empty tables.** A load creates every table it reads, even one with
  nothing in it, so staging finds it empty rather than missing.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it
with the client's `reporting_time_zone`:

- One asset per table, `raw/google_ads/<table>`. The reports are
  daily-partitioned in the reporting time zone, from `history_start` through
  today; today's partition reads up to the moment its run starts. The
  snapshot tables are unpartitioned, and every run that includes them reads
  them in full.
- `google_ads_load` is startable by hand for any partition, range or table,
  and is serialized on the `google-ads` exclusive-resource tag. A failed window
  or snapshot is retried twice.
- A `schedule` block adds `google_ads_refresh_schedule` at the
  `schedule.refresh` [cadence](../client-configuration.md#schedules-and-lanes),
  `hourly`, `daily`, or `weekly`, stopped at first. At `hourly`, ticks refresh
  today's partitioned reports (plus any recoverable gap), skipping while a
  run is active, and pair with `google_ads_daily_audit_schedule` (which
  queues behind active loads once a day to reload snapshot entities and reread
  today and the 30 days before it). At `daily` or `weekly`, each tick reads
  today, the 30 days before it, and snapshots with no daily audit schedule.
- A first load is a Dagster backfill of the days you want, run from the
  assets' page.
- Coverage (`google_ads` in `pipelines.coverage`) moves to the end of the
  window's last finished day, in the reporting time zone, once every report
  has every earlier day and each snapshot table has loaded; a day still in
  progress is read but not claimed.

## Settings

Google Ads errors keep the status, request ID and field details. If Google
echoes the bearer token, ingestion masks it before reporting the failure.

In `client.yaml`, under `sources.google_ads`:

- `history_start`: the first day of reports, `YYYY-MM-DD`, in the reporting
  time zone.
- `schedule.refresh` (optional): `hourly`, `daily`, or `weekly`.
- `schedule.audits.daily.at` (optional): quoted `"HH:MM"` time of day for
  `google_ads_daily_audit_schedule` when `schedule.refresh` is `hourly`.

`google_ads.json` holds:

- `customer_id`: the 10-digit Ads account ID, without dashes.
- `login_customer_id` (optional): the 10-digit manager account ID, when the
  service account reaches the Ads account through a manager account.
- `service_account`: the service account's JSON key, as an object. Enable the
  Google Ads API in its Google Cloud project, and add the service account's
  email as a read-only user on the Ads account.

There is no developer token: Google retired them on 9 September 2026, and its
API now takes access from the Cloud project that owns the service account
([developer token](https://developers.google.com/google-ads/api/docs/api-policy/developer-token)).
Enabling the API gives that project Test access, which reads only test
accounts; reading a real account needs Explorer or Basic access. A
`developer_token` left in an older `google_ads.json` is ignored.

A load writes `raw_google_ads` in
`<state root>/google_ads/<environment>/google_ads.duckdb` locally, or the
client's warehouse remotely.

Not yet verified against the live API: the field names for each report, the
service account's access, the retry of quota errors, the shape of Google's
error details, that Google returns every report key (a missing
`segments.productItemId` or `countryCriterionId` fails the load), and that
`geo_daily` keeps Performance Max rows. Check them in the first live load.
Google retires API v26 around October 2027; upgrade `VERSION` in
`google_ads.source` before then.
