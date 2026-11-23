# Google Ads
`google_ads.source.load_google_ads(env)` reads one Google Ads account through
Google Ads API v26. Each read is one Google Ads Query Language (GAQL) query
sent to the REST `googleAds:search` method, through dlt's REST client. The
source does not use dlt's verified `google_ads` source: that source is a
preliminary stub with four replace-only tables and no performance metrics, and
it adds the `google-ads` SDK. Staging reads these tables as the `google_ads` dbt source. With
`google_ads` listed in `client.yaml`, the code location registers the
`google_ads_load` job, which run monitoring stops after 1800 seconds. A
`schedule` block adds `google_ads_refresh_schedule` at the `schedule.refresh`
[cadence](../client-configuration.md#schedules-and-lanes): `daily` or `weekly`.

| Table | Read | Key |
| --- | --- | --- |
| `customer` | `customer`, in full every run | `customer_id` |
| `campaigns` | `campaign` with its budget, in full every run | `campaign_id` |
| `ad_groups` | `ad_group`, in full every run | `ad_group_id` |
| `ads` | `ad_group_ad`, in full every run | `ad_group_id`, `ad_id` |
| `campaign_daily` | `campaign` metrics by day | `campaign_id`, `date` |
| `ad_daily` | `ad_group_ad` metrics by day | `ad_group_id`, `ad_id`, `date` |
| `shopping_product_daily` | `shopping_performance_view` by campaign, product and day | `campaign_id`, `product_item_id`, `date` |
| `keyword_daily` | `keyword_view` by keyword and day | `ad_group_id`, `criterion_id`, `date` |
| `geo_daily` | `geographic_view` by campaign, country and day | `campaign_id`, `country_criterion_id`, `location_type`, `date` |

Every row also carries `customer_id`. Each report has impressions, clicks,
`cost_micros` (millionths of the account currency), conversions, conversion
value, all conversions, all conversion value and view-through conversions.

- **Report window.** Google keeps attributing conversions to past days for the
  conversion window, 30 days by default, so each run re-reads the 30 days
  before the last day it covered, up to today in `reporting_time_zone`
  ([report windows](../adding-a-source.md#report-windows)). The first run starts on the day of
  `schedule.start`, or 30 days back without a schedule. No read starts before
  `schedule.start`, and while it is in the future the run reads no report.
  After missed runs the next run catches up from the last covered day, at most 180 days per run;
  later runs continue from there. Report days are in the Ads account's time
  zone, which the `customer` table records.
- **Totals.** `campaign_daily` is the only report with all Performance Max
  spend. Performance Max has no ad or keyword rows, so `ad_daily` and
  `keyword_daily` do not add up to it. `geo_daily` stays at campaign level,
  because Google splits it by ad group when an ad group field is selected, and
  Performance Max has no ad groups.
- **Updates and deletions.** Entity reads include removed campaigns, ad
  groups and ads, which keep their `REMOVED` status. Rows merge on their keys
  and nothing is deleted: a report row Google stops returning stays.
- **Errors.** Google answers errors with an HTTP status and a JSON `error`.
  The run fails with that status and message, each Google Ads error code and
  message, such as `authorizationError=DEVELOPER_TOKEN_NOT_APPROVED`, and the
  request ID, never the token. The next run repeats the window. A row that
  lacks one of its table's keys also fails the run, naming the table and key,
  before anything is saved. dlt's default session retries rate limits (HTTP 429)
  and server errors and gives each request a timeout.
- **Fields.** Only the fields in `google_ads.source` are kept, all as source
  text. Google sends 64-bit integers such as `cost_micros` as strings, so they
  stay exact. Lists, such as an ad's `final_urls`, are kept as JSON text.
- **Empty tables.** A run creates every table, even one with nothing to read,
  so staging finds it empty rather than missing.
- **Recovery.** The last covered day is dlt state that loads with the package.
  A run that fails while reading saves nothing, so the next run repeats its
  window. A run that fails while loading keeps its package, with the new
  covered day, and the next run loads it before reading again.

`google_ads.json` holds:

- `developer_token`: the Google Ads API developer token, from the API Center
  of a Google Ads manager account. Live reads need Explorer or Basic access,
  which Google approves by hand.
- `customer_id`: the 10-digit Ads account ID, without dashes.
- `login_customer_id` (optional): the 10-digit manager account ID, when the
  service account reaches the Ads account through a manager account.
- `service_account`: the service account's JSON key, as an object. Enable the
  Google Ads API in its Google Cloud project, and add the service account's
  email as a read-only user on the Ads account.

The run loads `raw_google_ads` in
`<state root>/google_ads/<environment>/google_ads.duckdb` locally, or the
client's warehouse remotely.

Not yet verified against the live API: the field names for each report, the
service account's access, the retry of quota errors, the shape of Google's
error details, that Google returns every report key (a missing
`segments.productItemId` or `countryCriterionId` fails the run), and that
`geo_daily` keeps Performance Max rows. Check them in the first live load.
Google retires API v26 around October 2027; upgrade `VERSION` in `google_ads.source` before then.
