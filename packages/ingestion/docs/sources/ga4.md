# GA4 reports
`ga4.source.load_ga4(env)` reads a fixed set of daily reports for one GA4
property through the Google Analytics Data API v1beta (`runReport` and
`getMetadata`). It is our own small client, not dlt's verified
`google_analytics` source: that source only appends days after the last load,
so it never corrects days GA4 is still processing, and it reads its settings
from dlt's secrets file. With `ga4` listed in `client.yaml`, the code location
registers the manual `ga4_reports_load` job, which run monitoring stops after
1,800 seconds. A `schedule` block adds `ga4_reports_refresh_schedule`,
stopped at first, at the `schedule.refresh` [cadence](../client-configuration.md#schedules-and-lanes):
`daily` or `weekly`. GA4's block takes only `refresh`: the first day comes
from `history_start`.

```yaml
sources:
  ga4:
    history_start: 2024-01-01  # first day to load, in the property's time zone
    schedule:                  # optional; omit to run only by hand
      refresh: "0 6 * * *"     # optional; the default
```

`ga4.json` holds `property_id`, the numeric property ID as a string (not a
`G-` measurement ID), and `service_account`, the service-account key JSON as
an object. Add the service account's email as a Viewer on the property. The
credential asks Google only for the `analytics.readonly` scope.

| Table | One row per | Holds |
| --- | --- | --- |
| `traffic_acquisition` | Day, session source, medium, campaign and default channel group | Sessions, engaged sessions, users, new users, page views, key events, purchases, revenue, engagement time |
| `landing_pages` | Day and landing page, without its query string | Sessions, engaged sessions, users, new users, key events, purchases, revenue |
| `ecommerce_items` | Day, item ID, name, brand and category | Items viewed, added to cart and purchased; item revenue |
| `events` | Day and event name | Event count, users, event value |
| `devices_geo` | Day, device category and country | Sessions, engaged sessions, users, new users, key events, purchases, revenue |
| `report_evidence` | Report, day and run | Row count; whether GA4 thresholded, sampled, truncated or folded rows into `(other)`; the property's time zone and currency |
| `dimensions`, `metrics` | Field in the property's catalog, custom fields included | Replaced in full by each run's first batch |

`model.REPORTS` defines the reports. Every column has a description. User
counts are distinct users within one row, so they never add up across rows or
days. Revenue is in the property's currency, recorded in `report_evidence`.

- **Window.** Each run rereads the last 14 days it covered, because GA4
  processes a day for 24 to 48 hours and changes key-event attribution for up
  to 12 days ([report windows](../adding-a-source.md#report-windows)). Days are in the property's
  time zone, which GA4 reports, and end at yesterday there. One run reads at
  most 90 days, so a long history catches up over several runs.
- **Updates.** A reread day replaces every row of that report and day (merge,
  delete-insert on `date`), so a row whose dimension values changed, such as
  `(not set)` becoming a real source, does not survive. A day that GA4 now
  returns empty keeps its older rows; its evidence row records the zero.
  Nothing else is deleted.
- **Pages.** One request per report and day, 100,000 rows per page, ordered by
  every dimension so offset pages never overlap.
- **Progress.** Days load in batches of seven. Each batch is one dlt load that
  also saves its loaded-through date in dlt source state, so progress advances
  only with its rows. Moving `history_start` reloads from the new start.
- **Requests.** Rate limits (429) and server errors get at most four retries
  that honour `Retry-After`; then the run fails with Google's message. Each
  request has a 10-second connect and 120-second read timeout.
- **Recovery.** A failed read keeps the batches already loaded. A failed load
  keeps its package, and the next run loads it before reading again.
- **Limits.** One property per client. Realtime and funnel reports, the
  BigQuery event export, and OAuth user sign-in are out of scope.

The run loads the `raw_ga4` tables in `<state root>/ga4/local/ga4.duckdb`.
The tests use a fake Data API; no live read has run yet.
