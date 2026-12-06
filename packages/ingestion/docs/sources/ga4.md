# GA4 reports
`analytics_ingestion.ga4` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
It reads a fixed set of daily reports for one GA4 property through the Google
Analytics Data API v1beta (`runReport` and `getMetadata`), with dlt's REST
client. It is not dlt's verified `google_analytics` source: that source only
appends days after the last load, so it never corrects days GA4 is still
processing, and it reads its settings from dlt's secrets file. The code
location registers it when `client.yaml` lists `ga4`.

## What it loads

| Table | Kind | One row per | Holds |
| --- | --- | --- | --- |
| `traffic_acquisition` | windowed on `date` | Day, session source, medium, campaign and default channel group | Sessions, engaged sessions, users, new users, page views, key events, purchases, revenue, engagement time |
| `landing_pages` | windowed on `date` | Day and landing page, without its query string | Sessions, engaged sessions, users, new users, key events, purchases, revenue |
| `ecommerce_items` | windowed on `date` | Day, item ID, name, brand and category | Items viewed, added to cart and purchased; item revenue |
| `events` | windowed on `date` | Day and event name | Event count, users, event value |
| `devices_geo` | windowed on `date` | Day, device category and country | Sessions, engaged sessions, users, new users, key events, purchases, revenue |
| `report_evidence` | windowed on `date` | Report and day, from its last read | Row count; whether GA4 thresholded, sampled, truncated or folded rows into `(other)`; the property's time zone and currency |
| `dimensions`, `metrics` | snapshot | Field in the property's catalog, custom fields included | Replaced in full by each load that includes it |

`model.REPORTS` defines the reports. Every column has a description. User
counts are distinct users within one row, so they never add up across rows or
days. Revenue is in the property's currency, recorded in `report_evidence`.

Staging reads these tables as the `ga4` dbt source. Each report and
`report_evidence` has a staging model of the same name, such as
`stg_ga4__traffic_acquisition`, keyed by `report_date` and the report's
dimensions. Revenue columns end in `_amount`, and
`stg_ga4__report_evidence.observed_at` is a UTC instant. Its `time_zone` has
a warning-level test that says when the property's zone is not the reporting
time zone. The catalog tables stay raw: no staging model reads a custom field.

## How it reads

`source.windowed(time_zone)` is the source: the manifest above, `TABLES`, and
the reads behind it. Any caller loads it with `kit.windowed.load(source, env,
(start, end), tables)`; it imports no orchestrator and keeps no dlt state.

- **Days.** A window `[start, end)` reads every day it touches in
  `time_zone`. Report days are in the property's time zone, which
  `report_evidence` records; pass that zone.
- **Reports.** One request per report and day, 100,000 rows per page, ordered
  by every dimension so offset pages never overlap. A day read again replaces
  every row of that report and day (merge, delete-insert on `date`), so a row
  whose dimension values changed, such as `(not set)` becoming a real source,
  does not survive. A day that GA4 now returns empty keeps its older rows;
  its evidence row records the zero.
- **Evidence.** One one-row request per report and day asks GA4 how many rows
  the day has and whether it withheld, grouped, sampled or truncated any. It
  merges on report and day, so it describes the last read.
- **Late data.** GA4 processes a day for 24 to 48 hours and changes key-event
  attribution for up to 12 days, so a caller rereads the `LATE_DAYS` (13)
  days before today.
- **Errors.** dlt's default session retries rate limits (429) and server
  errors and gives each request a timeout. Other errors fail the load with
  Google's message, never the credential. Rows are checked against the
  requested headers, and counts must be integers.
- **Limits.** One property per client. Realtime and funnel reports, the
  BigQuery event export, and OAuth user sign-in are out of scope.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it
with the client's `reporting_time_zone`:

- One asset per table, `raw/ga4/<table>`. The reports and their evidence are
  daily-partitioned in the reporting time zone, from `history_start` through
  today; the catalog tables are unpartitioned.
- `ga4_load` is startable by hand for any partition, range or table, and is
  serialized on the `ga4` exclusive-resource tag. A failed window or snapshot
  is retried twice.
- A `schedule` block adds `ga4_refresh_schedule` at the `schedule.refresh`
  [cadence](../client-configuration.md#schedules-and-lanes), `daily` or
  `weekly`, stopped at first. Each tick reads today and the 13 days before it
  as one window, with the catalog. It skips while a run of the job is active.
- A first load is a Dagster backfill of the days you want, run from the
  assets' page.
- Coverage (`ga4` in `pipelines.coverage`) moves to the end of the window's
  last finished day, in the reporting time zone, once every report has every
  earlier day and each catalog table has loaded; a day still in progress is
  read but not claimed.

## Settings

In `client.yaml`, under `sources.ga4`:

- `history_start`: the first day of reports, `YYYY-MM-DD`, in the reporting
  time zone.
- `schedule.refresh` (optional): `daily` or `weekly`.

`ga4.json` holds `property_id`, the numeric property ID as a string (not a
`G-` measurement ID), and `service_account`, the service-account key JSON as
an object. Add the service account's email as a Viewer on the property. The
credential asks Google only for the `analytics.readonly` scope.

A load writes `raw_ga4` in `<state root>/ga4/<environment>/ga4.duckdb`
locally, or the client's warehouse remotely. The tests use a fake Data API;
no live read has run yet.
