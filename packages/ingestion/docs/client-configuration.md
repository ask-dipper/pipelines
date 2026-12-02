# Client configuration

Each client has one checked-in, non-secret `client.yaml`
([ADR 0030](../../../docs/adrs/0030-ship-a-toolkit-with-one-deployment-per-client.md)),
parsed by the `analytics_client_config` package. The code location reads it
when definitions load. Shopify customer loads read
it again when the run starts. The path is
`ANALYTICS_CLIENT_CONFIG`, or the mounted `/etc/analytics/client.yaml`. A file
that does not parse stops the code location from loading; the error names the
file and the field.

```yaml
version: 1
client: example-brand
reporting_time_zone: America/Los_Angeles
warehouse: snowflake
sources:
  shopify_orders:
    history_start: 2023-03-01  # the first day of order updates, reporting time zone
    schedule:
      refresh: every_5_minutes  # no faster than the source's lane
  shopify_customers:
    history_start: 2024-01-01  # the first day of customer updates, reporting time zone
    schedule:
      refresh: daily
    collect_tax_id: false
    approved_metafields:
      - {namespace: custom, key: loyalty_tier}
  shopify_products:
    schedule:
      refresh: hourly
  shopify_inventory:
    schedule:
      refresh: hourly
  shopify_sessions:
    history_start: "2025-01-01"  # first report day, in the reporting time zone
    schedule: {refresh: hourly}
  shopify_landing_pages:
    history_start: "2025-01-01"
    schedule: {refresh: daily}
  shopify_costs:
    history_start: "2025-01-01"
    schedule: {refresh: hourly}
  shopify_store_credit_transactions:  # gift cards, summaries, subscriptions alike
    history_start: "2025-01-01"
    schedule: {refresh: hourly}
  shopify_inventory_history:
    history_start: "2025-01-01"
    schedule: {refresh: daily}
  shopify_discounts:
    history_start: "2024-01-01"
    schedule: {refresh: daily}
  loop_returns:
    shop_id: gid://shopify/Shop/1
    history_start: "2024-06-01"
    schedule: {refresh: hourly}
  tiktok_ads:
    history_start: "2026-01-01"
    schedule: {refresh: daily}
  google_ads:
    history_start: "2026-01-01"
    schedule: {refresh: daily}
  bigquery:
    vendor_export:
      project: vendor-project
      dataset: merchant_export
      billing_project: my-billing
      location: US
      history_start: 2024-01-01
      tables:
        inventory_by_item: {keep_history: true}
  snowflake:
    heap:                    # a vendor's data share, mounted as a database
      database: HEAP_SHARE
      schema: heap
      warehouse: LOADING
      history_start: 2024-01-01
      tables:
        users:
        sessions: {window_column: time, primary_key: [session_id]}
  google_sheets:
    catalog:                 # a named connection: raw_google_sheets_catalog, google_sheets_catalog.json
      tables:
        product_catalog: {spreadsheet_id: <ID>, tab_id: 0}
        stock: {spreadsheet_id: <ID>, tab_id: 1789, daily_snapshots: true}
  impact_radius:
    history_start: "2024-06-01"
    schedule: {refresh: hourly}
  klaviyo:
    history_start: 2024-01-01
    schedule: {refresh: daily}
  roster:
    history_start: 2024-01-01
    schedule: {refresh: daily}
  fairing:
    history_start: 2024-01-01
    schedule: {refresh: daily}
  northbeam:
    history_start: 2024-01-01
    schedule: {refresh: daily}
  okendo:
  postscript:
    history_start: 2024-01-01
    schedule: {refresh: daily}
  rivo:
    history_start: 2024-01-01
    schedule: {refresh: daily}
  veracore:
    oms:                     # one VeraCore system: raw_veracore_oms, veracore_oms.json
      history_start: 2024-01-01
      schedule: {refresh: daily}
  gorgias:
    history_start: 2024-01-01
    schedule: {refresh: daily}
  ga4:
    history_start: 2024-01-01
    schedule: {refresh: daily}
  google_search_console:
    history_start: 2025-08-01
    schedule: {refresh: daily}
  meta_ads_objects:
    history_start: 2026-01-01  # set no later than the earliest insights source
    schedule: {refresh: daily}
  meta_ads_insights:
    history_start: 2026-01-01  # first day to backfill, in reporting_time_zone
    schedule: {refresh: daily}
  meta_ads_breakdowns:
    history_start: 2026-01-01
    schedule: {refresh: daily}
  meta_ads_hourly:
    history_start: 2026-01-01
    schedule: {refresh: daily}
alerts:
  slack:
    dagster_url: https://dagster.example.com
dbt:
  build_after_loads: true
pipes:
  helpdesk:  # the client's own pipe, pipes/helpdesk.yaml in its repository
    schedule: {refresh: daily}
```

- **Sources.** A source registers its assets, jobs and schedules only when
  `sources` lists it. A customer, BigQuery or Snowflake load
  whose source is no longer listed fails before it reads anything.
- **Connections.** BigQuery, Snowflake, VeraCore and Google Sheets list each
  connection under a name of the client's choosing (ADR 0067, ADR 0069). Each
  connection loads on its own: settings file `<connector>_<name>.json`, dataset
  `raw_<source>_<name>`, job `<source>_<name>_load`. Connection names are scoped
  to their connector, so two connectors may reuse the same connection name, and
  a connection may share a toolkit source or connector name.
- **Schedules.** A configured refresh schedule starts stopped and runs in the
  client's `reporting_time_zone`. See [schedules and lanes](#schedules-and-lanes).
- **Options.** The [source guides](../README.md#source-guides) describe the
  settings for each source.
- **Alerts.** With `alerts.slack` set, the code location registers
  `slack_run_failure_alert`, a run failure sensor that runs from the start and
  watches every code location. Each message names the job, code location, run
  ID and the first line of the error, and links `<dagster_url>/runs/<run ID>`
  when `dagster_url` is set. A post that fails or gets a non-2xx response fails
  the sensor tick, so Dagster shows it.
- **Pipes.** Each of the client's own pipes that `pipes` lists gets a load
  job, and a schedule when it names a cadence. See
  [a client's own pipes](pipes.md#a-clients-own-pipes).
- **dbt builds.** `dbt.build_after_loads: true` starts the transformations
  code location's `dbt_build_after_loads` sensor, which builds the client's
  dbt project once loads have changed raw data. See
  [building after loads](../../transformations/README.md#building-after-loads).

`dg check defs` and `tests/test_definitions.py` load `tests/client.yaml`,
which lists the sources whose definitions load without credential files.
Other tests write their own file.

## Schedules and lanes

The toolkit sets no source's schedule
([ADR 0040](../../../docs/adrs/0040-schedule-sources-by-lane.md)). It gives each
schedulable source a lane: how often its load can run for most brands. The
client names how often it wants the load to run in `schedule.refresh`, which a
`schedule` block requires.

| `schedule.refresh` | Runs |
| --- | --- |
| `every_5_minutes`, `every_15_minutes` | At that interval |
| `hourly` | Once an hour |
| `daily` | Once a day, at `schedule.at` or between 06:00 and 06:59 |
| `weekly` | Sunday, at `schedule.at` or between 06:00 and 06:59 |

A daily or weekly refresh may name the time of day it starts in
`schedule.at`, quoted, on the 24-hour clock, in the reporting time zone, such
as `at: "00:00"`
([ADR 0063](../../../docs/adrs/0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md)).
A faster cadence takes no `at`.

A lane is a floor. A client may name the lane's fastest cadence or any slower
one; a faster one fails when `client.yaml` is parsed, and the error lists the
cadences the source accepts.

| Lane | Fastest cadence | Sources | Why |
| --- | --- | --- | --- |
| `sub_hourly` | `every_5_minutes` | `shopify_orders` | Each tick reads the orders changed since the last read; a day's first rereads yesterday and today and lists every order ID |
| | | `google_sheets.<connection>` | Each tab has its own load, one read of that tab |
| `quarter_hourly` | `every_15_minutes` | `shopify_sessions` | Hourly rows that Shopify fills in through the hour; a refresh rereads yesterday and today with a few ShopifyQL queries, against a budget all ShopifyQL sources share |
| `hourly` | `hourly` | `shopify_products` | Every run reads the whole catalog |
| | | `shopify_inventory` | Every run reads every location's inventory levels |
| | | `shopify_costs` | A row per sale; a refresh rereads yesterday and today |
| | | `shopify_store_credit_transactions` | A row per transaction; a refresh rereads yesterday and today |
| | | `loop_returns` | A refresh rereads yesterday's and today's changed returns, a few pages |
| | | `impact_radius` | A refresh rereads yesterday's and today's actions, a page |
| `daily` | `daily` | `shopify_landing_pages` | Daily rows; a refresh rereads yesterday and today |
| | | `shopify_gift_cards`, `shopify_store_credit_summaries`, `shopify_subscriptions` | Shopify's daily totals; a refresh rereads yesterday and today |
| | | `shopify_discounts` | A refresh rereads yesterday's and today's changed discounts with every code of each |
| | | `shopify_customers` | A refresh rereads yesterday's and today's changed customers and lists every customer's ID, 250 a request |
| | | `klaviyo` | A refresh rereads recent events and routine snapshots; a separate weekly run reads segment membership and the profile ID list |
| | | `roster` | A refresh rereads yesterday and today and every contact, a quarter of an hour or more |
| | | `fairing` | A refresh rereads yesterday's and today's changed responses and lists every response's ID, a thousand a request at 100 requests a minute |
| | | `northbeam` | A refresh exports the last week of attributed ad performance, which Northbeam reprocesses a few times a day; one export, then its files |
| | | `okendo` | Every run reads every review, 100 a request at two requests a second |
| | | `postscript` | A refresh rereads yesterday's and today's changed subscribers, 25 a request, about 1,600 requests on a large shop; every subscriber's ID is listed weekly |
| | | `rivo` | A refresh rereads the last three days of points events, widget events and metrics, which Rivo recomputes, and every customer, redemption, referral and setting, 250 a request; points events are reread weekly for revocations |
| | | `veracore.<connection>` | A refresh rereads yesterday's and today's warehouse orders, packages and cancellations, and every offer and its stock; VeraCore asks that stock be read after the day's orders, not through the day |
| | | `gorgias` | A refresh rereads yesterday's and today's changed tickets, messages, customers, events and surveys, and every user, team and tag |
| | | `google_ads`, `meta_ads_insights`, `meta_ads_breakdowns`, `tiktok_ads` | Platforms report per day and restate recent days |
| | | `meta_ads_objects`, `meta_ads_hourly` | A refresh rereads today and the two days before it; objects read changed campaigns, ad sets, ads and creatives, hourly reads hourly delivery |
| | | `ga4` | Reports are per day; a refresh rereads today and the 13 days before it |
| | | `google_search_console` | Google publishes days two to three days late; a refresh rereads today and the 4 days before it |
| | | BigQuery connections | One billed query job per table; a refresh rereads yesterday and today and every snapshot |
| | | Snowflake connections | One query per table on the connection's warehouse, which bills while it runs; a refresh rereads yesterday and today and every snapshot |

The lanes are estimates from each load's cost and its source's limits, not measurements
across brands; they live in `LANES` in `packages/client-config`.

Unless `schedule.at` names it, the minute of every schedule is a stable
offset derived from the schedule's name, so schedules at one cadence do not
all start together. Dagster shows
each schedule's cron expression.

Each schedule whose cadence `client.yaml` sets carries three tags, so a tool
such as Dipper can change the cadence and the time of day without knowing the
sources
([ADR 0046](../../../docs/adrs/0046-tag-the-schedules-client-yaml-times.md),
[ADR 0063](../../../docs/adrs/0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md)):
`analytics/cadence-setting` names the setting, such as
`sources.shopify_orders.schedule.refresh`, `analytics/cadences` lists the
cadences its lane allows, fastest first, separated by spaces, and
`analytics/time-setting` names where `at` goes, such as
`sources.shopify_orders.schedule.at`, set or not. Fixed weekly maintenance schedules have no client cadence setting.

Each startable load job carries `analytics/dataset`, the name of
the dataset its rows land in, such as `raw_klaviyo` or `raw_shopify_orders`,
so a tool such as Dipper can say where a source's data goes
([ADR 0053](../../../docs/adrs/0053-name-each-loads-dataset-on-its-job.md)). The
tag holds a name only, never where the warehouse is or how to sign in to it.

The startable job `raw_look` takes one of those dataset names and reports, as
run metadata, each of its tables with the columns and types the warehouse
stores, or one named `table` with up to 5 of its rows
([ADR 0055](../../../docs/adrs/0055-look-at-a-raw-dataset-through-a-job.md)). It
loads nothing, refuses a dataset no load names, and runs only against a
warehouse, not the local target's DuckDB files. Sample rows are raw and may
hold personal data.

The startable job `google_sheets_tabs` takes a Google Sheets `connection`'s
name and a `spreadsheet_id` and reports, as run metadata, each of that
spreadsheet's tabs with its `tab_id` and title
([ADR 0068](../../../docs/adrs/0068-name-a-google-sheets-tab-by-its-id.md)), so
a tool can find the `tab_id` `client.yaml` needs from the title a person
knows. It reads with the connection's key, reads no cells and loads nothing,
and it is there before `client.yaml` lists the connection.

A BigQuery, Snowflake or Google Sheets connection lists what it loads the
same way, under `tables`, by the name of the raw table each loads into
([ADR 0071](../../../docs/adrs/0071-list-and-drop-a-connections-tables-one-way.md)).
A table taken out of `tables` stops loading and keeps its table in
`raw_<source>_<connection>`. The startable job `source_table_drop` takes that
`table`'s name, `<source>.<connection>.<table>`, such as
`google_sheets.catalog.stock`, and no dataset or SQL. It deletes the table,
the listing of its keys (`<table>_keys`) when it was windowed, what dlt
remembers of them and the materializations of their assets, and reports
`source`, `dataset`, `table`, `dropped` and `assets` as run metadata. A
table listed again under the same name then starts from nothing.

It refuses:

- a name that is not `<source>.<connection>.<table>`;
- a source whose connections list no `tables`;
- a connection `client.yaml` doesn't list under that source;
- a table the connection still lists;
- a connection whose load is queued or running.

Run again, it finds no table and says so. To delete everything a connection
loaded, take the connection out of `client.yaml` and start `source_drop`
with `<source>.<connection>`.

Ingestion still reads these environment values and mounted files, because they
differ by environment or hold secrets:

| Setting | Meaning |
| --- | --- |
| `ANALYTICS_CLIENT_CONFIG` | Path of `client.yaml` (default `/etc/analytics/client.yaml`) |
| `ANALYTICS_ENVIRONMENT` | `local` loads DuckDB under the state root; `development`/`production` load the warehouse `client.yaml` names; `ci` is refused |
| `ANALYTICS_INGESTION_STATE_ROOT` | Durable state root shared by every source (default `/var/lib/analytics/ingestion`) |
| `ANALYTICS_SOURCE_SECRETS_ROOT` | Folder of settings files such as `shopify.json` or `bigquery_<connection>.json` (default `/run/secrets/sources`) |
| `SLACK_WEBHOOK_PATH` | File holding the Slack incoming-webhook URL. Required when `alerts.slack` is set; not read otherwise |
| `DUCKLAKE_CATALOG_HOST`, `DUCKLAKE_CATALOG_PORT`, `DUCKLAKE_CATALOG_DATABASE`, `DUCKLAKE_CATALOG_USER`, `DUCKLAKE_CATALOG_PASSWORD_PATH`, `DUCKLAKE_DATA_PATH` | The DuckLake's Postgres catalog, the file holding the catalog password, and the absolute folder for its Parquet files, when `warehouse: ducklake` |
| `SNOWFLAKE_*` | Account, user, role, database, warehouse and key path, when `warehouse: snowflake` |

The webhook URL is a secret, so it lives in a mounted file rather than an
environment value: Dagster stores environment values as location metadata (see
[one configuration path](../../../deploy/compose/README.md#one-configuration-path-for-code-locations-and-runs)).
The code location reads the file once, when definitions load. A missing,
unreadable or empty file, or one without an `https://hooks.slack.com/` URL,
stops the code location from loading. Errors name `SLACK_WEBHOOK_PATH` and
the file, never the URL.
