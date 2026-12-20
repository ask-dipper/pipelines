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
- **Connections.** BigQuery, Snowflake, VeraCore, Extensiv and Google Sheets list each
  connection under a name of the client's choosing (ADR 0067, ADR 0069). Each
  connection loads on its own: settings file `<connector>_<name>.json`, dataset
  `raw_<source>_<name>`, job `<source>_<name>_load`. Connection names are scoped
  to their connector, so two connectors may reuse the same connection name, and
  a connection may share a toolkit source or connector name.
- **Schedules.** A configured refresh schedule starts stopped. Unless a calendar
  sets a different zone, it uses the client's `reporting_time_zone`. Daily and
  weekly audits start enabled but skip while the refresh is off. An audit
  you switch off stays off when the refresh resumes
  ([ADR 0088](../../../docs/adrs/0088-turn-audit-schedules-on-with-their-refresh.md)). See [schedules and lanes](#schedules-and-lanes).
- **Options.** The example shows each shape of block, not every source. The
  [source guides](../README.md#source-guides) describe the settings for each
  source, and `contract.json` lists them under `client_yaml.settings`.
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
- **Lake history and compaction.** On `warehouse: ducklake`,
  `ducklake.time_travel_days` (default 7) is how many days of snapshots the
  lake keeps. In development and production, `lake_maintenance` runs every
  night from the start on `lake_maintenance_schedule` in the 1:00 hour of the
  reporting time zone: it expires older snapshots in bounded batches, deletes
  files only expired snapshots read and orphaned files once they pass the
  settle period, and vacuums the Postgres catalog tables. It never runs beside
  a dbt build. One hour later, `lake_compaction_schedule` queues one
  `lake_compaction` run per idle enabled source or pipe under that source's
  exclusive-resource tag to flush inlined data, rewrite delete files, and merge
  adjacent Parquet files without racing loads
  ([ADR 0078](../../../docs/adrs/0078-keep-a-week-of-ducklake-history.md),
  [ADR 0090](../../../docs/adrs/0090-batch-ducklake-expiry-vacuum-catalog-and-compact-sources.md)).
  Another warehouse refuses the `ducklake` block.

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
| `every_5_minutes`, `every_15_minutes`, `every_30_minutes` | At that interval |
| `hourly` | Once an hour |
| `daily` | Once a day, at `schedule.at` or between 06:00 and 06:59 |
| `weekly` | Sunday, at `schedule.at` or between 06:00 and 06:59 |

A daily or weekly refresh may name the time of day it starts in
`schedule.at`, quoted, on the 24-hour clock, in the reporting time zone, such
as `at: "00:00"`
([ADR 0063](../../../docs/adrs/0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md)).
A faster cadence takes no `at`, and instead pairs windowed sources with a
companion daily audit (`<prefix>_daily_audit_schedule`) that reloads daily
snapshots and rereads recent days once a day
([ADR 0077](../../../docs/adrs/0077-pair-source-refreshes-with-described-audit-schedules.md)).
A source may also set `schedule.audits.daily.at` (when running faster than
daily on windowed tables) and `schedule.audits.weekly.at` (on sources with a
Sunday weekly audit, listed in `WEEKLY_AUDIT_SOURCES`) to override
the audit schedule's start time; omitted, the toolkit runs daily audits at
`06:xx` and Sunday weekly audits at `01:xx`.

The optional `calendar` under `schedule` or an individual audit overrides its
timing, not its job, table selection or on/off switch. The original
`refresh` and `at` remain the defaults. For example:

```yaml
schedule:
  refresh: hourly
  calendar:
    zone: America/New_York
    rules:
      - {start: "00:17", everyMinutes: 240, weekdays: [1, 2, 3, 4, 5]}
      - {start: "09:00", weekdays: [6, 7]}
    except: ["2027-01-01"]
    pauseUntil: "2026-12-28T13:00:00Z"
```

- Each of up to 32 windows starts once or repeats until just before
  `end` (default `"24:00"`). Split overnight windows at midnight.
  Use `weekdays` (Monday 1 to Sunday 7) or `monthDay` (1 to 31 or
  `firstWeekday`, Monday to Friday). Missing dates are skipped. Set
  `enabled: false` to retain a window without scheduling it. An empty list
  of rules removes every time without restoring the preset. Coincident
  starts run once. The minimum interval applies to the combined local
  starts, even across midnight. Daily and weekly audits use their own
  minimum intervals. `offsetMinutes` shifts all starts by up to a week.
- A named IANA zone changes the clock, not the reporting dates. Explicit
  windows skip nonexistent local times and run repeated times only at the
  later instant. `except` skips local dates after the shift. `pauseUntil`
  is a quoted UTC instant with whole seconds and a final `Z`. A hold skips
  starts without stopping the schedule, canceling work, or replaying ticks
  at the end. A pause by itself keeps the preset clock: a missing daily or
  weekly time can still run at the end of the gap after the pause expires.
  Hourly and faster presets keep their interval through a clock change,
  so they can run twice during a repeated hour.
  A manual run from a schedule's dry run keeps the table selection but bypasses automatic
  timing, pauses, exclusions and dependencies. A busy refresh still skips.
  A manual refresh starts the current window and leaves separate repairs
  to the scheduler. A manual audit can run with its refresh off. Neither
  changes a switch or uses that schedule's daily dependency start.
- Instead of time rules, `after: [orders_load, items_load]` waits for
  each named load's latest regular run to succeed that local day. The
  scheduler checks every minute and still waits for the source's minimum
  interval if yesterday's start was close to midnight. Audits, repairs
  and backfills do not count. An audit can wait for its own regular refresh.
  The `analytics/dependency-day` tag identifies the schedule and local date.
  Dagster can finish submitting an interrupted tick that day. After midnight
  it retires requests that were never submitted, not queued or running work.
  Retrying an input cannot start the schedule twice that day. Unknown inputs,
  inputs outside this code location and cycles between regular loads fail
  definition load.
- The `analytics/calendar` schedule tag is `{}` for a preset. Otherwise
  it gives the preset cron, reporting zone and validated calendar as
  `cron`, `zone` and `value`. See `client_yaml.calendar` in `contract.json`.

A lane is a floor. A client may name the lane's fastest cadence or any slower
one; a faster one fails when `client.yaml` is parsed, and the error lists the
cadences the source accepts.

| Lane | Fastest cadence |
| --- | --- |
| `sub_hourly` | `every_5_minutes` |
| `quarter_hourly` | `every_15_minutes` |
| `hourly` | `hourly` |
| `daily` | `daily` |

Each [source guide](../README.md#source-guides) names its source's fastest
cadence under Settings, and says what a refresh reads, which is why the lane
is what it is, under How it runs. `contract.json` lists every source's lane
under `client_yaml.lanes`.

The lanes are estimates from each load's cost and its source's limits, not measurements
across brands; they live in `LANES` in `packages/client-config`.

Unless `schedule.at` or `schedule.audits.<slot>.at` names it, the minute of
every schedule is a stable offset derived from the schedule's name, so
schedules at one cadence do not all start together. Dagster shows
each schedule's cron expression.

Every schedule carries `analytics/schedule-role` (`refresh`, `daily_audit`, or
`weekly_audit`) and a short description of what it loads
([ADR 0077](../../../docs/adrs/0077-pair-source-refreshes-with-described-audit-schedules.md)).
Each refresh schedule whose cadence `client.yaml` sets also carries three tags,
so a tool such as Dipper can change the cadence and the time of day without
knowing the sources
([ADR 0046](../../../docs/adrs/0046-tag-the-schedules-client-yaml-times.md),
[ADR 0063](../../../docs/adrs/0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md)):
`analytics/cadence-setting` names the setting, such as
`sources.shopify_orders.schedule.refresh`, `analytics/cadences` lists the
cadences its lane allows, fastest first, separated by spaces, and
`analytics/time-setting` names where `at` goes, such as
`sources.shopify_orders.schedule.at`, set or not. Daily and weekly audit
schedules carry `analytics/schedule-role` and `analytics/time-setting` (such as
`sources.shopify_orders.schedule.audits.daily.at` or
`sources.klaviyo.schedule.audits.weekly.at`), and queue behind active loads
without client cadence tags.

Each startable load job carries `analytics/dataset`, the name of
the dataset its rows land in, such as `raw_klaviyo` or `raw_shopify_orders`,
so a tool such as Dipper can say where a source's data goes
([ADR 0053](../../../docs/adrs/0053-name-each-loads-dataset-on-its-job.md)). The
tag holds a name only, never where the warehouse is or how to sign in to it.

The startable job `raw_look` takes one of those dataset names and reports, as
run metadata, each of its tables with the columns and types the warehouse
stores, or one named `table` with up to 5 of its rows
([ADR 0055](../../../docs/adrs/0055-look-at-a-raw-dataset-through-a-job.md)). It
loads nothing and refuses a dataset no load names. On the local target it
opens the DuckDB file of the source that loads the dataset, read-only, and
fails while a load writes that file. Sample rows are raw and may hold
personal data.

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
| `DUCKLAKE_CATALOG_HOST`, `DUCKLAKE_CATALOG_PORT`, `DUCKLAKE_CATALOG_DATABASE`, `DUCKLAKE_CATALOG_USER`, `DUCKLAKE_CATALOG_PASSWORD_PATH`, `DUCKLAKE_DATA_PATH` | The DuckLake's Postgres catalog, the file holding the catalog password, and the absolute directory or canonical `s3://bucket/prefix/` for its Parquet files (a bucket also needs the mounted writer JSON at `DUCKLAKE_S3_SETTINGS_PATH`), when `warehouse: ducklake` |
| `MOTHERDUCK_DATABASE`, `MOTHERDUCK_TOKEN_PATH` | The DuckLake database on MotherDuck and the file holding its access token, when `warehouse: motherduck` ([ADR 0096](../../../docs/adrs/0096-add-motherduck-as-a-serving-warehouse.md)). The token reaches DuckDB as `MOTHERDUCK_TOKEN`, never in the connection string |
| `SNOWFLAKE_*` | Account, user, role, database, warehouse and key path, when `warehouse: snowflake` |

The webhook URL is a secret, so it lives in a mounted file rather than an
environment value: Dagster stores environment values as location metadata (see
[one configuration path](../../../deploy/compose/README.md#one-configuration-path-for-code-locations-and-runs)).
The code location reads the file once, when definitions load. A missing,
unreadable or empty file, or one without an `https://hooks.slack.com/` URL,
stops the code location from loading. Errors name `SLACK_WEBHOOK_PATH` and
the file, never the URL.
