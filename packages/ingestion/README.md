# Ingestion

Owns dlt source extraction and loading, ingestion state and recovery, and the
ingestion Dagster code location. This independent Python project owns its
`src/`, `tests/`, dependency declarations, and uv lockfile.

```sh
./scripts/platform local check ingestion
./scripts/platform local dg ingestion list defs
```

Run commands from the repository root. Checks exercise an installed wheel,
strict typing, formatting, dependency compatibility, and blocked sibling imports.
The `scaffold_check` job verifies non-root execution in an isolated run directory
without a Docker socket.

## Client configuration

Each client has one checked-in, non-secret `client.yaml`
([ADR 0030](../../docs/adrs/0030-ship-a-toolkit-with-one-deployment-per-client.md)),
parsed by the `analytics_client_config` package. The code location reads it
when definitions load. Shopify customer loads and Loop Returns snapshots read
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
    schedule:
      start: "2026-10-14T15:00:00Z"  # the first refresh's start
      refresh: every_5_minutes       # required; no faster than the source's lane
    refresh_workers: 4
    lookback: reread  # or compare: list change times, read only what raw lacks
    history_start: "2023-03-01T00:00:00Z"  # optional; turns on weekly history loads
  shopify_customers:
    schedule:
      start: "2026-10-14T15:00:00Z"
      refresh: every_15_minutes
    collect_tax_id: false
    approved_metafields:
      - {namespace: custom, key: loyalty_tier}
  shopify_products:
    schedule:
      start: "2026-10-14T15:00:00Z"
      refresh: hourly
  shopify_inventory:
    schedule:
      start: "2026-10-14T15:00:00Z"
      refresh: hourly
  shopify_sessions:
    schedule:
      start: "2026-10-14T00:00:00Z"
      refresh: hourly
    history_start: "2025-01-01"  # shop-local date; optional daily history job
  shopify_landing_pages:
    schedule:
      start: "2026-10-14T00:00:00Z"
      refresh: daily
    history_start: "2025-01-01"
  shopify_costs:
    schedule:
      start: "2026-10-14T00:00:00Z"
      refresh: hourly
    history_start: "2025-01-01"
  shopify_discounts:
    schedule:
      start: "2026-10-14T15:00:00Z"
      refresh: daily
  loop_returns:
    shop_id: gid://shopify/Shop/1
    history_start: "2024-06-01T00:00:00Z"
    max_removed_rows: 0
  tiktok_ads:
    schedule:
      start: "2026-01-01T00:00:00Z"
      refresh: daily
  google_ads:
    schedule:
      start: "2026-01-01T00:00:00Z"
      refresh: daily
  bigquery:
    goodday:
      project: vendor-project
      dataset: merchant_export
      billing_project: my-billing
      location: US
      tables:
        inventory_by_item: {mode: snapshot}
  google_sheets:
  impact_radius:
  klaviyo:
    schedule:
      start: "2026-11-14T00:00:00Z"
      refresh: daily
  roster:
    schedule: {refresh: daily}  # also adds the weekly reread
  ga4:
    history_start: 2024-01-01
    schedule: {refresh: daily}
  meta_ads:
    schedule:
      start: "2026-01-01T00:00:00-05:00"  # its date is the first insights day
      refresh: daily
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
  `sources` lists it. A customer load, Loop Returns snapshot or BigQuery load
  whose source is no longer listed fails before it reads anything.
- **Schedules.** A `schedule` block turns on the schedules of a Shopify source,
  TikTok Ads, Google Ads, Meta Ads, Klaviyo, GA4, Google Sheets or a BigQuery
  connection, all stopped at first; without one the source has none. Every
  schedule runs in `reporting_time_zone`, the calendar dbt uses for dates.
  See [schedules and lanes](#schedules-and-lanes).
- **Options.** Each source's section below describes its options.
- **Alerts.** With `alerts.slack` set, the code location registers
  `slack_run_failure_alert`, a run failure sensor that runs from the start and
  watches every code location. Each message names the job, code location, run
  ID and the first line of the error, and links `<dagster_url>/runs/<run ID>`
  when `dagster_url` is set. A post that fails or gets a non-2xx response fails
  the sensor tick, so Dagster shows it.
- **Pipes.** Each of the client's own pipes that `pipes` lists gets a load
  job, and a schedule when it names a cadence. See
  [a client's own pipes](#a-clients-own-pipes).
- **dbt builds.** `dbt.build_after_loads: true` starts the transformations
  code location's `dbt_build_after_loads` sensor, which builds the client's
  dbt project once loads have changed raw data. See
  [building after loads](../transformations/README.md#building-after-loads).

`dg check defs` and `tests/test_definitions.py` load `tests/client.yaml`,
which lists the sources whose definitions load without credential files.
Other tests write their own file.

### Schedules and lanes

The toolkit sets no source's schedule
([ADR 0040](../../docs/adrs/0040-schedule-sources-by-lane.md)). It gives each
schedulable source a lane: how often its load can run for most brands. The
client names how often it wants the load to run in `schedule.refresh`, which a
`schedule` block requires.

| `schedule.refresh` | Runs |
| --- | --- |
| `every_5_minutes`, `every_15_minutes` | At that interval |
| `hourly` | Once an hour |
| `daily` | Once a day, between 06:00 and 06:59 |
| `weekly` | Sunday, between 06:00 and 06:59 |

A lane is a floor. A client may name the lane's fastest cadence or any slower
one; a faster one fails when `client.yaml` is parsed, and the error lists the
cadences the source accepts.

| Lane | Fastest cadence | Sources | Why |
| --- | --- | --- | --- |
| `sub_hourly` | `every_5_minutes` | `shopify_orders`, `shopify_customers` | Incremental reads from a cursor |
| | | `google_sheets` | A capture is a few bounded reads of the configured tabs |
| `hourly` | `hourly` | `shopify_products` | Incremental reads; each change adds a version |
| | | `shopify_inventory` | Every run sweeps every inventory level |
| | | `shopify_sessions` | Hourly rows; a refresh rereads yesterday and today |
| | | `shopify_costs` | A row per sale; a refresh rereads yesterday and today |
| `daily` | `daily` | `shopify_landing_pages` | Daily rows; a refresh rereads yesterday and today |
| | | `shopify_discounts` | Orders name a discount by its code; a day's lag is enough to join them |
| | | `klaviyo` | Every run sweeps every entity |
| | | `roster` | Every run rereads three days and every contact, a quarter of an hour or more |
| | | `google_ads`, `meta_ads`, `tiktok_ads` | Platforms report per day and restate recent days |
| | | `ga4` | Reports are per day; each run rereads the last 14 days |
| | | BigQuery connections | One billed query job per table; snapshots keep every read |

Loop Returns and Impact Radius have no lane and run only by hand. The lanes
are estimates from each load's cost and its source's limits, not measurements
across brands; they live in `LANES` in `packages/client-config`.

Some sources also have schedules the client does not set. A nightly load
(a lookback or a sweep) runs daily between 01:00 and 01:59. Reconciliation runs
between 04:00 and 04:59, daily for customers and on Sunday for orders, after
the nightly load it checks. These are three toolkit-wide hours, not per-source
times.

The minute of every schedule is a stable offset derived from the schedule's
name, so schedules at one cadence do not all start together. Dagster shows
each schedule's cron expression.

The schedule whose cadence `client.yaml` sets carries two tags, so a tool such
as Dipper can change the cadence without knowing the sources
([ADR 0046](../../docs/adrs/0046-tag-the-schedules-client-yaml-times.md)):
`analytics/cadence-setting` names the setting, such as
`sources.shopify_orders.schedule.refresh`, and `analytics/cadences` lists the
cadences its lane allows, fastest first, separated by spaces. Nightly and
reconciliation schedules carry neither.

Each job a person may start by hand carries `analytics/dataset`, the name of
the dataset its rows land in, such as `raw_klaviyo` or `SHOPIFY_ORDERS_RAW`,
so a tool such as Dipper can say where a source's data goes
([ADR 0053](../../docs/adrs/0053-name-each-loads-dataset-on-its-job.md)). The
tag holds a name only, never where the warehouse is or how to sign in to it.

The startable job `raw_look` takes one of those dataset names and reports, as
run metadata, each of its tables with the columns and types the warehouse
stores, or one named `table` with up to 5 of its rows
([ADR 0055](../../docs/adrs/0055-look-at-a-raw-dataset-through-a-job.md)). It
loads nothing, refuses a dataset no load names, and runs only against a
warehouse, not the local target's DuckDB files. Sample rows are raw and may
hold personal data.

Ingestion still reads these environment values and mounted files, because they
differ by environment or hold secrets:

| Setting | Meaning |
| --- | --- |
| `ANALYTICS_CLIENT_CONFIG` | Path of `client.yaml` (default `/etc/analytics/client.yaml`) |
| `ANALYTICS_ENVIRONMENT` | `local` loads DuckDB under the state root; `development`/`production` load the warehouse `client.yaml` names; `ci` is refused |
| `ANALYTICS_INGESTION_STATE_ROOT` | Durable state root shared by every source (default `/var/lib/analytics/ingestion`) |
| `ANALYTICS_SOURCE_SECRETS_ROOT` | Folder of settings files, one per system, such as `shopify.json` (default `/run/secrets/sources`) |
| `SLACK_WEBHOOK_PATH` | File holding the Slack incoming-webhook URL. Required when `alerts.slack` is set; not read otherwise |
| `SHOPIFY_ORDERS_DATASET`, `SHOPIFY_CUSTOMERS_DATASET`, `SHOPIFY_PRODUCTS_DATASET`, `SHOPIFY_INVENTORY_DATASET`, `SHOPIFY_DISCOUNTS_DATASET`, `SHOPIFY_COSTS_DATASET`, `SHOPIFY_SESSIONS_DATASET`, `SHOPIFY_LANDING_PAGES_DATASET`, `LOOP_RETURNS_DATASET` | Raw schema names |
| `DUCKLAKE_CATALOG_HOST`, `DUCKLAKE_CATALOG_PORT`, `DUCKLAKE_CATALOG_DATABASE`, `DUCKLAKE_CATALOG_USER`, `DUCKLAKE_CATALOG_PASSWORD_PATH`, `DUCKLAKE_DATA_PATH` | The DuckLake's Postgres catalog, the file holding the catalog password, and the absolute folder for its Parquet files, when `warehouse: ducklake` |
| `SNOWFLAKE_*` | Account, user, role, database, warehouse and key path, when `warehouse: snowflake` |

The webhook URL is a secret, so it lives in a mounted file rather than an
environment value: Dagster stores environment values as location metadata (see
[one configuration path](../../deploy/compose/README.md#one-configuration-path-for-code-locations-and-runs)).
The code location reads the file once, when definitions load. A missing,
unreadable or empty file, or one without an `https://hooks.slack.com/` URL,
stops the code location from loading. Errors name `SLACK_WEBHOOK_PATH` and
the file, never the URL.

## A client's own pipes

A client may keep pipes of its own for tools the toolkit doesn't cover
([ADR 0049](../../docs/adrs/0049-run-a-clients-own-pipes-from-its-repository.md)).
Each is dlt's REST API settings in `pipes/<name>.yaml` in the client
repository, with the hosts it may reach; its key is in `<name>.json` in the
settings folder. The client owns the pipe: this repository never holds it.

```yaml
hosts: [api.example.com]
client:
  base_url: https://api.example.com/v1/
  auth: {type: bearer, token: {setting: api_token}}
  paginator: {type: json_link, next_url_path: next}
resource_defaults: {primary_key: id}
resources:
  - name: tickets
    endpoint: {path: tickets, data_selector: data}
```

- **Secrets by name only.** The sign-in (`bearer`, `api_key` or `http_basic`)
  names each secret as `{setting: <name>}` from the settings file; a written
  secret, a sign-in header, or a setting anywhere else is refused.
- **Hosts.** `base_url` uses HTTPS and one of `hosts`, no other value may hold
  an address, and every request, redirect or next page to another host or
  over plain HTTP is refused before it is sent.
- **Checking a draft.** With `ANALYTICS_CLIENT_REPO` set, the startable job
  `source_check` takes a commit or branch (`ref`) and the pipe's `name`, and
  loads at most 1,000 rows per resource within 10 minutes into
  `check_<name>`, replacing an earlier check. Its run metadata holds the
  commit, hosts and each table's rows, columns and types and up to 5 sample
  rows; errors never quote a secret. Sample rows are raw and may hold personal
  data.
- **Python where the settings fall short.** A resource may name a function
  in `pipes/<name>.py` instead of an endpoint
  ([ADR 0051](../../docs/adrs/0051-run-a-pipes-python-in-a-process-of-its-own.md)):

  ```yaml
  python: {settings: [client_secret]}
  resources:
    - name: tickets
      python: tickets
      primary_key: id
      write_disposition: merge
      incremental: {cursor_path: updated_at, initial_value: "2024-01-01"}
  ```

  ```python
  def tickets(http, since=None):
      secret = http.setting("client_secret")
      token = http.post("token", json={"secret": secret}).json()["token"]
      page = http.get("tickets", params={"since": since},
                      headers={"Authorization": "Bearer " + token})
      yield page.json()["data"]
  ```

  The function is a plain generator that yields rows as dicts or lists of
  dicts; `since` is the cursor's last value. It runs in a process of its own
  with an empty environment and never in Dagster's. It holds no key: `http`
  asks the toolkit for each request, which sends it through the same
  host-bound session with the pipe's sign-in, fills in `http.setting(<name>)`
  for the settings `python.settings` lists, and replaces the pipe's secrets
  in every response. `http.get` and `http.post` take `params`, `headers`,
  `json`, `data` and `binary=True`, and return `status`, `ok`, `headers`,
  `text`, `content` and `json()`. A refused request raises `HttpError`. The
  code may import only the modules `contract.json` lists under
  `client_pipes.python.imports` (`code_rules.ALLOWED_IMPORTS`), and code that
  reads Python's internals is refused before it runs. One function may run
  for 10 minutes and make 5,000 requests.
- **Loading a published pipe.** A pipe is published once its file is in the
  client repository's latest commit. Listing it under `pipes` in
  `client.yaml` gives it the startable job `pipe_<name>_load`, and with
  `schedule.refresh` the schedule `pipe_<name>_refresh_schedule`, stopped at
  first, at `hourly`, `daily` or `weekly`
  ([ADR 0050](../../docs/adrs/0050-load-a-clients-published-pipes-on-a-schedule.md)).
  Each run reads the file again from the latest commit, never a draft's
  branch, and loads every resource into `raw_<name>` under the same rules as a
  check, keeping its dlt state so incremental cursors resume. Its run
  metadata holds the commit, dataset, hosts, tables and row count. A pipe
  that is missing or breaks a rule fails only its own run. Listing a pipe
  needs `ANALYTICS_CLIENT_REPO`; without it definitions stop loading. A
  pipe's name may not be a toolkit source's, `shopify`, or a BigQuery
  connection's. Pipes publish no coverage.
- **Why a pipe's run failed.** A failed check or load says the step and
  resource, and for a refused request its method, address, HTTP status and
  the start of the response, in the failure's message and as its metadata
  (`step`, `resource`, `status`, `url`, `response`, `error`), with every
  secret replaced
  ([ADR 0056](../../docs/adrs/0056-say-why-a-pipes-run-failed.md)).

## Shopify orders

`analytics_ingestion.shopify` loads raw Shopify orders, lines, refunds, payment
transactions, discounts, shipping charges, taxes and sales agreements into the
environment's raw dataset with dlt, as defined by the
[rebuild specification](../../docs/specs/20261013-shopify-orders-dlt-rebuild.md)
and [ADR 0024](../../docs/adrs/0024-load-shopify-orders-with-dlt-incremental-merge.md). The [raw field contract](../../docs/specs/20261009-shopify-raw-ingestion.md)
defines the tables and columns.

| Module | Responsibility |
| --- | --- |
| `queries`, `client` | Pinned 2026-10 queries; GraphQL client with a request/time/byte budget |
| `model` | Source rows to raw tables with exact decimals and ancestor IDs |
| `source` | The orders reader: paged reads of count-balanced pieces in parallel, follow-up completion and rejects |
| `pipeline` | Column hints, write settings, append tables, declared child tables and the dlt pipeline every Shopify source uses |
| `columns` | Column builders and the column groups every Shopify raw contract shares: shop and batch IDs, provenance, rejects, observations, metafields and entity evidence |
| `graphql`, `parse` | Selections (nested connections, follow queries, money and metafields) and value parsers (money, numbers, tags, metafields) the sources share |
| `windows` | Reads of a root connection by `updated_at` under Shopify's 25,000-node cap, and the root readers of customers, products and discounts |
| `load_cycle` | What every source shares: the Shopify connection, run report and dlt resources, and the run steps (reject re-reads, the window load, evidence and reject closure) written through `kit.writes` |
| `dagster` | `build_load_definitions`: each load source's asset, manual job, resource, exclusive-resource tag and schedules, built from its `LoadSpec`; the `open_rejects` check |
| `settings` | Credential, target and dataset selection for every Shopify source: `<SOURCE>_DATASET`, default `<SOURCE>_RAW` |
| `reconcile` | Monthly count comparison and confirmed-deletion marks |
| `lookback` | For a comparing lookback: the listing of order IDs and change times, raw's change times, and the orders to read |
| `extract` | Shop identity, order counts and cursor paging shared by the two above |
| `defs/shopify_orders.py` | Dagster assets, three jobs and three schedules (all stopped by default) |

Each Shopify model module (`model`, `customer_model`, `product_model`,
`inventory_model`, `discount_model` and `report_model`) exports `TABLES`, every
raw table its source writes (including rejects and evidence tables) with its
columns. Each dataset, table and column carries a description. `Column`
requires one, and `tests/test_raw_documentation.py` fails for a missing or
blank description. dlt-managed tables and `_dlt_*` columns are excluded.

A committed snapshot records each source's `TABLES`; see
[Raw schema snapshots](#raw-schema-snapshots).

### Configuration

Configuration is explicit; nothing falls back to production.

| Setting | Meaning |
| --- | --- |
| `sources.shopify_orders` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | The first refresh's start (instant with offset, whole seconds). Later refreshes resume from the dlt cursor. No `schedule` block means no schedules |
| `schedule.refresh` | Refresh [cadence](#schedules-and-lanes), `every_5_minutes` or slower. Required in a `schedule` block |
| `refresh_workers` | Concurrent readers per scheduled run (default 4, at least 1). Four keep a refresh inside its tick at about four times the 2026-08-18 peak hour |
| `lookback` | How a lookback reads its window: `reread` (default) reads every order changed in it; `compare` lists their IDs and change times first and reads in full only the orders raw lacks or holds at an older change time. See [comparing lookbacks](#comparing-lookbacks) |
| `history_start` | Optional instant with offset. Adds the [weekly history job](#history-loads), starting with the week that holds it. Without it the job does not register |
| `ANALYTICS_ENVIRONMENT` | `local` loads DuckDB under the state root; `development`/`production` load the warehouse `client.yaml` names; `ci` is refused |
| `shopify.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` | `shop_domain` (`<shop>.myshopify.com`) and `access_token`. Shopify customers read the same file |
| `ANALYTICS_INGESTION_STATE_ROOT` | Durable state root shared by every source (default `/var/lib/analytics/ingestion`) |
| `SHOPIFY_ORDERS_DATASET` | Raw schema (default `SHOPIFY_ORDERS_RAW`) |
| `DUCKLAKE_CATALOG_HOST`, `DUCKLAKE_CATALOG_PORT`, `DUCKLAKE_CATALOG_DATABASE`, `DUCKLAKE_CATALOG_USER`, `DUCKLAKE_CATALOG_PASSWORD_PATH`, `DUCKLAKE_DATA_PATH` | The DuckLake's Postgres catalog, the file holding the catalog password, and the absolute folder for its Parquet files, when `warehouse: ducklake` |
| `SNOWFLAKE_*` | Account, user, role, database, warehouse and key path, when `warehouse: snowflake` |

The destination, state folder and crash recovery come from the shared kit
target (see [Adding a source](#adding-a-source)). dlt keeps the
`shopify_orders_dlt_<environment>_<shop>` working directory under
`<state root>/shopify_orders/<environment>/` and its cursor state in the
destination. Keep the state volume: a load package
left by a killed run waits there until the next run loads it. Local Compose
mounts the developer's own settings folder and writes
`<state root>/shopify_orders/local/shopify_orders.duckdb`, the file local dbt
attaches; see [live local loads](../../deploy/compose/README.md#live-local-loads-adr-0029).
A missing or empty `shopify.json` fails the run before any read; the error names
the file, never its contents.

### Line fulfillment evidence
Extraction revision 4 adds nullable source `unfulfilled_quantity`,
`non_fulfillable_quantity`, and `requires_shipping` on `orders__lines`.
New reads require these fields. Old rows stay null until re-observed. The source
preserves these quantities without applying cancellation or refund formulas.
See the [raw contract](../../docs/specs/20261009-shopify-raw-ingestion.md#line-fulfillment-evidence-revision-4)
for query provenance and the required separate re-extraction operation.

### Loading

`shopify/source.py` pages orders 50 at a time, completes each order with
follow-up reads, parses it with the field contract and loads it with dlt `merge`
on `(shop_id, order_id)`. Refresh runs keep a dlt `updated_at` cursor with a
two-minute lag; lookback reads an explicit `[start, end)` window by
`updated_at`, and a [history load](#history-loads) reads one week by
`created_at`. Shopify stops a search near 25,000 orders, so a search that
reaches that many continues as a new search from the `updated_at` second of its
last order; one second holding 25,000 orders fails the run. An order that fails the field contract is written to
`shopify_order_rejects` and the rest of the run loads; any other incomplete
order fails the run before anything is written. A reject stays open until a
version at least as new loads, or until [count reconciliation](#count-reconciliation)
marks the order `unavailable` after the reject. Each refresh first re-reads open rejects by ID
(an `id:` search, 50 per request) in a separate load without the cursor, and
an order that fails again at the same version is not recorded twice. The
`open_rejects` asset check warns while any reject is open and fails once one
has been open for 24 hours.

Before writing evidence, a successful run creates every declared order child
table that does not exist yet, empty. dlt creates a nested table only when a
loaded row first needs it, so a short window without refund duties would
otherwise leave dbt with no table to read.

Every Shopify source runs the same cycle, defined once in `load_cycle`: finish
a package a crashed run left, re-read open rejects on refresh, load the window,
then create missing child tables and append evidence. Each source supplies a
reader and its table declarations. Products, discounts and inventory declare
their per-entity evidence table and the cycle writes its row; orders and
customers supply their own evidence rows. Each source maps its run types onto
three read modes: `refresh` (the cursor), `bounded` (an explicit window on one
date field) and `sweep` (everything before the end). The cycle builds the dlt
resources, so the record and reject tables, run metadata columns and Dagster
run metadata are written the same way for every source. `tests/test_shopify_raw_output.py` compares what both
sources write with a committed snapshot. Orders hold contact email, phone and addresses; the shared
[write policy](#write-policy) removes the job files of each loaded package.
On local DuckDB, the shared cycle keeps one connection open after the write
policy accepts the settings, avoiding repeated database startup between dlt
clients. It closes on success or failure; each load still commits separately
and loader workers keep their own connections. The file lock stays held during
the source read, so external readers must wait for the cycle to finish.
Snowflake and DuckLake connection handling is unchanged.

The `shopify_orders_dlt_load` job keeps raw orders current; the schedules
below run it. To re-read the orders updated in a window by hand, for example
after an outage, launch it with a `lookback` run:

```yaml
ops:
  raw__shopify__shopify_orders_raw:
    config:
      kind: lookback         # refresh | lookback
      start: "2026-08-18T16:19:00+00:00"
      end: "2026-08-18T16:29:00+00:00"
      workers: 4             # concurrent readers (default 4)
```

Every Shopify load job takes the same settings, all optional. With none, the
run refreshes the source from where the last run stopped until now (inventory
sweeps). The first refresh starts at `schedule.start` in `client.yaml`;
without one it is refused, since reading all history by default could take
hours. With a `start`, and an `end` that defaults to now, the run rereads
that window: a `lookback` for orders, a `reextract` for customers, products
and discounts. `kind` overrides either default. Only orders take `workers`.

#### Comparing lookbacks

A lookback exists for orders Shopify showed after the refresh had read past
them. Nearly every order in its window is already in raw at the version
Shopify lists, so reading each in full again changes nothing. With
`lookback: compare` in `client.yaml`
([ADR 0043](../../docs/adrs/0043-let-an-orders-lookback-compare-before-it-reads.md)),
a lookback instead:

1. lists the ID and `updatedAt` of every order with a change time in the
   window, 250 per request;
2. reads from raw the change time of every order changed since the window's
   start;
3. reads in full, by ID, only the orders raw lacks or holds at an older
   change time.

It applies to every lookback, scheduled or started by hand, and changes
nothing else: the cursor stays put, the window is recorded in
`ingestion_batches`, and no coverage is published. The materialization also
reports `listed`, the number of orders the listing found.

It trusts that Shopify moves `updatedAt` when an order changes, as every
refresh does. It does not refresh an order whose content changed at an
unchanged `updatedAt`; a [history load](#history-loads) rewrites a week in
full. It does nothing about an order raw holds that Shopify no longer lists;
[count reconciliation](#count-reconciliation) finds those. The listing's cost
was measured on another pipeline of the same shop, not yet by this toolkit.

The `raw/shopify/shopify_orders_raw` materialization reports orders, rejects,
re-reads, open rejects, pages, requests, throttled requests, requested and
actual query cost, the lowest available throttle points and extraction seconds.
After the orders load succeeds, a second load appends one `ingestion_batches`
row with the covered window, so a failed run leaves no evidence and
`window_end` can be trusted.

### Scheduling

With a `schedule` block for `shopify_orders` in `client.yaml`, the code
location adds three schedules, all stopped at first. All three run in the
client's `reporting_time_zone`, the same calendar dbt uses for order dates.

| Schedule | Cadence | Run |
| --- | --- | --- |
| `shopify_orders_dlt_refresh_schedule` | `schedule.refresh` | `refresh` from the dlt cursor; the first reads from `schedule.start`. Priority 10 |
| `shopify_orders_dlt_lookback_schedule` | Daily, in the 01:00 hour | `lookback` over the last 26 hours, cursor untouched, [rereading or comparing](#comparing-lookbacks), for orders Shopify indexed after the two-minute lag. Priority -5 |
| `shopify_orders_reconcile_counts_schedule` | Sunday, in the 04:00 hour | Count reconciliation, below. Priority -5 |

Each scheduled run reads its window with `refresh_workers` concurrent
readers. A window holding at most 2,000 orders per reader is split into one
even time slice per reader. A larger one is halved by time, using Shopify's
order counts, until no piece holds more than a sixteenth of the window's
orders at eight readers (`1 / (2 × workers)`) or 2,000, and each reader takes
the next piece until none remain. A sale day therefore cannot leave one
reader most of a run; the counts add one request to a small window. Readers hand each page to dlt as they read it, so a run's
memory does not grow with its window; when an order is read twice, the merge
keeps the newest `updated_at`. A failure anywhere discards the run's extract
and its cursor. Each reader may read up to 1 GiB of source data in one hour of
active time and 5,000 requests, enough for a month at eight readers. A refresh
tick skips while any `shopify_orders_dlt_load` run is queued or running;
lookback and reconcile queue instead, since they run once. Both jobs carry the
`analytics/exclusive-resource=shopify-orders` tag, so Dagster runs one at a
time.

### Count reconciliation

`shopify_orders_reconcile_counts` compares Shopify's exact `ordersCount` per UTC
creation month with raw orders not marked unavailable, up to the latest complete
refresh's `window_end`. Only months that differ read their raw orders directly
by ID, 250 per request, so a month raw barely covers costs almost nothing. A raw
order that two direct reads miss is marked `unavailable` in
`order_source_status`, and a marked order that a read returns is marked
`available`; raw rows are never removed. An `unavailable` mark closes the
order's older rejects. Reconciliation reads only orders raw holds, so the
reject of an order that never loaded stays open after Shopify deletes it.
More than 500 candidates marks nothing
and fails the run, since that suggests lost access rather than deletions.
Shopify's count minus the raw orders it still returns is the gap a
[history load](#history-loads) must fill. The `counts_match` check fails while any gap or unconfirmed absence
remains. A deletion and a gap in the same month cancel in the counts, so
neither is found until one of them changes. It takes no run config, so it can
also be launched by hand. It refuses to start while the orders pipeline has a
pending package, or a loaded package with failed jobs, because dlt would load
that package in place of the new marks. The next load run finishes the package.

### History loads

With `history_start` set, the `shopify_orders_history` job reloads the orders
created in one week, Monday to Monday in the reporting time zone. It has one
Dagster partition per finished week, from the week that holds
`history_start`; the refresh covers the current week. To load or reload
history, open the job in Dagster, choose **Materialize** or **Launch
backfill**, and pick a first and last week. Each week runs on its own, one at
a time, with eight readers, and the partition grid shows which weeks have
loaded. Rerun failed weeks from the backfill page. A range that starts or ends
mid-week loads those whole weeks: a week's orders load together or not at
all, so the grid never marks a week loaded that is not.

A history load never moves the refresh cursor. It rewrites the week's orders
by key, so reloading a week replaces its rows and never duplicates them. Use
it for a new brand's history, after a change to the query or parsing that
affects existing rows ([ADR 0021](../../docs/adrs/0021-run-data-changes-as-orchestrated-pipeline-work.md)),
and for gaps found by [count reconciliation](#count-reconciliation). For a new
brand, set `history_start` to the first order's week and `schedule.start` to
the start of the current week, so the two meet without a gap.

Weeks follow the calendar, not order volume, so the busiest week sets the
size. On 2026-11-13 the client's busiest week, 125,336 orders with 105,383 of them
on one sale day, loaded in 24 minutes at eight readers; its neighbours, 31,686
and 102,575 orders, took 6 and 18 minutes. Each reader may run an hour, so a
week of about twice that volume still fits.

### Recovery

A run killed mid-load leaves a dlt load package on the ingestion volume. The
next run loads it before extracting its own window, so the retry still records
evidence for that window. Dagster run monitoring fails a run whose container
dies and retries it once. A package that can never load (for example after a
destination table was dropped) blocks every run until it is discarded with
`pipeline.drop_pending_packages()` from the ingestion container.

The runtime reserves `/var/lib/analytics/ingestion` for pipeline working state.
Each future source must declare pipeline identity, destination credentials,
checkpoint ownership, and recovery behavior explicitly. Remote containers
receive the warehouse configuration and a read-only credential mount (the
DuckLake catalog password or the Snowflake key); source code must
parse those values into the destination's credential contract.

See [ingestion](../../docs/adrs/0017-ingest-data-with-dlt.md) and
[code-location isolation](../../docs/adrs/0003-isolate-dagster-code-locations.md).

## Shopify customers
`analytics_ingestion.shopify` also loads raw Shopify customer profiles into an
independent dlt pipeline, dataset and state. It never requires order scopes:
the credential needs `read_customers` and, for names, email, phone, addresses
and notes, Shopify's protected customer data approval. The source does not
calculate customer behavior. Shopify-provided summaries are kept as read.
This package reports coverage and access evidence; it sets no freshness
thresholds.

| Module | Responsibility |
| --- | --- |
| `customer_model` | Table and column declarations |
| `customer_queries` | Pinned 2026-10 selections per field group and the query version |
| `customer_parse` | Source customer to root row and child lists; nulls for unselected groups |
| `customer_source` | The customer reader: probes, paged reads, child completion, rejects; evidence rows |
| `customer_reconcile` | Deletion confirmation after a full sweep, personal-data purge |
| `defs/shopify_customers.py` | Asset, reconcile asset, two jobs, three schedules (stopped by default) |

### Customer configuration

| Setting | Meaning |
| --- | --- |
| `sources.shopify_customers` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | First refresh start (instant with offset, whole seconds). No `schedule` block means no schedules |
| `schedule.refresh` | Refresh [cadence](#schedules-and-lanes), `every_5_minutes` or slower. Required in a `schedule` block |
| `collect_tax_id` | Collect `taxSettings.taxId` (default `false`); see [field groups](#field-groups-and-access) |
| `approved_metafields` | Exact `{namespace, key}` pairs whose values are collected (default none) |
| `SHOPIFY_CUSTOMERS_DATASET` | Raw schema (default `SHOPIFY_CUSTOMERS_RAW`) |

Runs read `collect_tax_id` and `approved_metafields` from `client.yaml` when
they start, so a change applies to the next run.

Customers are their own kit source, `shopify_customers`. Local runs load
`<state root>/shopify_customers/local/shopify_customers.duckdb`, which local dbt
does not attach yet; development and production use the same warehouse database
as orders. The pipeline is `shopify_customers_dlt_<environment>_<shop>` with its
working state in `<state root>/shopify_customers/<environment>/`. The customer
jobs carry `analytics/exclusive-resource=shopify-customers`.

### Raw tables

All tables are in the customer dataset. Child rows carry `shop_id` and
`customer_id`. `tests/fixtures/raw_schema/shopify_customers.json` lists every
column with its type and nullability, and a test keeps it equal to
`customer_model`.

| Table | Grain and content |
| --- | --- |
| `customers` | `(shop_id, customer_id)`: identity, names, locale, account state, consent for email, SMS and WhatsApp, tax, note, default address ID, Shopify summaries, `tax_id`, `_batch_id`, `_observed_at`, `_extraction_kind`, `_query_version`, `_extraction_revision`, `_api_version` |
| `customers__tax_exemptions` | One row per exemption code, with `position` |
| `customers__addresses` | Every `addressesV2` address; `is_default_address` compares with `defaultAddress.id` |
| `customers__tags` | Original tag values, with `position` |
| `customers__metafields` | Approved metafields with ID, namespace, key, type, value and timestamps |
| `customers__company_contacts` | One row per `(company_contact_id, company_location_id)`; `company_location_id` is `''` when the contact has no role assignment |
| `customer_batch_evidence` | One row per successful run: window, `is_full_sweep`, counts, versions |
| `customer_field_access` | Access status per field group per run |
| `customer_metafield_inventory` | Namespace, key and type counts per run, with `collected`; no values |
| `customer_source_status` | `available`, `unknown` or `confirmed_unavailable` per customer, no personal data |
| `shopify_customer_rejects` | Customers that broke the contract |

Restricted personal data: names, `customer_note`, email, phone, address
columns, coordinates, tags, metafield values and `tax_id`. Tags, notes and
metafield values start restricted because they can hold unexpected personal
data. Shopify's `state` is meaningful for Classic Customer Accounts, and
`verifiedEmail` can default to true for customers created through the admin or
API. A missing email, phone, SMS or WhatsApp object leaves every column of that
channel NULL; it never becomes an unsubscribed state.

Each child table is created empty after the first run, so a store with no
addresses, metafields or company contacts still has every table. Every merge
replaces a customer's children as a whole: a removed child disappears and an
empty collection leaves no rows.

### Field groups and access

Every run first checks the shop identity and the `read_customers` scope, then
probes each group with a one-customer query. Only `available` groups are
selected, so a denied group never fails the run. Columns of an unselected
group are NULL, and `customer_field_access` is the only way to tell that from a
source NULL. Statuses: `available`, `access_denied`, `unsupported` (the field
is not valid for the pinned API version) and `excluded`.

| Group | Fields |
| --- | --- |
| `profile` (required) | IDs, timestamps, locale, state, email verification, subscriber status, data sale opt-out, tax exemption, default address ID |
| `names` | `first_name`, `last_name`, `display_name`, `customer_note` |
| `email` | `defaultEmailAddress` address, format validity, consent, tracking level |
| `phone` | `defaultPhoneNumber.phoneNumber` and SMS consent |
| `whatsapp_consent` | WhatsApp consent |
| `addresses`, `tags`, `metafields` | Complete connections, paginated to the last page |
| `summaries` | `numberOfOrders`, `amountSpent`, `lastOrder.id` |
| `statistics` | `predictedSpendTier`, `rfmGroup`, where available |
| `tax_id` | Conditional: `taxSettings.taxId`, only after a reporting purpose is approved and `collect_tax_id: true`; otherwise `excluded` |
| `company_contacts` | Conditional B2B: contact, company and role-assignment locations |
| `external_identities` | `excluded`: Multipass and identity-provider identifiers have no demonstrated linking need |

Metafield values are excluded by default. List a pair such as
`{namespace: custom, key: loyalty_tier}` under `approved_metafields` only after
approval of each exact namespace/key pair and its reporting purpose. The inventory
records accessible namespace/key/type counts even when values are excluded.
Namespaces starting with `secret`, `$app:`, `multipass`, `password` or `token`
remain excluded even when listed. Wildcards are rejected. After an approval
change, run a complete sweep before dbt builds on the change, to replace existing
child rows.
The `field_group_access` asset check warns while any group is denied or
unsupported. Before enabling the source, run a read-only probe that verifies
`read_customers` and every enabled group, and check that a 50-customer query's
requested cost stays below Shopify's 1,000-point request limit.

### Customer loading

| Kind | Reads | Cursor |
| --- | --- | --- |
| `refresh` | `updated_at` from the dlt cursor, with a two-minute lag; the first run starts at the seed | dlt state |
| `lookback` | An explicit `[start, end)` by `updated_at` (manual repair) | none |
| `reextract` | An explicit `[start, end)` by `updated_at` | none |
| `sweep` | Every customer updated before `end`, from the epoch | none |

A refresh reads 50 customers a page and follows addresses, metafields and role
assignments to their last page before it keeps a customer. Each search stops at
25,000 roots and continues from the last timestamp second. It rereads that
second to avoid truncation or duplicate output. A second with 25,000 customers
cannot be split safely and fails the run. A cursor that does
not advance, a missing `hasNextPage` or a request, byte or time limit fails the
run, and dlt discards the extract, so a failed run loads nothing and keeps the
cursor. The shared [write policy](#write-policy) deletes completed dlt job files
after loading. Failed and pending packages remain recoverable; reconciliation
fails until a load run finishes them.
A package left by a killed run loads first on the next run. These steps are
the `load_cycle` that orders also run. A customer
that breaks the field contract goes to `shopify_customer_rejects` with an error
that names the field and never the value. The next refresh re-reads open rejects
by ID. The `open_rejects` check warns for a day and then fails.

Shopify may not advance `updatedAt` when the order count, spending or
subscription status change. The nightly sweep refreshes those summaries, so a
summary is as fresh as the last complete sweep, not the last refresh. After
each successful load one row in `customer_batch_evidence` records the covered
`[window_start, window_end)`, so an empty window still proves coverage, and
`is_full_sweep` tells a sweep from a window.

Launch a run by hand with the `shopify_customers_dlt_load` job:

```yaml
ops:
  raw__shopify__shopify_customers_raw:
    config:
      kind: sweep            # refresh | lookback | reextract | sweep
      start: "2026-10-01T00:00:00+00:00"
      end: "2026-10-02T00:00:00+00:00"
```

| Schedule | Cadence | Run |
| --- | --- | --- |
| `shopify_customers_dlt_refresh_schedule` | `schedule.refresh` | `refresh`; skips while a customer run is active |
| `shopify_customers_dlt_sweep_schedule` | Daily, in the 01:00 hour | `sweep` |
| `shopify_customers_reconcile_schedule` | Daily, in the 04:00 hour | Deletion confirmation |

The nightly full sweep also covers the former 26-hour lookback population, so
customers have no scheduled lookback. Use manual `reextract` or `lookback` windows
for repair; neither advances the refresh cursor. Order schedules are unchanged.

The load job uses one exclusive slot for sweeps and refreshes. Before enabling
schedules, measure a full-store sweep and refresh, including scheduler wait.
See the [activation procedure](../transformations/README.md#customer-activation).
A bounded single-page cost probe does not prove full-sweep throughput. Schedules
remain stopped until the activation checks pass. On an existing deployment,
stop `shopify_customers_dlt_lookback_schedule` and let its queued or active runs
finish before deploying this removal.

### Deletion and unavailability

Shopify has no deletion feed for customers. `shopify_customers_reconcile` uses
the newest complete full traversal. Candidates are raw customers that sweep
did not load, plus unresolved rejects, including customers never loaded.
Destination SQL finds these IDs without loading the customer population into
memory. A profile parse rejection does not imply a traversal gap, so it cannot
block deletion of unrelated customers.
Access denial, a partial traversal, a limit or one missing read never
confirm a deletion:

1. No complete sweep means no marks.
2. More than 500 candidates mark nothing and fail the run by default.
   For a reviewed bulk deletion, set `max_candidates` on the
   `raw__shopify__shopify_customer_source_status` op in
   `shopify_customers_reconcile` run config. The override accepts 1 through 5000.
3. Shop identity and scope are checked again, then each candidate is read by ID
   twice. A candidate a read returns is marked `unknown` and kept.
4. A candidate that is null in both reads is `confirmed_unavailable`: its root
   and child rows are deleted and only its ID and status remain.
5. A confirmed customer that a later sweep reads is marked `available`.

Deleting a customer purges its profile and child personal data from raw.
This operation does not redact the contact values recorded on historical orders.
Those values require separate retention and redaction rules before rollout;
retaining order facts does not authorize indefinite contact-data retention.
A customer-redaction request that removes the source customer follows the same
path: the next sweep and reconcile purge it. With successful daily sweeps and
reconciliation, raw can hold a stale profile for up to a day. A failed sweep or
reconciliation extends that interval.

Coverage evidence counts unresolved rejects even when duplicate reject events
are suppressed. A customer that disappears during child pagination makes the
coverage `partial`.
Tax IDs remain excluded until a reporting purpose is approved and
`collect_tax_id: true` is set explicitly in `client.yaml`.

Confirmed-unavailable purges delete children before the root in one transaction
per batch. An interrupted purge retains the root as a retry candidate, even
when its reject is closed and the latest sweep loaded that root. Reconciliation
reads its persisted unavailable status and repeats the direct absence checks.
Only literal null direct reads count as absence; malformed reads fail the run.
Reconciliation uses complete full-traversal evidence, including traversals with
profile rejects. Each candidate still requires two direct null reads, with shop
and scope revalidation between them. A confirmed-unavailable status closes older
rejects; a later rejection reopens them. The combined loaded, rejected and
interrupted-purge candidate set remains subject to the deletion limit.

## Shopify products

The product catalog is a third Shopify source with its own pipeline, dataset
and state. It loads two entities with the shared load cycle
([ADR 0024](../../docs/adrs/0024-load-shopify-orders-with-dlt-incremental-merge.md)):
products with their variants, and collections with their products. A full
sweep also loads the shop's publications and sales channels. The credential
needs the `read_products` and `read_publications` scopes.

| Module | Responsibility |
| --- | --- |
| `product_model` | Table and column declarations |
| `product_queries` | Pinned 2026-10 selections, page sizes and the query version |
| `product_parse` | Source product, collection and publication to rows |
| `product_source` | The catalog reader: child completion of products and collections; publications |
| `defs/shopify_products.py` | Asset, one job, two schedules (stopped by default) |

| Setting | Meaning |
| --- | --- |
| `sources.shopify_products` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | First refresh start (instant with offset, whole seconds). No `schedule` block means no schedules |
| `schedule.refresh` | Refresh [cadence](#schedules-and-lanes), `hourly` or slower. Required in a `schedule` block |
| `SHOPIFY_PRODUCTS_DATASET` | Raw schema (default `SHOPIFY_PRODUCTS_RAW`) |

Local runs load `<state root>/shopify_products/local/shopify_products.duckdb`.
The pipeline is `shopify_products_dlt_<environment>_<shop>`, and the job
carries `analytics/exclusive-resource=shopify-products`. Staging reads the
current version of each product, its variants and their options.

### Versions are kept

Shopify serves only the current catalog, so the source keeps versions. The
key of `products` and `collections` is the record ID and `updated_at`, and
every child row carries both.

A record loads as a version only when its content differs from the content
last read. `content_hash` is a SHA-256 of the parsed record and its children,
without any `updated_at` field. Shopify advances a product's `updatedAt` when
its stock changes, but this source reads no stock quantities, so a sale adds
no version. Inventory is a separate source.

- `updated_at` of a version is Shopify's `updatedAt` when a run first read
  that content. A version lasts until the next version of the record.
- `product_observations` and `collection_observations` hold one row per
  record: its newest `updated_at`, the hash of its content and when a run last
  read it (`_observed_at`).
- History starts at the first load and holds only content a run read. A record
  that changes twice between two refreshes keeps the second change only.
- Content that changes without a new `updatedAt`, such as the products of a
  smart collection, replaces the version with the same `updated_at`.
- A change to the query documents or the parser can change every hash, so the
  next run loads a version of every record.

| Tables | Content |
| --- | --- |
| `products`, `products__tags`, `products__option_values`, `products__media`, `products__metafields`, `products__publications` | A product version and its children |
| `products__variants`, `products__variants__selected_options`, `products__variants__metafields` | The variants of a product version |
| `collections`, `collections__rules`, `collections__metafields`, `collections__products`, `collections__publications` | A collection version, its rules and its products in order |
| `publications`, `publication_channels` | Publications and sales channels, one set per sweep |
| `product_observations`, `collection_observations` | One row per record: the last read |
| `product_batch_evidence` | One row per entity per successful run |
| `shopify_product_rejects`, `shopify_collection_rejects` | Versions that failed the field contract |

Metafield values are collected unless the namespace can hold credentials
(`secret`, `$app:`, `multipass`, `password`, `token`). Inventory items, levels
and locations belong to the inventory source.

### Product loading

Launch a run by hand with the `shopify_products_dlt_load` job:

```yaml
ops:
  raw__shopify__shopify_products_raw:
    config:
      kind: sweep            # refresh | reextract | sweep
      start: "2026-10-01T00:00:00+00:00"
      end: "2026-10-02T00:00:00+00:00"
```

| Schedule | Cadence | Run |
| --- | --- | --- |
| `shopify_products_dlt_refresh_schedule` | `schedule.refresh` | `refresh`; skips while a product run is active |
| `shopify_products_dlt_sweep_schedule` | Daily, in the 01:00 hour | `sweep` |

A `reextract` reads an explicit window by `updated_at` and leaves the refresh
cursors alone. A sweep reads every record, including those Shopify changes
while it runs, so it can read a record newer than the run's `end`. It also
reads again what does not advance `updatedAt`, such as the products of a
smart collection. The asset has one reject check per entity,
`open_product_rejects` and `open_collection_rejects`; a refresh reads open
rejects again by ID. A reject closes when a run reads a version at least as
new whole, or when a later complete sweep shows the record is gone.

### Deleted products and collections

The source has no reconcile job and never removes rows. A record whose
`_observed_at` in its observations table is before the `observed_started_at`
of the latest sweep of its entity with `completeness = 'complete'` in `product_batch_evidence` no longer
exists in Shopify. Each run writes one evidence row per entity, so compare
products only with rows where `entity = 'products'`. A sweep is `partial` when
it rejected a record, or when a record vanished or kept changing during the
read. A complete sweep also closes the open rejects of records it did not
load.

Children beyond a connection's first page come from later requests. The reader
then reads the record again, and if it changed meanwhile, loads the new
version instead, so a version never holds children of two versions. A
collection's products are the exception: Shopify can change them without
advancing `updatedAt`.

## Shopify inventory

Inventory is a fourth Shopify source with its own pipeline, dataset and state.
Every run is a sweep: it reads all locations, inventory items, inventory
levels, transfers and shipments through the shared load cycle, one cycle per
entity. Levels are read location by location. The credential needs the
`read_inventory`, `read_inventory_shipments`, `read_inventory_transfers`,
`read_locations` and `read_products` scopes.

| Module | Responsibility |
| --- | --- |
| `inventory_model` | Table and column declarations |
| `inventory_queries` | Pinned 2026-10 selections, page sizes and the query version |
| `inventory_parse` | Source location, item, level, transfer and shipment to rows |
| `inventory_source` | The sweep reader: paged reads, child completion, rejects |
| `defs/shopify_inventory.py` | Asset, one job, one sweep schedule (stopped by default) |

| Setting | Meaning |
| --- | --- |
| `sources.shopify_inventory` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | Start of the first run's window. No `schedule` block means no schedule |
| `schedule.refresh` | Sweep [cadence](#schedules-and-lanes), `hourly` or slower. Required in a `schedule` block |
| `SHOPIFY_INVENTORY_DATASET` | Raw schema (default `SHOPIFY_INVENTORY_RAW`) |

Local runs load `<state root>/shopify_inventory/local/shopify_inventory.duckdb`.
The job `shopify_inventory_dlt_load` carries
`analytics/exclusive-resource=shopify-inventory`. Launch it by hand with
`ops.raw__shopify__shopify_inventory_raw.config` set to `start` and `end`
(`kind` is always `sweep`; a sweep checks `start` and reads everything). Staging reads the current version of each inventory item.

A record loads as a version only when its content hash differs from the last
read, as for products. Shopify gives inventory levels no reliable change
time, so the `updated_at` of every inventory version is the second the run
read it, and `shopify_updated_at` keeps Shopify's value. Stock history
therefore resolves to the sweep cadence: two sales between sweeps make one
version. A sweep of one Shopify store with 22 locations and 15,514 levels
takes about one minute.

| Tables | Content |
| --- | --- |
| `locations` | A location version |
| `inventory_items`, `inventory_items__country_harmonized_system_codes` | An item version: cost, customs data, tracking |
| `inventory_levels` | The stock of one item at one location, in every quantity state |
| `inventory_transfers`, `inventory_transfers__tags`, `inventory_transfers__line_items`, `inventory_transfers__shipments` | A transfer version and its children |
| `inventory_shipments`, `inventory_shipments__line_items` | A shipment version and its line items |
| `<record>_observations` | One row per record: the last read |
| `inventory_batch_evidence` | One row per entity per successful run |
| `shopify_<record>_rejects` | Versions that failed the field contract |

The asset has one reject check per entity, such as
`open_inventory_level_rejects`. Deleted records follow the product rule: a
record whose `_observed_at` is before the latest complete sweep of its entity
no longer exists in Shopify.

## Shopify sessions, landing pages and sale costs

These independent ShopifyQL sources use the existing `shopify.json` credential,
Admin API version and shared destination. They require `read_reports` and the
store's applicable protected-data access. They do not depend on an orders load.
The queries and boundary parsing adapt Dipper's report readers; this toolkit
owns loading, configuration and recovery. No new dependencies are required.

| Source | Raw table and grain | Counts |
| --- | --- | --- |
| `shopify_sessions` | `sessions`: shop, UTC hour, device, country, traffic type, marketing channel and bot classification | Sessions, sessions adding to cart, reaching checkout and completing checkout |
| `shopify_landing_pages` | `landing_pages`: shop-local day, entry-page type, safe path and bot classification | Sessions, bounces, page views, sessions adding to cart and completing checkout |

These are aggregate counts, not individual visits or distinct visitors. Bots
remain in raw with `is_bot`; explicit unknown classifications remain null,
never human. Missing selected fields and unrecognized classifications fail.
Landing-page page views count all pages viewed during sessions starting there,
not only views of the entry page. No conversion-rate or business filters run.

Landing paths retain case and lose query strings and fragments. Only `/` and
public paths under `/products`, `/collections`, `/pages` and `/blogs`, with
simple ASCII handle segments, are kept. Encoded paths and other paths become
null. Counts for identical groups after sanitization are combined. No customer
or session identifiers, full URLs, precise locations or raw report error text
are retained. The source preserves Shopify's historical measurement definitions;
reading an old date does not reconstruct information Shopify did not collect.

### Sale costs

`shopify_costs` loads the cost of goods Shopify recorded for each product
sale when it sold. Shopify fixes that cost at the sale, so a later change of
an item's cost leaves earlier sales alone. The order API does not return it;
ShopifyQL's `sales` schema does. The source runs like the two above: whole
shop-local days, each replaced by a complete read, with the same schedule,
history and recovery.

| Source | Raw table and grain | Values |
| --- | --- | --- |
| `shopify_costs` | `costs`: shop, shop-local day and sale | `cost`, an exact decimal in `currency_code`, the shop's currency |

- `sale_id` is the `sale_id` of a row in the orders source's
  `orders__agreements__sales`. A refund is its own sale, on the day it
  happens.
- Only product lines carry a cost. A sale with no recorded cost has no row:
  the cost is unknown, not zero. A recorded cost of zero keeps its row.
- No margin or profit is computed. It publishes coverage as `shopify.costs`.
- The query was read against a live shop in Dipper's pipe, which this
  adapts. This toolkit has not yet run it against a live shop.

### Configuration and schedules

List any of the three sources in `client.yaml` to register its asset and manual job.
The optional `schedule` uses the standard `start` instant and `refresh`
[cadence](#schedules-and-lanes).
The optional `history_start` is a quoted `YYYY-MM-DD` shop-local date, unlike
the order history setting's timestamp.

| Source | Fastest refresh | Default raw schema |
| --- | --- | --- |
| `shopify_sessions` | `hourly` | `SHOPIFY_SESSIONS_RAW` |
| `shopify_landing_pages` | `daily` | `SHOPIFY_LANDING_PAGES_RAW` |
| `shopify_costs` | `hourly` | `SHOPIFY_COSTS_RAW` |

Schedules start stopped and tick in `reporting_time_zone`. Extraction days use
the shop's `ianaTimezone` returned by Shopify, even when it differs from that
reporting zone. UTC hour values preserve daylight-saving repeated hours.

Each source has its own kit state folder and local DuckDB file, for example
`shopify_sessions/local/shopify_sessions.duckdb`. Override the schemas with
`SHOPIFY_SESSIONS_DATASET` or `SHOPIFY_LANDING_PAGES_DATASET`. Warehouse selection
still comes from `client.yaml`. Each of the three has a staging model in the transformations package.

A refresh reads yesterday and today, bounded by the calendar date of
`schedule.start`, then at most one older missing closed day since that seed.
It checks each day's successful-load evidence, not the latest loaded date, so
newer successful days cannot hide gaps. Each successful refresh reports
`missing_closed_days` and `oldest_missing_day` for the backlog still left after
that run. Large initial histories should use the manual history job rather than
waiting for one catch-up day per refresh.
Older days already marked complete are not reread automatically; use history
reloads to repair revisions outside the two-day refresh window.

### Manual loads and history

Launch `shopify_sessions_dlt_load` with:

```yaml
ops:
  raw__shopify__shopify_sessions_raw:
    config:
      day: "2026-10-12"
```

For landing pages, replace `sessions` with `landing_pages` in both names. Supply
`day` to reload one day, or `start` to run the refresh and catch-up flow from
that instant's day; not both. With neither, the run refreshes from
`schedule.start` in `client.yaml`. Without one it is refused: a guessed start
could publish coverage across days that never loaded.
`end` defaults to execution time, or accepts an explicit offset-aware cutoff.
`kind` may be omitted; scheduled refreshes set it to `refresh`, its only value.
Future shop-local days fail before report extraction.

With `history_start`, `shopify_sessions_history` and
`shopify_landing_pages_history` register daily partitions. Select date labels
in Dagster to backfill a range; each run reads one day. The reporting zone
controls partition availability, not interpretation of the date label. The
loader still rejects a date that is future in the shop's zone. History uses
lower queue priority, allowing scheduled loads between days. All jobs retain
the source writer tag and a 20-minute runtime limit. Do not run loaders outside
the serialized Dagster path against maintained state.

### Replacement, evidence and recovery

Each query fetches all pages in a stable group order. Duplicate groups, partial
responses, invalid counts and out-of-day rows fail before that day changes.
Paging a changing Shopify report is not a point-in-time snapshot; recent days
are reread to pick up revisions.

Each complete day replaces only its shop/day, in one dlt delete-insert merge.
Groups that disappear are removed; an empty day clears its old rows. Other
shops and days stay intact. Only one day's rows are held in memory.

`sessions_report_days` and `landing_pages_report_days` each hold their report's
latest successful receipt per shop/day: run ID, shop
time zone, requested UTC bounds, observation time, row count, API version,
extraction revision and `is_closed`. A closed day has ended at the run cutoff;
that does not mean Shopify can no longer revise it or that its data is fresh.
Data rows carry their observation, run, API version and extraction revision.

Pending dlt packages finish before a fresh source read. A receipt is written
only after the day's rows load. If the process stops between data and receipt,
rerun that day: replacement is safe and missing evidence leaves it eligible for
catch-up. Previously successful days stay loaded when a later day fails.
Completed package payloads are removed by the shared write policy; failed
packages retain their recovery files. Do not delete pending state to recover.

Offline checks exercise paging, privacy normalization, empty replacement,
shop/day isolation, daylight-saving bounds, gap catch-up and interrupted loads
in DuckDB. Bounded read-only validation on 2026-11-13 compared both reports on
2026-11-11 and 2025-01-15 with independently grouped daily totals: every selected
count matched, including a multi-page sessions day. These samples do not prove
all historical dates or that late revisions are final. DuckLake and Snowflake
execution, deployment and staged models remain deferred.

## Shopify discounts

Discounts are a fifth Shopify source with their own pipeline, dataset and
state. They let an order's discount code be joined to the deal it stood for.
The source loads two entities with the shared load cycle: code and automatic
discounts with their item lists and metafields, then the redeem codes of code
discounts. The credential needs the `read_discounts` scope.

| Module | Responsibility |
| --- | --- |
| `discount_model` | Table and column declarations |
| `discount_queries` | Pinned 2026-10 selections, page sizes and the query version |
| `discount_parse` | Source discount and redeem code to rows |
| `discount_source` | The readers: item completion of discounts, and appended codes |
| `defs/shopify_discounts.py` | Asset, one job, one daily refresh schedule (stopped by default) |

| Setting | Meaning |
| --- | --- |
| `sources.shopify_discounts` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | First refresh start (instant with offset, whole seconds). No `schedule` block means no schedule |
| `schedule.refresh` | Refresh [cadence](#schedules-and-lanes), `daily` or `weekly`. Required in a `schedule` block |
| `SHOPIFY_DISCOUNTS_DATASET` | Raw schema (default `SHOPIFY_DISCOUNTS_RAW`) |

Local runs load `<state root>/shopify_discounts/local/shopify_discounts.duckdb`.
The job `shopify_discounts_dlt_load` carries
`analytics/exclusive-resource=shopify-discounts`. Launch it by hand with
`ops.raw__shopify__shopify_discounts_raw.config` set to `start`, `end` and
`kind` (`refresh`, `reextract` or `sweep`, default `reextract`). No dbt model
reads the dataset yet.

Discounts keep versions like products: the key is the discount ID and
`updated_at`, and a version loads only when its content hash differs from the
last read. Status and usage counts are not read, so a sale or an expiry adds
no version; `starts_at` and `ends_at` say when a version applies.

Redeem codes are appended rather than versioned. A bulk discount can hold
hundreds of thousands of codes, so each run adds only codes newer than the
newest code stored for that discount, and a code is never changed or
removed. Shopify does not always advance a discount's `updatedAt` when an app
adds codes, so a refresh reads new codes of every active code discount, not
only of the discounts it reads.

| Run | Reads |
| --- | --- |
| `refresh` | Discounts updated since the cursor (two-minute lag; the first run starts at `schedule.start`), their new codes, and new codes of every active code discount |
| `reextract` | Discounts updated in `[start, end)` and their new codes; the refresh cursor is untouched |
| `sweep` | Every discount and every new code. Run by hand: the first sweep of a large shop reads every discount once, an estimated one to one and a half hours for one shop with about 460,000 discounts |

A refresh reads only discounts changed since `schedule.start`, but orders
often use codes of older discounts. Run one `sweep` by hand before turning on
the refresh schedule, so every existing discount and code is stored.

Discounts and codes commit separately. A refresh reads codes of discounts
changed since the end of the last finished code read, less the two-minute
lag, even if a failed run already moved the discount cursor past them.

| Tables | Content |
| --- | --- |
| `discounts` | A discount version: type, title, value, minimum, limits, combining rules, `starts_at`, `ends_at` |
| `discounts__tags`, `discounts__classes`, `discounts__buyers`, `discounts__items`, `discounts__countries`, `discounts__metafields` | The children of a discount version |
| `discount_codes` | One row per redeem code: its discount, code text and creation time |
| `discount_observations` | One row per discount: the last read |
| `discount_batch_evidence` | One row per entity each time its records load; a run whose codes fail still leaves its discounts row |
| `shopify_discount_rejects` | Discount versions that failed the field contract |
| `shopify_discount_code_rejects` | Always empty: a code that fails the contract fails the run, because a code cannot be read again by its own ID |

To find what an order's code meant, match `discount_codes.code`, then take the
discount version whose `updated_at` is the latest at or before the order.
After a discount is deleted, Shopify lets a new discount reuse its codes, so
one code can belong to more than one discount. Prefer the discount whose
`starts_at` and `ends_at` cover the order.

The asset has one reject check, `open_discount_rejects`. Deleted discounts
follow the product rule: a discount whose `_observed_at` is before the latest
complete sweep with `entity = 'discounts'` no longer exists in Shopify. Only a
sweep finds codes added to a discount after it ended.

## Loop Returns headers
`analytics_ingestion.loop_returns` provides the manual
`loop_returns_dlt_snapshot` job. The code location registers it when
`client.yaml` lists `loop_returns`. It has no schedule. The job selects a full-history header snapshot in six-hour
creation-time windows. Each completed window commits to an unpublished candidate
dataset using dlt merge and native source state. Only a complete, validated
candidate replaces the maintained snapshot.
It does not ingest customer, address, tracking, or return-line fields.

The default dataset is **`LOOP_RETURN_HEADERS_RAW`**. Keep it separate from any
wider returns table: a header-only replacement must not replace that table. The `returns` table
holds shop identity, return and Shopify order IDs, state, timestamps, currency,
and six exact-decimal amounts. `return_snapshots` holds load evidence. The source
uses dlt replacement with `insert-from-staging`. It rejects conflicting duplicate
IDs, a new empty snapshot after a nonempty snapshot, and removals above the
configured count limit. The guard reads destination rows, not a second ID
inventory in dlt state. A destination with another shop is rejected. A local
advisory lock also prevents concurrent runs that share the state root.
The job carries the `loop-returns` exclusive-resource tag, so the run queue
serializes Loop writers.

### Recovery, progress and limits

The candidate uses `<LOOP_RETURNS_DATASET>_candidate` in the same destination and
its own `loop_returns_dlt_<environment>_<shop>_candidate` pipeline in the kit
state folder, `<state root>/loop_returns/<environment>/`. It contains only the
same parsed header columns, never raw customer payloads. No dbt source or model
reads the candidate. Completed window rows and their native dlt checkpoint
survive a killed step; pending packages finish before destination synchronization
or another extraction. A rerun resumes the original frozen cutoff, not a new
cutoff silently combined with earlier windows. Changed shop, target, history
bounds or window size are rejected while work or publication acknowledgement is
unfinished, except that an explicit `restart_candidate` may correct history bounds
while keeping the same shop, destination, dataset and window size. Pending packages
finish against that unchanged target before rebuilding. A restart never redirects
pending work to a different destination. After publication and acknowledgement
complete, a new scope can start.

Progress logs report the snapshot ID, phase, current date bounds, completed/total
windows, committed row count and elapsed seconds. Request counts cover completed
windows, not discarded attempts. The Dagster step has a five-minute process
watchdog, including loading; the job also carries Dagster's runtime-limit tag.
A blocked worker is killed rather than allowed to run indefinitely. Dagster may
take additional time to record the failure and clean up its run container.
There is no automatic retry: inspect progress and explicitly rerun the same job.
The unfinished window may be fetched again; completed windows are not fetched
again. Retain durable dlt state and pending packages when investigating a failure.

After every window commits, SQL checks candidate counts/identity and compares
removals with the actual maintained table. Promotion streams the validated rows
through the existing `insert-from-staging` replacement rather than collecting the
entire history in Python memory. Successful publication is acknowledged in native
dlt state. A retry after publication but before that acknowledgement finishes it
without extracting the day again. The candidate is retained until the next
snapshot's first committed window replaces it. This is not point-in-time vendor
snapshot isolation or proof of a business freshness target.

A candidate rejected for an empty result, excessive removals, or conflicting
identities needs a fresh source read after the upstream problem is resolved. Set
`ops.raw__loop_returns__loop_returns_raw.config.restart_candidate: true` for that
manual run (or `ops.loop_returns_recovery_trial.config.restart_candidate: true`
for a trial). This finishes pending dlt packages first, then starts a new candidate
from the configured history start. The replacement still passes every publication
guard; rejected candidate data never replaces the published table. Do not delete
state or increase the removal allowance merely to bypass a rejected candidate.
Leave this option false on ordinary interruption retries to preserve progress.

### Isolated one-day development trial

`loop_returns_dlt_recovery_trial` runs the same maintained code for one completed
UTC day, supplied as `ops.loop_returns_recovery_trial.config.day` (`YYYY-MM-DD`).
It refuses production and future days. It uses
`<LOOP_RETURNS_DATASET>_trial_YYYYMMDD` plus that dataset's `_candidate` schema and
separate `loop_recovery_trial/YYYYMMDD` working state inside the Loop state folder. It never materializes the
maintained Loop asset or changes its dataset, and has no schedule. It retains the
same exclusive-resource tag and five-minute worker limit as the normal job.

To verify recovery after release, launch the trial through development Dagster,
wait for a `window_committed` log, cancel that run, and verify it has stopped.
Launch the same day again. Verify the `resumed` count, no repeat of committed
windows, unique identities, all selected header fields against a fresh bounded
API read, and the absence of any maintained-data change. Do not launch the
full-history job or expand the range as part of this trial. DuckDB recovery checks
pass locally. A trial validates only its one day, not historical throughput or
reporting freshness.

Required configuration in `client.yaml`, under `sources.loop_returns`:

- `shop_id`: Shopify Shop GID for this source.
- `history_start`: offset-aware whole-second instant where the snapshot
  starts; no default.
- `max_removed_rows`: maximum removed IDs per snapshot; default 0.
  Review confirmed upstream deletions before setting a positive allowance.

Required environment:

- `ANALYTICS_ENVIRONMENT`: explicit `local`, `development`, or `production`; `ci`
  is refused. Local runs load `<state root>/loop_returns/local/loop_returns.duckdb`.
- `loop_returns.json` in `ANALYTICS_SOURCE_SECRETS_ROOT`: JSON object with
  `api_key`; never commit it.
- `ANALYTICS_INGESTION_STATE_ROOT`: absolute durable state root shared by every
  source; defaults to `/var/lib/analytics/ingestion`.
- `LOOP_RETURNS_DATASET`: separate header dataset; default as above.
- Development and production also require the warehouse settings that
  `client.yaml` selects (see [Adding a source](#adding-a-source)).

A bounded read-only sample should match the default unpaged response by return
ID before the first full run. A sample does not prove shop identity, historical
coverage, or currency basis for all returns. The client requests paginated responses with
750 rows per page. It follows only validated same-origin page URLs and rejects
missing pagination markers, cycles, and out-of-window rows. One narrow exception
handles the live API's bare `[]` response for an empty initial window. Nonempty bare arrays and bare empty continuation
pages still fail rather than certify a partial result. Snapshot removal guards
still apply, so empty windows cannot silently erase an earlier loaded snapshot.
Windows that exceed
the 100-page bound split; the minimum window is one hour. Dagster runs plan
six-hour windows, so a run stopped at the five-minute limit loses at most one
window of reads. These checks follow
vendor documentation, offline fixtures, and the bounded live sample above.
Confirm the response shape, next-page date behavior, history boundary, shop
identity, and full-history request cost before the first real run. No deployment,
schedule, historical load, or production use accompanies this implementation.

Loop header runs stay opt-in and manual; deploying the wiring does not load or
schedule a snapshot.

## Published coverage

Every source records how far its raw data is complete in `pipelines.coverage`,
one table in the warehouse beside the raw schemas, with one row per source
([ADR 0041](../../docs/adrs/0041-publish-source-coverage-from-ingestion.md)).

| Column | Meaning |
| --- | --- |
| `source` | The source, such as `shopify.orders` |
| `complete_until` | UTC instant. Every change the source made before it is loaded |
| `recorded_at` | UTC instant the source last published |

`complete_until` is not the newest row's time or the time a run finished. A
shop with no orders since Monday is still complete until a few minutes ago,
and a run that is catching up on history is complete only as far as it has
read. It says nothing about history before the source's configured start.

`kit.coverage.publish` writes the row. A source calls it after the loads its
claim describes have completed, and it refuses while a load package is
pending, so a row never claims data that is not there. A run that fails
leaves the earlier row. A row only moves forward, so rereading an older
window changes nothing. The record is written after the load, not inside it,
because a dlt load is not one transaction on DuckLake or Snowflake.

`pipelines.coverage` is a view. Each publish appends one row to
`pipelines.coverage_records`, and the view shows the furthest claim per
source. Sources publish at the same time, and DuckLake refuses concurrent
updates of one table; appends never conflict. Read the view, not the records.

| `source` | A run publishes | `complete_until` |
| --- | --- | --- |
| `shopify.orders`, `shopify.customers` | On `refresh`; customers also on `sweep` | The window's end less the two-minute lag |
| `shopify.products`, `shopify.discounts` | On `refresh` and `sweep` | The same, for the entity that is least complete |
| `shopify.inventory` | Every run | The sweep's end less the lag, for the entity that is least complete |
| `shopify.sessions`, `shopify.landing_pages`, `shopify.costs` | On a refresh, not a single day | The run's end, or the start of the oldest closed day still missing |
| `klaviyo` | Every run | When the sweep started |
| `roster` | A routine `roster_load`, not requested days or a reread | When the run started |
| `tiktok_ads`, `google_ads`, `meta_ads` | Every run that reads a report | The end of the last report day read, or when the run started if that day is today |
| `ga4` | Every run that reads a day | The end of yesterday in the property's time zone |
| `bigquery.<connection>` | Every run | When the run started |
| `google_sheets` | Every run | When the run started |
| `loop_returns` | Every published snapshot | The snapshot's end |

The Shopify rules live once, in `shopify.load_cycle`. A lookback, a history
load and a re-extraction reread one window, so they publish nothing. A
rejected record does not hold the row back: the run read its whole window, and
the `open_rejects` check warns while a reject is open and fails after 24
hours. Report days follow `kit.window.complete_until`.
TikTok Ads and Google Ads take a report day to end in `reporting_time_zone`,
as their loads do for "today".

Impact Radius publishes nothing. It runs by hand over the last window before
the run, so nothing shows that two runs left no gap between them.

On the local target each source loads its own DuckDB file, and each file holds
its own `pipelines.coverage` with that source's rows.

Coverage has not run on Snowflake. The tests cover local DuckDB and a DuckLake
with a file catalog. A file catalog admits one process, so they cannot show
sources publishing together. For that, run the concurrency check in the
ingestion container of a development target, whose DuckLake has a Postgres
catalog:

```sh
python -m analytics_ingestion.kit.coverage_check
```

Four processes publish at once to a `pipelines_coverage_check` schema, which
the check drops afterwards. It exits with an error if a publish fails or a row
is wrong. Run it after a change to `kit.coverage`, and before a client's first
load on a new kind of warehouse. Nothing prunes `coverage_records` yet.

## Jobs that may be started by hand

A job that a person or an outside tool may start carries the tag
`analytics/startable: "true"` (`analytics_client_config.run_tags.STARTABLE`,
[ADR 0042](../../docs/adrs/0042-ship-a-contract-with-each-release.md)).
Dagster's API reports each job's tags, description and run settings, so a
tool can list the tagged jobs and build a run without knowing the toolkit.

| Tagged | Jobs |
| --- | --- |
| Yes | Every source's load: `<source>_dlt_load` for Shopify, `loop_returns_dlt_snapshot`, and each kit source's job, such as `klaviyo_load` or `bigquery_<connection>_load` |
| No | `shopify_orders_reconcile_counts`, `shopify_customers_reconcile` and `roster_reread`, which mark or purge records; the `*_history` jobs, which need a partition; `loop_returns_dlt_recovery_trial`; `scaffold_check` |

A tagged job is a load that is safe to repeat. Every tagged job has a
description, and each of its run settings has one. A source that `client.yaml`
does not list registers no job. `tests/test_contract.py` holds the list.

## Contract record

`tests/fixtures/contract.json` is ingestion's part of the repository's
`contract.json`: the coverage relation, the tagged jobs with their run
settings, each source's settings file and, under `secrets_folder.forms`, the
form for each file a person may fill in. `tests/test_contract.py` keeps it
equal to the code. After a deliberate change, review the diff and regenerate:

```sh
UPDATE_CONTRACT=1 uv run pytest tests/test_contract.py
python3 ../../scripts/contract.py --write
```

## Settings forms

`analytics_ingestion.settings_forms` declares each settings file a person may
fill in from a form, such as Dipper's key form
([ADR 0047](../../docs/adrs/0047-describe-each-settings-file-a-person-fills-in.md)):
its fields, which are secret, the pattern a value must match and the hosts
the loader sends the values to. The loader reads its file through the
declaration. BigQuery's and Google Sheets' files also list tables and tabs, so
they have no form.

## Raw schema snapshots

`tests/fixtures/raw_schema/<source>.json` lists every raw table a source
declares, with each column's dlt type and nullability. Every Shopify source
(from each model module's `TABLES`) and Loop Returns have one;
`tests/test_raw_schema.py` keeps each equal to the declarations and fails when
a Shopify model module has no snapshot. Review the diff and regenerate after a
deliberate change with:

```sh
UPDATE_RAW_SCHEMA_SNAPSHOT=1 uv run pytest tests/test_raw_schema.py
```

The repository check `scripts/raw_columns.py` (run by
`scripts/platform ci check` and `local check`) compares the snapshots' column
names with the transformations source-field inventory, which the model checks
keep equal to the dbt source declarations. For each table a dbt source
declares, the names must match exactly, apart from dlt's `_dlt_*` columns, so
add or remove a raw column on both sides in one change. It covers the
`shopify_orders`, `shopify_customers`, `shopify_products`,
`shopify_inventory`, `shopify_sessions`, `shopify_landing_pages`,
`shopify_costs` and `loop_return_headers` dbt sources.
GoodDay is not covered: its BigQuery tables keep the columns read at run time,
so ingestion declares none. A new dbt source fails the check until it is mapped
to a snapshot or listed as not covered in the script.

## Adding a source
Follow [ADR 0017](../../docs/adrs/0017-ingest-data-with-dlt.md)'s order: a
verified dlt connector, then dlt's declarative REST API source, then custom code.
The shared kit in `analytics_ingestion.kit` supplies everything else. BigQuery,
Google Sheets, Impact Radius, TikTok Ads, Google Ads, Meta Ads and GA4 use all
of it. Shopify orders, Shopify customers and Loop Returns use its target and
write policy, and keep their own credential files and `client.yaml` options. A
new source named `<source>` needs:

- A source module that reads its settings with `kit.runtime.read_settings`,
  picks its destination with `kit.runtime.target`, and runs a dlt pipeline from
  `Target.pipeline`, and writes only through `kit.writes.open_writes` (see
  [Write policy](#write-policy)). Snapshot sources can use `kit.capture.capture`,
  which appends rows plus one evidence row per capture.
- A `defs/<source>.py` that calls `kit.dagster.manual_capture` with the client
  configuration. It builds one asset under `raw/<source>/`, one job with the
  `analytics/exclusive-resource` tag, no automatic retry, and a run time limit.
  A source that passes its `client.yaml` `schedule` also gets one schedule for
  the job (`kit.dagster.refresh_schedule`), named
  `<job without _load>_refresh_schedule` as for Shopify. The job carries the
  [startable tag](#jobs-that-may-be-started-by-hand) and the asset's
  description. It is stopped at
  first and runs in `reporting_time_zone` at the `schedule.refresh`
  [cadence](#schedules-and-lanes). A tick skips before `schedule.start` and
  while a run of the job is queued, running or canceling. A source with
  several connections, such as BigQuery, passes `connection=`: it is listed as
  `<source>.<connection>` and reads `<source>_<connection>.json`.
  Such a source needs its own `client.yaml` options and its lane, with the
  reason for it, in `packages/client-config`.
  A source with several run kinds, such as refresh and sweep, builds its own
  asset and job instead and gets its schedules from `kit.dagster.build_schedules`
  (see [Scheduling](#scheduling)) after checking its files with
  `kit.dagster.require_files`, as the Shopify sources do.
- A field named after the source in the client configuration's `Sources`, in
  `packages/client-config`; `SOURCE_NAMES` and `Sources.enabled` follow from
  its fields. A source whose only option is `schedule` uses `Scheduled`.
- A coverage claim. After its load the source calls `kit.coverage.publish`
  with its name and the instant its raw data is complete until (see
  [Published coverage](#published-coverage)). A source that cannot state one
  truthfully publishes nothing, and its section says why.
- Offline fixture tests. CI never reads a live source.

No deployment file changes. These conventions replace per-source settings:

| Convention | Value |
| --- | --- |
| On/off | List `<source>` under `sources` in `client.yaml`. Unlisted sources register no job |
| Settings | One JSON object, `<source>.json`, in `ANALYTICS_SOURCE_SECRETS_ROOT` (default `/run/secrets/sources`). It holds credentials and plain settings. Errors name the file, never its contents. Shopify and Loop Returns use the same folder: `shopify.json` and `loop_returns.json` |
| State | `<ANALYTICS_INGESTION_STATE_ROOT>/<source>/<environment>/` (default root `/var/lib/analytics/ingestion`), one folder per dlt pipeline. `Target.source_pipeline(dataset, scope=...)` names the pipeline `<source>_<digest>` from the environment, destination, dataset and scope (such as the account), so a changed destination or account never resumes another's state. Loop Returns keeps a fixed name so its scope guard can refuse a changed target |
| Local raw file | `<source>.duckdb` in that state folder, the file local dbt attaches |
| Remote destination | The warehouse `client.yaml` names, unless the source is local-only: DuckLake from the `DUCKLAKE_*` settings, or Snowflake from the `SNOWFLAKE_*` settings ([ADR 0038](../../docs/adrs/0038-serve-each-client-from-ducklake-or-snowflake.md)). The DuckLake attaches as `lake` with Postgres metadata schema `lake`, as dbt attaches it; the catalog password reaches libpq through `PGPASSWORD`, so it never appears in the attach string that DuckDB repeats in errors. A missing setting stops the run; nothing falls back to another target |
| Environment | `ANALYTICS_ENVIRONMENT` must be `local`, `development` or `production`; CI is refused |

Activation checks that the settings file, and remotely the DuckLake catalog
password or Snowflake key, is
readable. It makes no network calls. A listed source with a missing file stops
the code location from loading. Only the local stack mounts the settings folder
today; remote kit sources need their own secret delivery first.

### Report windows

Daily report sources (GA4, TikTok Ads, Google Ads and Meta Ads) choose their
days with `kit.window.reread_window`, one rule for all of them:

- The first run starts at the source's first day: the day of `schedule.start`
  (GA4: `history_start`), or the lookback before today without one.
- Every later run rereads the source's lookback before the last day it
  covered, and that day, because the source revises recent days. No run starts
  before the first day.
- A run reads at most the source's maximum number of days and never past
  today (GA4: yesterday), so a long history or a long gap catches up over
  several runs. While the first day is in the future, a run reads no report.
- Days are calendar days in the zone the source reports them in when its API
  says so (Meta's ad account, GA4's property), otherwise in
  `reporting_time_zone`. `kit.window.local_day` reads both today and
  `schedule.start` in that zone.
- The last covered day is dlt state under `covered_through`, saved with the
  load package, so a failed run repeats its window. Every source reads it
  back through `kit.window.covered_through`, which stops the run on a value
  that is not a day rather than rereading from the first day.
- Run metadata names the days read `window_start` and `window_end`
  (`kit.window.window_metadata`); Google Ads prefixes them with each report's
  name, such as `campaign_daily_start`. A run that read no days omits them.

All four can also load a chosen stretch. Their jobs take
optional `start` and `end` run settings, days as `YYYY-MM-DD` in the source's
own time zone, both included; `end` defaults to the last day the source can
report. With no settings a run reads recent days as above.

- A requested stretch may reach before the first day scheduled runs start at.
- It never moves the last covered day and publishes no coverage, so the next
  recent run carries on from where recent runs got to.
- A stretch may be any length. One longer than the source's largest piece
  (TikTok Ads and Google Ads 180 days, Meta Ads and GA4 90) is cut into
  pieces, oldest first, and each piece is loaded before the next is read. A
  piece that fails stops the run and keeps the pieces already loaded;
  starting the same stretch again merges over them.
- A stretch that ends in the future or starts after its end is refused.

Recent runs keep their per-run maximum and catch up over several runs; ask
for a stretch to load a long history in one run.

A source opts in by wrapping its loader in `kit.dagster.Windowed`, with its
largest piece in days, and choosing
its days with `kit.window.Reread.days`, which returns the request or the recent
days.

A span longer than a source can read at once is cut with `kit.window.split`
(instants, each piece ending where the next starts) or `kit.window.split_days`
(calendar days, both ends included). Each source names its largest piece:
TikTok Ads requests at most 30 days, and a Loop Returns history window is a
set number of hours. A new source uses these instead of writing its own loop.

### Write policy

Every source load and reconciliation writes through `kit.writes.open_writes`,
and then through the `Writes.run` it returns, never through dlt's
`pipeline.run`. One module therefore decides three things for every pipeline:

- Loader settings. A pipeline must run with `raise_on_failed_jobs=true` and
  `auto_abort_on_terminal_error=false`, so a failed job leaves its package
  pending and retryable instead of counted as loaded.
- Pending packages. dlt's `run` loads a pending package and skips the data it
  was given. A load finishes the package first (`pending="finish"`, the
  default). A reconciliation refuses to start (`pending="refuse"`), and also
  refuses a loaded package with failed jobs, so its marks load in the run that
  decided them. `Writes.run` refuses to write while a package is pending.
- Payload files. A loaded package keeps no job files, because several sources
  hold personal data. Failed and pending packages keep theirs for recovery.

## GA4 reports
`ga4.source.load_ga4(env)` reads a fixed set of daily reports for one GA4
property through the Google Analytics Data API v1beta (`runReport` and
`getMetadata`). It is our own small client, not dlt's verified
`google_analytics` source: that source only appends days after the last load,
so it never corrects days GA4 is still processing, and it reads its settings
from dlt's secrets file. With `ga4` listed in `client.yaml`, the code location
registers the manual `ga4_reports_load` job, which run monitoring stops after
1,800 seconds. A `schedule` block adds `ga4_reports_refresh_schedule`,
stopped at first, at the `schedule.refresh` [cadence](#schedules-and-lanes):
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
  to 12 days ([report windows](#report-windows)). Days are in the property's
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

## Impact Radius actions
`impact_radius.source.load_actions(env)` reads the Impact v14 `Actions` list
with dlt's declarative REST API source. It is local-only and has no dbt models
yet. With `impact_radius` listed in `client.yaml`, the code location registers
the manual `impact_radius_actions_load` job, which run monitoring stops after
900 seconds.

- **Window.** Each run reads actions whose action date falls in the last three
  days. Impact limits one date filter to 30 days.
- **Pages.** Pages are numbered from 1 up to the response's `@numpages`, with
  20,000 actions per page.
- **Updates.** Rows merge on `Id`, so a rerun updates the actions it returns.
  An older action that changes upstream is not revisited, and nothing is
  deleted. A gap of more than three days between runs is not backfilled, so
  the table is not a complete or current ledger of every action.
- **Requests.** dlt's default HTTP session retries rate limits and server
  errors and gives each request a timeout.
- **Fields.** Only the documented fields in `impact_radius.source.FIELDS` are
  kept, all as source text. Customer contact and network fields are dropped
  before loading.
- **Recovery.** A failed load keeps its package, and the next run loads it
  before reading again.

`impact_radius.json` holds `account_sid`, `auth_token` and `campaign_id`, the
numeric program ID as a string. Impact requires the program; find its ID in
the Impact dashboard. The run loads
`raw_impact_radius.actions` in
`<state root>/impact_radius/local/impact_radius.duckdb`.

## TikTok Ads
`tiktok_ads.source.load_tiktok_ads(env)` reads one advertiser account through
the TikTok API for Business (Marketing API) v1.3. This is not the TikTok for
Developers API that serves a creator's own videos. It uses dlt's REST client
rather than the declarative REST API source, because the report window comes
from saved state, splits into chunks, and errors arrive in the response body.
Staging reads these tables as the `tiktok_ads` dbt source. With `tiktok_ads` listed in
`client.yaml`, the code location registers the `tiktok_ads_load` job, which
run monitoring stops after 1800 seconds. A `schedule` block adds
`tiktok_ads_refresh_schedule` at the `schedule.refresh`
[cadence](#schedules-and-lanes): `daily` or `weekly`.

| Table | Read | Key |
| --- | --- | --- |
| `campaigns` | `campaign/get/`, in full every run | `campaign_id` |
| `ad_groups` | `adgroup/get/`, in full every run | `adgroup_id` |
| `ads` | `ad/get/`, in full every run | `ad_id` |
| `ad_daily_report` | `report/integrated/get/`, basic ad-level report by day | `ad_id`, `stat_time_day` |

- **Report window.** TikTok updates attributed conversions for days after the
  fact, so each run re-reads the 7 days before the last day it covered, up to
  today in `reporting_time_zone` ([report windows](#report-windows)). The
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
- **Fields.** Only the documented fields in `tiktok_ads.source` are kept, all
  as source text. Metric values stay TikTok's strings, in the account currency.
- **Empty tables.** A run creates every table, even one with nothing to read,
  so staging finds it empty rather than missing.
- **Recovery.** The last covered day is dlt state that loads with the package.
  A failed load keeps its package, and the next run loads it before reading
  again.

`tiktok_ads.json` holds `access_token`, a long-term advertiser access token,
and `advertiser_id`, the numeric ad account ID as a string. Create a developer
app in the [TikTok API for Business portal](https://business-api.tiktok.com/portal),
request the Ads Management and Reporting scopes, and authorize it for the ad
account to get the token. The run loads `raw_tiktok_ads` in
`<state root>/tiktok_ads/<environment>/tiktok_ads.duckdb` locally, or the
client's warehouse remotely.

Not yet verified against the live API: the requested metric and entity field
names, the `primary_status` filter on `campaign/get/` and `ad/get/` (documented
for ad groups), the rate limit codes, and whether an `end_date` on the
advertiser's tomorrow is accepted for accounts behind UTC. Check them in the
first live load.

## Klaviyo
`analytics_ingestion.klaviyo.source.load(env)` reads Klaviyo's REST API at
revision `2026-10-15` with dlt's declarative REST API source and loads dataset
`raw_klaviyo`. It loads to the client's warehouse remotely, like the other kit
sources, and has no dbt models yet. This first slice reads the account and
metrics; campaigns, flows, lists, segments, profiles, events, membership and
the catalog follow in later issues (#19).

| Module | Responsibility |
| --- | --- |
| `klaviyo/source.py` | Entity and column declarations, requests, rows and evidence |
| `defs/klaviyo.py` | Asset `raw/klaviyo/klaviyo_raw`, job `klaviyo_load` and schedule `klaviyo_refresh_schedule` (stopped by default), from `kit.dagster.manual_capture` |

| Setting | Meaning |
| --- | --- |
| `sources.klaviyo` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | Required in a `schedule` block; no tick runs before it. A sweep reads everything, so it sets no window |
| `schedule.refresh` | Sweep [cadence](#schedules-and-lanes), `daily` or `weekly`. Required in a `schedule` block. Hourly event refreshes (#24) would move the source to a faster lane |
| `klaviyo.json` | `{"api_key": "pk_..."}`: a private API key with read-only scopes |

- **Requests.** Every request sends `revision: 2026-10-15` and
  `Authorization: Klaviyo-API-Key <key>`, follows `links.next`, and names the
  declared fields (`fields[<type>]`). A field Klaviyo adds is ignored until it
  is declared in `klaviyo.source.ENTITIES`. dlt's HTTP session retries rate
  limits and server errors and honours `Retry-After`.
- **Contract.** Each table and column carries a description in the dlt schema.
  Nested objects, such as a metric's `integration`, are single JSON columns. A
  value that no longer fits its declared type fails the run, and the run loads
  nothing.
- **Keys and repeats.** Rows merge on Klaviyo `id`, so a rerun updates rows and
  never duplicates them. A to-one relationship is kept as the related ID, such
  as `mapped_metrics.metric_id`.
- **Deletions.** Every run is a sweep. Each row carries `_seen_at`, the start of
  the last run that read it. After an entity's last page, the same load package
  appends one `klaviyo_batch_evidence` row with the run's ID, that `seen_at`
  and the row count. A sweep counts only when the evidence row's `_dlt_load_id` is in
  `_dlt_loads` with status 0. A row whose `_seen_at` is older than its entity's
  latest counted sweep is a record Klaviyo no longer returns; the row stays.
- **Recovery.** A failed read loads nothing. A failed load keeps its package,
  and the next run loads it before reading.

| Table | Content |
| --- | --- |
| `account` | The account the key belongs to: contact details, time zone, currency |
| `metrics` | Event types, such as Opened Email, and the integration that sends them |
| `custom_metrics` | Named combinations of metrics |
| `mapped_metrics` | Klaviyo's built-in metric roles, such as revenue, and the metric mapped to each |
| `klaviyo_batch_evidence` | One row per entity per completed read |

Staging reads these tables as the `klaviyo` dbt source; the account's
`contact_information` stays in raw.

Local runs load `<state root>/klaviyo/local/klaviyo.duckdb`. The job carries
`analytics/exclusive-resource=klaviyo`, so one Klaviyo run runs at a time, and
run monitoring stops it after an hour. A schedule tick skips while a run is
queued, running or canceling. Launch it by hand with no config.

## Roster
`analytics_ingestion.roster.source.load(env)` reads Roster's v2 API with dlt's
declarative REST API source and loads dataset `raw_roster`. It loads to the
client's warehouse remotely, like the other kit sources. dlt pages, retries,
keeps the cursor and merges; the code here is what Roster's API needs beyond
that, each quirk a named setting with the observation behind it.

| Module | Responsibility |
| --- | --- |
| `roster/tables.py` | Each table's endpoint, columns and row shape |
| `roster/source.py` | API settings, the routine run and requested days |
| `roster/reread.py` | The reread, lookups by ID and recorded deletions |
| `defs/roster.py` | Asset `raw/roster/roster_raw`, jobs `roster_load` and `roster_reread`, and their schedules (stopped by default) |

| Setting | Meaning |
| --- | --- |
| `sources.roster` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.refresh` | Load [cadence](#schedules-and-lanes), `daily` or `weekly`. A `schedule` block also adds the weekly reread. It takes no `start`: a run reads from where the last one stopped |
| `roster.json` | `{"api_token": "..."}`: a Roster API token |

| Table | Content | Read by |
| --- | --- | --- |
| `attributions` | Orders Roster credits to an ambassador | `updatedAt` |
| `referral_rewards` | Commission or points earned for a referral | `updatedAt` |
| `clicks` | Clicks on referral links | `createdAt` |
| `contacts` | Ambassador profiles | In full, every routine run |
| `deletions` | Rows a reread confirmed Roster deleted | |

- **Routine run.** `roster_load` with no settings reads the three dated
  tables from three days before the newest time already loaded until the run
  started, and every contact. Rereading three days on every run replaces
  proving each read complete: a row a read missed because rows moved between
  pages is read by the next run. The first run starts three days before it
  began, and no later run reads from before that.
- **History.** `roster_load` with a `start` day, and optionally an `end`,
  reads the dated tables over those UTC days and leaves the cursor where it
  was. A stretch longer than 30 days is read in pieces, each loaded before
  the next is read, because Roster slows down as a date window widens.
- **Reread.** `roster_reread` reads the last `days` days (120 by default) of
  attributions and rewards again. It picks up fields Roster changes without
  moving `updatedAt`, such as an order's status. A row in those days that the
  reread did not return is looked up by ID: one that exists is loaded again,
  and one Roster answers 404 for goes into `deletions`. The row stays in its
  table. It is deleted while its `_synced_at` is before its `confirmed_at`
  in `deletions`; if Roster returns it again, a later read makes it live.
- **Contract.** Each table keeps only the columns declared in
  `roster.tables`, named as dlt names nested fields (`order__total_price`).
  Keys are whole numbers. Every other value stays text in JSON's spelling, so
  no number or time is reinterpreted at load. A field Roster adds is ignored
  until it is declared. Every row carries `_synced_at`, the start of the last
  run that read it.
- **Keys and repeats.** Rows merge on Roster's ID, so a rerun updates rows and
  never duplicates them. A short but successful contacts read cannot remove
  contacts already loaded.
- **Slow rewards.** Roster can take a second or more per reward row, and its
  gateway answers 504 at 120 seconds. A read that times out is repeated with
  the next smaller reward page: 250, 50, then 10. A routine run starts at 50.
- **Recovery.** A failed read loads nothing and leaves the cursor, so the
  next run reads the same window again. A failed load keeps its package, and
  the next run loads it before reading.
- **Coverage.** A routine run publishes `roster` as complete until the run
  started. Requested days and a reread publish nothing.

Known limits, accepted when the pipeline was first built against one account
on 2026-11-16 and 2026-11-17:

- A deletion, or a change that does not move `updatedAt`, is not seen until
  the next reread, and never on rows last updated before the reread's days.
- A row Roster holds that no read has ever returned cannot be looked up by
  ID. That was about 1 in 10,000 rows of a 30 day reread.
- After a long stop, the routine run's one window is wide and may time out.
  Load the missed days with a `start` first.
- Contacts are never marked deleted.

Staging reads these tables as the `roster` dbt source, and leaves out the
attributions and rewards that are deleted by this rule. Raw keeps them.

Local runs load `<state root>/roster/local/roster.duckdb`. Both jobs carry
`analytics/exclusive-resource=roster`, so one writes at a time. Run
monitoring stops a load after two hours and a reread after eight.

## GoodDay inventory
`analytics_ingestion.goodday` reads the vendor's BigQuery `inventory_by_item`
view with dlt's built-in `sql_database` source, through the `sqlalchemy-bigquery`
driver, and loads it with dlt. dlt reflects the view's column types and streams
the query result in chunks of 1,000 rows.
The client's warehouse is the remote destination. The `local` target loads
`<state root>/goodday/local/goodday.duckdb`, the file local dbt attaches
([ADR 0029](../../docs/adrs/0029-load-every-source-into-local-duckdb.md)); tests
use a SQLite stand-in for the view and DuckDB for the destination. No separate GCS export service, reference-table loads, transformations,
Shopify joins, or schedules are introduced.

## Google Ads
`google_ads.source.load_google_ads(env)` reads one Google Ads account through
Google Ads API v26. Each read is one Google Ads Query Language (GAQL) query
sent to the REST `googleAds:search` method, through dlt's REST client. The
source does not use dlt's verified `google_ads` source: that source is a
preliminary stub with four replace-only tables and no performance metrics, and
it adds the `google-ads` SDK. Staging reads these tables as the `google_ads` dbt source. With
`google_ads` listed in `client.yaml`, the code location registers the
`google_ads_load` job, which run monitoring stops after 1800 seconds. A
`schedule` block adds `google_ads_refresh_schedule` at the `schedule.refresh`
[cadence](#schedules-and-lanes): `daily` or `weekly`.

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
  ([report windows](#report-windows)). The first run starts on the day of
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

## Meta Ads
`meta_ads.source.load_meta_ads(env)` reads one ad account
from Meta's Marketing API (Graph API v27.0) with dlt's REST client. It loads
the client's warehouse remotely and local DuckDB locally. Staging reads its
tables as the `meta_ads` dbt source. With `meta_ads` listed in `client.yaml`, the code location registers the
`meta_ads_load` job. A `schedule` block adds `meta_ads_refresh_schedule` at
the `schedule.refresh` [cadence](#schedules-and-lanes): `daily` or `weekly`.

- **Objects.** Each run reads the ad account and every campaign, ad set, ad
  and ad creative, including archived and deleted ones. Each table merges on
  `id`, so a rerun updates rows in place. Nothing is deleted.
- **Insights.** Daily ad-level delivery and spend merge on `ad_id` and
  `date_start`. Conversions, their values and their cost per action land in
  `ad_insights__actions`, `ad_insights__action_values` and
  `ad_insights__cost_per_action_type`, one row per action type, with columns
  for the 1-day click, 7-day click and 1-day view windows. Meta stopped
  returning the 7-day and 28-day view windows on 2026-01-12.
- **Window.** Days are in the ad account's time zone, which Meta reports, so
  today and the day of `schedule.start` are read there
  ([report windows](#report-windows)). The first run starts on that day, or 28
  days back without a schedule. Because Meta revises conversions after the
  fact, each later run rereads the 28 days before the last covered day, and no
  run starts before `schedule.start`. A run reads at most 90 days, so a long
  history loads over several runs. Meta keeps about 37 months of insights, so
  a run never starts more than 1,080 days ago.
- **Recovery.** The last covered day is saved in dlt state with the load, so a
  failed run never skips days. A run without local state takes the saved state
  from the warehouse first. A failed load keeps its package, and the next
  run loads it before reading again.
- **Requests.** dlt's default HTTP session retries HTTP 429 and server errors
  and gives each request a timeout. Meta reports throttling as HTTP 400, which
  is not retried: the run fails with Meta's own message, and the next run
  resumes from the last loaded day.
- **Values.** Dates are in the ad account's time zone and money values are
  exact decimals in its currency, as `ad_accounts` records. Budgets are in the
  currency's minor units, such as cents. Nested settings, such as targeting,
  are JSON columns.
- **Empty tables.** A run creates every table, the three action tables
  included, even with nothing to read, so staging finds it empty rather than
  missing.

`meta_ads.json` holds `access_token` and `ad_account_id`, the `act_` ID of the
ad account. Use a system user token from Meta Business Settings with the
`ads_read` permission on that ad account. Locally, the run loads `raw_meta_ads`
in `<state root>/meta_ads/local/meta_ads.duckdb`.

## BigQuery tables

`analytics_ingestion.bigquery` loads BigQuery tables and views that
`client.yaml` lists, with dlt's built-in `sql_database` source through the
`sqlalchemy-bigquery` driver. dlt reflects each table's column types and streams
the query result in chunks of 1,000 rows. Tests use a SQLite stand-in for
BigQuery and DuckDB for the destination. Custom SQL, column selection and
deletes in `change_timestamp` mode are not supported.

### Connections

Each entry under `sources.bigquery` is a named connection: one BigQuery dataset
read with one service account. GoodDay inventory is the connection `goodday`:

```yaml
sources:
  bigquery:
    goodday:
      project: vendor-project          # where the tables are
      dataset: merchant_export
      billing_project: my-billing      # charged for query jobs
      location: US                     # query location
      schedule:                        # optional; starts stopped
        start: "2026-11-15T00:00:00Z"  # earlier ticks are skipped
        refresh: daily                 # required; daily or weekly
      tables:
        inventory_by_item: {mode: snapshot}
        orders:
          mode: change_timestamp
          primary_key: [order_id]
          cursor: updated_at
        customers: {mode: scd2}
```

The connection name is lowercase (`[a-z][a-z0-9_]*`) and may not be another
source's name. It names everything the connection owns:

| Item | Value |
| --- | --- |
| Settings file | `bigquery_<name>.json`: `{"service_account": <the read-only service-account key, exactly as Google issues it>}`, which a person can enter in Dipper's form. No generic Google credential is used. |
| Raw schema | `raw_<name>`; each table loads under its source name |
| Local raw file | `<state root>/<name>/local/<name>.duckdb`, which local dbt attaches ([ADR 0029](../../docs/adrs/0029-load-every-source-into-local-duckdb.md)) |
| Dagster | asset `raw/bigquery/<name>`, job `bigquery_<name>_load`, schedule `bigquery_<name>_refresh_schedule` |
| dbt gate | `bigquery.<name>` in `ANALYTICS_ENABLED_SOURCES` |

The job carries `analytics/exclusive-resource=bigquery-<name>`, so the queued run
coordinator serializes the connection's writers, and it does not retry. Run
monitoring stops it after an hour. The schedule skips a tick before `schedule.start`
and while a run of the job is queued, running or canceling. Imports and definition
checks make no network calls.

### Load modes

Tables load one after another, each in its own load package, in the order
`client.yaml` lists them. Each read is one billed BigQuery query with the query
cache off; there is no per-query cost cap.

| Mode | Each run reads | Raw table keeps |
| --- | --- | --- |
| `snapshot` | The whole table | Every capture: rows with `_capture_id` and `_row_number`, and one evidence row in `<table>_captures` |
| `scd2` | The whole table | Row history: dlt closes a changed or missing row in `_dlt_valid_to` and adds the new version with `_dlt_valid_from`. Current rows have a null `_dlt_valid_to`. |
| `change_timestamp` | Rows from the last `cursor` value on (the first run reads all) | The latest row per `primary_key`. Of rows sharing a key, the newest `cursor` wins. Source deletes stay. |

- `scd2` compares whole rows, so it needs no key. A read with no rows changes
  nothing, so an emptied source table keeps its last current rows.
- `change_timestamp` keeps its cursor in dlt state and filters the query by it.
  Primary-key columns may not be null. Rows that change without moving the
  cursor are missed.
- Changing a table's mode after it has loaded is not supported. Drop its raw
  table and the connection's state first.

### Raw contract

- Column types come from dlt's reflection. Source `NUMERIC` stays decimal with
  its precision and scale. `TIMESTAMP` loads as a time-zone-aware instant;
  `DATETIME` stays naive. `FLOAT` stays approximate. Type changes fail; new
  columns are added. Nested fields stay JSON.
- dlt normalizes column names to snake_case. Leading `_` is reserved for loader
  metadata, and a source column that starts with `_` fails the load.
- Raw columns carry a generic description. The staging models describe what
  each column means.
- In `<table>_captures`, `capture_id`, UTC `captured_at` (capture start), UTC
  `observed_at` (source read start), `source_relation` and `row_count`
  describe each snapshot. Neither time proves the source data is fresh.
  `row_count` proves the result was read to the end. A zero-row result is a
  valid empty capture.

**A visible snapshot row is not proof of a complete capture.** Rows and evidence
share a load package, but individual table loads can finish at different times.
Join the evidence to `_dlt_loads` with `status = 0`, select the latest eligible
capture even if its count is zero, and join rows by both capture and load ID:

```sql
with latest_capture as (
    select c.*
    from raw_goodday.inventory_by_item_captures c
    join raw_goodday._dlt_loads l on l.load_id = c._dlt_load_id
    where l.status = 0
    order by c.captured_at desc, c.capture_id desc
    limit 1
)
select i.*
from raw_goodday.inventory_by_item i
join latest_capture c
  on i._capture_id = c.capture_id and i._dlt_load_id = c._dlt_load_id
```

An empty result can mean a completed empty capture or no successful capture
yet; inspect `latest_capture.row_count` and presence separately.

### State and recovery

State lives under `<state root>/<name>/<environment>/<pipeline-name>/`. The
pipeline name (`Target.pipeline_name`) includes a digest of environment, source
project and dataset, destination (DuckLake catalog host/port/database, Snowflake
account/database, or the local DuckDB file) and raw schema, so those identities
never share a cursor.

Before reading BigQuery, a run loads any pending package a failed run left,
without querying BigQuery again; a recovered snapshot keeps its capture ID. A
failed read loads nothing for that table. A failed destination job keeps a
recoverable package that the successful-load filter excludes. Preserve the state
volume and do not drop pending packages to make a run proceed. The
[write policy](#write-policy) rejects unsafe dlt loader settings first.

Only the local stack mounts kit settings today, so remote runs need a remote
settings delivery first.

### GoodDay inventory

The `goodday` connection reads the vendor's `inventory_by_item` view in
`snapshot` mode; the GoodDay staging models need that connection name, table and
mode. The legacy business grain is merchant/item/location/channel, but key
columns can be null and uniqueness is unverified, so raw loading does not
deduplicate. Average cost is approximate raw data, **not approved exact money**:
currency and cost basis are unverified. Retained captures have no automatic
expiry and begin at the first successful capture. Define retention, approve
source access and cost, and reconcile to a named ERP report before relying on it.

## Google Sheets captures

The `google_sheets` source captures one or more spreadsheet tabs as retained
history: every run appends a new observation of each tab instead of replacing
the last one. It suits reference data kept in a sheet, such as a product
catalog. It runs only on the `local` target
([ADR 0029](../../docs/adrs/0029-load-every-source-into-local-duckdb.md)).
Development and production reject it, and CI uses fixtures only.

With `google_sheets` listed in `client.yaml`, the code location registers the
`google_sheets_capture` job, which materializes
`raw/google_sheets/google_sheets_raw`. It uses the
[kit conventions](#adding-a-source). It does not retry, and run monitoring
stops it after 600 seconds. An optional `schedule: {refresh: <cadence>}` block
adds `google_sheets_capture_refresh_schedule`, stopped at first, at any
[cadence](#schedules-and-lanes) from `every_5_minutes`. Every scheduled run
appends another observation of each tab.

`client.yaml` lists the tabs to capture under `sources.google_sheets.sheets`:

```yaml
sources:
  google_sheets:
    schedule: {refresh: hourly}
    sheets:
      - table: product_catalog
        spreadsheet_id: <spreadsheet ID from the sheet URL>
        sheet_id: 0
        columns: {SKU: sku, Product Name: product_name}
        text_columns: [sku]
```

`google_sheets.json` holds only `service_account`, the credential used with
the `spreadsheets.readonly` scope. A person can enter it in Dipper's form
([ADR 0047](../../docs/adrs/0047-describe-each-settings-file-a-person-fills-in.md)).

- `table` names the raw tables, `<table>_rows` and `<table>_captures`.
- `sheet_id` is the tab's numeric ID (the `gid` in its URL), so renaming the
  tab does not change what is read.
- `columns` maps each exact source header to its loaded column name. Headers
  match exactly, including spacing and case. Unlisted columns are never read.
- `text_columns` lists columns whose cells must hold text, never a number
  coerced to text, such as SKUs.

Each tab loads through its own dlt pipeline into the `raw_google_sheets`
dataset of `<state root>/google_sheets/local/google_sheets.duckdb`, the file
local dbt attaches, so one tab's pending package never blocks another. Reads
for one tab stop at a 120-second wall limit, on top of each response's
40-second budget.

### Extraction and upstream compatibility

The verified Google Sheets source was inspected at revision
[`5c851c48a5601d82c63419ba10aa19b74b22fbf0`](https://github.com/dlt-hub/verified-sources/tree/5c851c48a5601d82c63419ba10aa19b74b22fbf0/sources/google_sheets).
Its `process_range` skips blank rows without retaining their physical row number;
separately processing selected noncontiguous columns cannot safely reconstruct
membership across gaps. It also samples types, supplies fallback headers, skips
empty ranges and defaults to replacement, rather than retained captures. These
behaviors do not satisfy this source's aligned-row and complete-empty contracts.
No upstream connector code is vendored or installed.

The small adapter uses Google's supported
[`spreadsheets.get`](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets/get)
and [GridData offsets](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets/sheets#GridData),
then native dlt 1.31.0 loading. `google_reader(credentials)` requires explicitly
supplied Google credentials scoped **only** to `spreadsheets.readonly`. It creates
an `AuthorizedSession` with source-request refresh retries disabled; it never
chooses an identity, reads credentials or changes scopes. The GET endpoint supports
this read-only scope; the former POST `getByDataFilter` endpoint does not document
support for it. No broader grant is needed or authorized. Requests 2.34.2 remains
the existing direct dependency. The local entrypoint above is the only runtime wiring.
Before relying on live captures, verify that adjacent ranges retain separate GridData
blocks and check empty-formula response
shapes. A cell with `effectiveValue.stringValue` but no `formattedValue` currently
fails safely; do not assume fixture success proves that source representation.

- The spreadsheet and numeric tab identity come from the settings file.
  At most three spreadsheet GETs occur per tab capture: metadata only resolves the
  numeric ID to its current title; a bounded first-row range resolves exact headers;
  one batch reads only the configured single-column ranges, including headers.
  Titles are always quoted, apostrophes are escaped, and Requests-compatible query
  encoding preserves repeated ranges. This avoids named-range ambiguity. Each
  cell response must retain the same title, ID and bounded grid. Rename or header
  drift aborts the capture. Other-tab metadata and unselected header names are
  inspected but never retained or logged; other-tab cells and excluded data
  columns are never requested.
- Each range keeps its physical start position. Blank interior cells and independently
  omitted trailing blanks do not shift other columns. Duplicate/missing headers,
  unexpected offsets, absent/duplicate ranges and changed grid bounds fail before
  extraction reaches dlt. Headers are rechecked in the data response. Formula
  errors such as `#N/A` in data cells persist in the source sheet, so they are
  captured as blank cells rather than failing the capture; an error in a
  configured header still fails it.
- The reviewed bounds are 20,000 grid rows and 200 columns; larger grids fail rather
  than truncate. HTTP calls have 10/30-second connect/read timeouts, reject
  redirects and non-200 responses, and stream at most 16 MB before JSON parsing.
  Streaming checks a 40-second per-response elapsed budget. A blocked socket may
  return only at its read timeout. The local entrypoint adds the 120-second wall
  limit across a capture's reads, and Dagster stops the run after 600 seconds.
  Remote callers must enforce equivalent limits. There is no custom retry loop,
  including no automatic spreadsheet retry after a 401 response.
- Selected source strings are retained without display formatting, trimming or
  case changes. Other cells retain display text without date interpretation. Empty cells are nullable. Columns in `text_columns` must
  have a string-valued source cell, never numeric coercion. Duplicate or blank
  keys in populated rows remain raw evidence; downstream business-key checks
  decide whether they are valid.
  Entirely empty selected rows are not captured. Excluded-only rows do not create
  membership. Formula results are observations, not source formula history.

### Raw history, completeness and recovery

`<table>_rows` has one row per populated physical row per observation, with
every configured column as text, `_sheet_row`, `_capture_id` and native dlt metadata.
The raw key is observation plus physical row, not a business key. `<table>_captures`
records immutable capture identity, spreadsheet/tab identity, `started_at`,
`observed_at` and `row_count`. Both relations and every source/metadata column have
dlt schema descriptions. Schema drift fails rather than coercing selected types.
These raw fields are not approved for reporting; privacy classification and
business models remain transformation and consumer work.

`observed_at` is the UTC instant after the data response, never planned midnight
or an introduction/exit date. Reads are not transactionally isolated from edits;
read bounds and header/grid checks do not promise a transactional sheet snapshot.
Each fresh extraction appends a new identity, even if unchanged. Captures retain
past values and absence membership without expiring earlier observations. A
validated header-only result creates both relation schemas and explicit zero-row
evidence. Partial/failed reads never establish a new observation.

**Visible evidence is not a completed load.** Require `<table>_captures` to
join `_dlt_loads` by `_dlt_load_id = load_id` with `status = 0`. Join rows to that
capture by **both** `_capture_id = capture_id` and matching `_dlt_load_id`.
A pending table can be visible while another table fails. Select capture evidence,
including zero-row captures, rather than inferring membership from the latest row.
Business validation still follows; successful raw loading does not validate keys.

`capture_sheet` first recovers pending packages, then reads a **new** capture.
For recovery alone, use `kit.writes.open_writes(pipeline)`: this is the shared
[write policy](#write-policy) every source uses, which operates on native dlt
packages and rejects unsafe loader settings. Recovery preserves the captured identity and
observation time without rereading Sheets, including failures in either rows or
evidence loading. Do not discard pending packages or state to clear failures.
Callers must serialize access and keep pipeline/state/destination identities
explicit and isolated by environment. Only the local entrypoint above has runtime wiring
and source access, so fixture success is not remote or live acceptance.
