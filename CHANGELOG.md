# Changelog

Each toolkit version is one set of images built from one tagged commit by
`./scripts/platform local release v<version>` ([ADR 0036](docs/adrs/0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md)).
Each push to main that passes the checks it needs moves the `nightly` tag
and prerelease, which a client can pin as `TOOLKIT_VERSION=nightly`. Each
night, entries under `## Unreleased` become a stable release once every
check passes, and the entries move under its version
([ADR 0082](docs/adrs/0082-release-every-passing-push-to-main.md),
[ADR 0083](docs/adrs/0083-ship-nightly-on-each-push-and-stable-each-night.md)). Each
section lists breaking changes and the steps a client upgrade needs. Its
[GitHub release](https://github.com/ask-dipper/pipelines/releases) says
first whether an upgrade needs any step.

## Unreleased

## 8.1.0

- Key listings that would erase every eligible row now fail before deletion.
  Verify the account and ID list, including when a source really became empty.
- Roster reconciles rewards by distinct ID. Gorgias paces requests, Shopify
  rejects ignored searches and retries internal errors, and Meta distinguishes
  throttling from access failures. Klaviyo validates filters and snapshot pages.
- Klaviyo can read events with up to three readers and profile IDs with two.
  `event_readers` and `profile_readers` both default to `"1"` in `klaviyo.json`.
- VeraCore checks list completeness and splits long order queries on server
  limits. Daily balances and Google Sheets copies use the actual reporting day
  even on historical reads. Sheets nulls stay blank. Rivo no longer claims
  coverage past the read time.
- Klaviyo event and Roster reward loads no longer fail when a window starts
  inside a second or millisecond. Scheduled loads were not affected.
- `contract.json` prints each staging column on one line, which makes the file
  a fifth smaller. Its content is unchanged. Upgrade step: none.

## 8.0.0

- Breaking: Removed the `bigquery_estimate` Dagster job and its entry in
  `contract.json`. BigQuery table loads and deletion checks are unchanged.
  Upgrade step: remove calls to this job from scripts and integrations.

## 7.4.0

- `client.yaml` accepts `warehouse: motherduck`: a DuckLake database on
  MotherDuck's storage and compute
  ([ADR 0096](docs/adrs/0096-add-motherduck-as-a-serving-warehouse.md)). Set
  `MOTHERDUCK_DATABASE` and `MOTHERDUCK_TOKEN_HOST_PATH` in the env file.
  Loads and dbt builds run four at once, as on DuckLake and Snowflake. The
  lake's backup, relocation, compaction and maintenance jobs are not defined
  on a MotherDuck client, and a history trim is refused. Checked live with
  synthetic loads and builds; no real source has loaded this way yet. `contract.json` lists the new value under
  `client_yaml.warehouses`. Upgrade step: none.

## 7.3.0

- Every startable Dagster job now declares its role in `analytics/job-role`.
  Tools can distinguish source loads and model builds from lookups, checks and
  maintenance even when those jobs have schedules. Upgrade step: none.

## 7.2.0

- Bucket-backed DuckLake loads and dbt builds now reuse each other's local
  Parquet blocks on the stack's private `working` volume. The shared cache
  targets 8 GiB and needs no backup. Upgrade step: none.

## 7.1.0

- Automatic dbt builds check affected data after a load instead of testing
  unrelated sources again. The first build each reporting day and manual builds
  still run all applicable data tests. Upgrade step: none.
- Bucket-backed DuckLake builds reuse local Parquet blocks on the stack's
  private `working` volume. Treat it as client data. The cache targets 8 GiB
  and needs no backup. Upgrade step: none.
- Load schedules now support custom windows, local exceptions, pauses and
  starts after other loads succeed. The optional `calendar` setting applies
  to a refresh or an individual audit. Existing names, switches and timing
  remain unchanged. Upgrade step: none.

- The read-only `bigquery_estimate` job previews a table and its separate
  deletion scan without starting a load. Upgrade step: none.
- Each load attempt logs recovery and dlt step times separately. Reopening
  a pipeline reclaims unpublished extraction files left by an interruption.
  Upgrade step: none.
- Klaviyo combines conversion profile requests across event pages and
  refuses a truncated read. VeraCore identifies the connection and endpoint
  on an HTTP 404 instead of trying to parse the missing orders as JSON.
  Upgrade step: none.

- Fix: `lake_compaction` flushes inlined data and deletes one table at a time
  with DuckLake internal retries disabled and retries snapshot conflicts from
  Python instead. This avoids a DuckLake 1.0 Postgres-catalog bug where an
  internal commit retry rolled back the cleanup of `ducklake_inlined_delete_*`
  while committing the flushed Parquet delete file, causing subsequent reads
  and rewrites to resurrect deleted rows. Upgrade step: none.

- Fix: DuckLake bucket connections in dbt and ingestion now enable HTTP
  connection caching, HTTP and Parquet metadata caching, and skip remote
  re-validation for immutable Parquet files, and dbt disables insertion-order
  preservation on DuckLake. `Target.destination()` also creates its state
  folder before opening DuckDB so `lake_compaction` can spill to `duckdb.tmp`
  on large sources. Upgrade step: none.

## 7.0.0

- Breaking: `raw_upgrade` no longer migrates pre-2.1 raw schemas or their
  local DuckDB files. If a lake still uses those names, run `raw_upgrade`
  on version 6.0.0 before upgrading.
- Breaking: `client.yaml` now rejects duplicate keys, non-integer versions,
  host-specific reporting time zones and non-list Shopify `approved_metafields`
  other than null. Use `version: 1`, an IANA area/location or `UTC`, and a list
  of approved metafields. Name each BigQuery and Snowflake connection.
- Breaking: Python callers of `accepted_settings` should read
  `client_yaml.settings` in `contract.json`. The index now includes all table
  schedules and audit times from `blocks`.
- Fix: source loads compare window bounds in UTC, so the repeated hour when
  clocks go back can load. Direct callers of `kit.windowed.load` must pass
  time-zone-aware bounds. Scheduled loads need no upgrade step.
- Breaking: encrypted custom pipe credentials require the confirmed hosts
  for both checks and loads. Upgrade step: [prepare a separate copy with
  each pipe's approved hosts](docs/encrypted-source-settings.md#confirm-custom-pipe-hosts)
  and pin the matching writer and contract. Library keys keep their format.

- Breaking: ingestion uses simplejson and stops an older incremental pipe
  before an ambiguous append can repeat rows. Upgrade step: [check the
  pipe's cursor and use a stable key with merge where needed](packages/ingestion/docs/pipes.md#upgrade-an-incremental-pipe).
  New pipes and toolkit sources need no change.
- Google Ads, Meta Ads, TikTok Ads, Klaviyo and VeraCore mask echoed
  credentials in their error messages. Upgrade step: none.
- Pipe previews mask credentials echoed in sample values. Upgrade step: none.
- Pipe checks and loads remove echoed credentials before shortening error
  messages, including JSON escapes. Upgrade step: none.
- Breaking: Python pipe checks and loads require Linux syscall filtering.
  Upgrade step: [check Python pipes on the target host](packages/ingestion/docs/pipes.md#check-python-pipe-isolation)
  with the pinned ingestion image before restarting schedules.
- Breaking: the platform requires a private environment file. Upgrade step:
  [check its owner, mode and links](deploy/compose/README.md#keep-the-environment-file-private)
  before running any command. Use the checked-in local fixture for CI.
- Compose mounts the source settings private key only in ingestion and its
  runs. Upgrade step: for an [encrypted settings folder](docs/encrypted-source-settings.md)
  set `SOURCE_SETTINGS_KEY_HOST_PATH` to the separate private file and recreate
  the services. Direct JSON mounts need no change.
- Compose configuration previews mask credentials and refuse to dump
  interpolation inputs. Upgrade step: use `config --quiet` for validation
  and run service commands directly instead of reusing preview output.
- Operators can [prepare and rotate source settings offline](docs/encrypted-source-settings.md).
  Upgrade step: prepare a separate directory and verify it before switching.
  Existing direct JSON mounts need no change.
- Ingestion can read [encrypted source settings](docs/encrypted-source-settings.md)
  for connectors, named connections and client pipes. Upgrade step: none
  for existing direct JSON mounts. Install this reader before switching writers.
- PostgreSQL and the bundled catalog backup tools move to 16.16. Upgrade step:
  [back up the metadata and catalog and review the minor release notes](deploy/compose/README.md#upgrading-postgresql-16)
  before recreating the services.
- Shopify inventory levels now include `snapshot_at`, the UTC time the stock
  batch finished loading. Upgrade step: rebuild staging; no reload is needed.
- DuckLake maintenance now expires snapshots in bounded batches, raises Postgres
  `max_locks_per_transaction` to 512 in `deploy/compose/ducklake.yaml`, vacuums
  the Postgres catalog after expiry (using `VACUUM (FULL, ANALYZE)` with a
  15-second lock timeout on core catalog tables after large expirations), and
  adds a nightly `lake_compaction` job and `lake_compaction_schedule` that
  compacts each idle source's raw schemas under that source's exclusive-resource
  tag ([ADR 0090](docs/adrs/0090-batch-ducklake-expiry-vacuum-catalog-and-compact-sources.md)).
  Upgrade step: restart the DuckLake stack so Postgres picks up the new
  `max_locks_per_transaction` setting.
- Fix: VeraCore no longer multiplies product quantities for repeated
  shipments or shipping units on multi-box orders. Reload affected order
  windows to correct earlier quantities. A canceled header alone does not
  prove that every line was canceled.
- Loop Returns adds returned and exchanged items. Extensiv adds allocated
  primary quantities, invoice numbers and billing charge details. Google Ads
  adds a separate daily network report. Northbeam adds four breakdowns,
  returning customer metrics and lifetime accrual. After raw upgrades, run
  the affected sources before building staging to create new tables. Reload
  earlier windows to populate history. Northbeam requires Category, Platform,
  Revenue Source and Targeting breakdowns on the account.
- Fix: VeraCore retries dated order requests in smaller ranges when the server
  reports an execution timeout. Persistent timeouts still fail the load.
  Upgrade step: none.

- Repeated SQL loads now keep configured keys non-nullable even when the source reports them as nullable. Upgrade step: none.
- The ingestion code location loads its definitions faster, so a reload
  after a `client.yaml` change answers sooner. Checking whether a pipe was
  ever published walked the client repository's whole git history once
  per source with a schema rename, about 1.4 seconds each on a client with
  350 commits and growing with every commit. It now walks the history once
  per HEAD and answers every pipe name from that walk. Upgrade step: none.
- Extensiv now keeps each package’s tracking number, carrier and ship date in `orders__packages`. Upgrade step: run `raw_upgrade` before staging existing tables. Reload earlier orders to populate their package details.
- VeraCore's `inventory_balances` keeps one copy of the stock report per
  day instead of only the last read. Each row carries `_snapshot_date`, the
  day it was read in the reporting time zone, and a later read of the same
  day replaces only that day's copy. `stg_veracore__inventory_balances`
  gains `snapshot_date` and lists every day read; filter to the latest day
  for stock as last read. See
  [VeraCore](packages/ingestion/docs/sources/veracore.md). Upgrade step: a
  client that loaded `inventory_balances` with 6.0.0 has rows without a
  `_snapshot_date`; delete them from `raw_veracore_<name>.inventory_balances`
  (`where _snapshot_date is null`) after `raw_upgrade` adds the column.
  Other clients: none.
- Google Sheets tabs support header aliases, excluded columns, a column range and custom header and data rows. Header-only tabs create empty text tables. Upgrade step: none.

## 6.0.0

- VeraCore loads four more tables into each connection's
  `raw_veracore_<name>`: `orders` with `orders__products` (every order in
  the OMS, unprocessed ones included, with its classification and the
  physical products each offer ships, from `GET api/Orders`), and
  `inventory_balances`, `backorders_detail` and `receipts`, each read from a
  Dynamic Reporting report. Staging adds `stg_veracore__orders`,
  `stg_veracore__order_products`, `stg_veracore__inventory_balances`,
  `stg_veracore__backorders` and `stg_veracore__receipts`. A refresh faster
  than daily reads orders with the other order tables; the report tables
  wait for the daily audit. `veracore_<name>.json` takes three optional
  report names, `inventory_report`, `backorders_report` and
  `receipts_report`; receipts load only when theirs is set. See
  [VeraCore](packages/ingestion/docs/sources/veracore.md). Upgrade step: a
  client with a VeraCore connection must give its web service user the
  `GetOrders` and `DynamicReporting` permissions in PMA, and access to the
  `Inventory (By Warehouse)` and `Backorders Detail` reports or the reports
  its settings file names, as
  [VeraCore credentials](packages/ingestion/docs/credentials/veracore.md)
  describes; until then its loads fail. A client model named like one
  of the five new staging models must be renamed first. Other clients: none.
- `lake-cutover` moves only what Pipelines owns and needs no Dipper checkout.
  `scripts/platform development lake-cutover bucket|disk` switches the
  catalog root and the code locations, then stops with the writer fenced and
  launches paused. Whoever runs a reader points it at the new root, and
  `scripts/platform development lake-cutover finish` releases the writer and
  restores the daemon and webserver. The command no longer reads
  `DIPPER_DIR` or `DIPPER_CLIENT_DIR`, writes Dipper's `.env` or recreates
  Cube, and the `lake-backup` and `lake-move` drills read the lake with
  DuckDB as `ducklake_reader` instead of building Dipper's Cube image. See
  [Move a DuckLake](docs/lake-move.md). Upgrade step: a client that moves
  its lake must move its readers itself between the two commands; with
  Dipper, set `DIPPER_LAKE_READER_SETTINGS_HOST_PATH` or
  `DIPPER_LAKE_VOLUME` in its client's `.env` and recreate `cube`. Other
  clients: none.
- Breaking: `ducklake_storage` in `contract.json` no longer lists
  `locations`, `writer_permissions` and `reader_permissions`. Nothing in the
  toolkit could hold them equal to the code, and
  [ADR 0084](docs/adrs/0084-store-ducklake-data-in-a-bucket.md) describes
  the accepted roots and the access each identity needs. Every remaining
  field of `ducklake_storage`, `ducklake_backup` and `ducklake_relocation`
  is now compared with the name the code, the Compose file or
  `scripts/platform` reads, so a rename fails a test. No variable, job or
  command changed its name. Upgrade step: a consumer that reads one of the
  three removed fields must stop. Other clients: none.
- New source: Extensiv (3PL Warehouse Manager, formerly 3PL Central), with
  named connections, one per customer at one facility. Connection `<name>`
  reads `extensiv_<name>.json` (`client_id`, `client_secret`,
  `user_login_id`) and loads orders with their lines and packages, receipts
  with their lines, and current stock into `raw_extensiv_<name>`. Its block
  under `sources.extensiv.<name>` takes `customer_id`, `facility_id`,
  `time_zone` and `history_start`, and staging adds six `stg_extensiv__*`
  models. Names, streets, contact details and notes never load. See
  [Extensiv](packages/ingestion/docs/sources/extensiv.md). Upgrade step:
  a client with a custom pipe named `extensiv` or `extensiv_<anything>`
  must rename it before upgrading, since those names now belong to the
  source and the client's settings would fail to load. Rename its entry
  under `pipes:`, its `pipes/<name>.yaml`, its `pipes/<name>.py` if it has
  one, and its settings file `<name>.json` if it uses one.
  The renamed pipe loads into a new `raw_<name>` dataset, so its history
  reloads there. Point its dbt sources at the new dataset, and drop the old
  pipe's dataset as [Pipes](packages/ingestion/docs/pipes.md) describes
  before adding an Extensiv connection with the old name, which would
  otherwise load into it. Other clients: none.
- Fix: dropping a client pipe forgets only its own asset,
  `raw/<pipe>/pipe_<pipe>_raw`, not every asset under `raw/<pipe>`, which a
  source's named connection with the same name could share; dropping a
  source or connection forgets only the tables under it, never a pipe asset
  its name matches. Upgrade step: none.
- `kit.rest.TableSpec` can declare nested lists (`nested` and `lists`),
  which load as nested tables with declared columns. Upgrade step: none.
- TikTok Ads loads more: the creative library's `videos` and `images`, the
  `identities` ads post as, `spark_ad_posts` (posts authorized for Spark
  Ads), an ad's image IDs in `ads__image_ids`, `ad_hourly_report`, and daily
  audience reports by age and gender, device platform and placement
  (`ad_age_gender_daily_report`, `ad_platform_daily_report`,
  `ad_placement_daily_report`). `ad_daily_report` gains 2- and 6-second
  views, 25/50/75% views, average watch time, follows and profile visits,
  and `ads` gains `identity_type`, `identity_authorized_bc_id` and
  `tiktok_item_id`. Each new table has a staging model, with
  `stg_tiktok_ads__ad_images` linking ads to library images. It stays one
  source, `tiktok_ads`, with one `client.yaml` block; an hourly refresh
  reads the daily and hourly reports and leaves the audience reports and
  snapshots to the daily audit. Upgrade step for a client that lists
  `tiktok_ads`: its token needs the Creative Management and TikTok Accounts
  scopes beside Ads Management and Reporting
  ([credentials](packages/ingestion/docs/credentials/tiktok-ads.md)), or
  loads fail on the new lists; then run `tiktok_ads_load` once, so the new
  raw tables exist before the next dbt build.
- Fix: `meta_ads_objects` reads `ad_videos` through the ad account's
  `/{ad_account_id}/advideos` edge with `id IN` filtering instead of direct
  `GET /{video_id}` node lookups, avoiding HTTP 400 code 10 permission errors
  on creatives that reference non-library/page-owned videos. Upgrade step: none.
- A source declaration says which scheduled run reads each table in one
  field, `reads`, replacing `weekly`, `weekly_rereads`, `daily` and
  `prune_weekly` on `SourceDeclaration` and `Plan`
  ([ADR 0089](docs/adrs/0089-let-a-table-say-which-scheduled-run-reads-it.md),
  #341). A windowed table may now wait for the weekly audit, and the
  pruning snapshots of Shopify orders, customers and discounts, Klaviyo and
  Postscript are found by rule instead of listed by name. No schedule, job
  or table changes for a client. Upgrade step: none.
- Breaking for a `client.yaml` written since the last release: a BigQuery
  table's own `tables.<table>.schedule` no longer accepts `audits` on a
  snapshot table, or `audits.weekly` on a table with `prune_deletes: false`,
  where no such audit schedule exists to time. Upgrade step: remove the
  setting; `analytics-client-config check` names it.
- Table-level schedule routing, Klaviyo `flow_daily` fix, and per-table BigQuery jobs:
  - Added `daily` (windowed tables excluded from sub-daily refreshes and loaded on the daily audit) and `prune_weekly` (automatically routes `Table.prunes` snapshots to the Sunday weekly audit) to `SourceDeclaration` and `Plan`.
  - Moved `shopify_discounts.discount_codes` to the daily audit (`daily=frozenset({"discount_codes"})`), so hourly refreshes load only `discounts` while coverage waits for `discount_codes`.
  - Moved `klaviyo.flow_daily` to an unpartitioned merge snapshot chunked to <=60 days per request (Klaviyo's limit for a daily series; a year of history is 7 requests), so hourly refreshes and 1-day event history backfills spend 0 flow-series requests and stay within Klaviyo's 225/day report limit.
  - Generalized `job_per_table` to windowed sources (carrying each table's `<table>_keys` pruning snapshot and full refresh/daily-audit/weekly-audit schedules) and enabled `job_per_table=True`, `prune_weekly=True`, and per-table `schedule` overrides in `client.yaml` for `bigquery`.
  Upgrade step: clients using `bigquery` now have one job per listed table (`bigquery_<connection>_<table>_load`) instead of `bigquery_<connection>_load`, each with its own refresh, daily audit, and Sunday weekly audit schedule. Each refresh schedule starts stopped, and a table's audit schedules skip until its refresh schedule is on: turn on the new per-table refresh schedules in Dagster after restarting.
- Breaking for code that imports `analytics_client_config`: the settings types
  of single connectors moved out of the package root into the connector's
  module. Import `BigQueryConnection` from `analytics_client_config.sources.bigquery`,
  `SnowflakeConnection` from `.sources.snowflake`, `SheetsConnection` and
  `SheetTab` from `.sources.google_sheets`, `LoopReturns` from
  `.sources.loop_returns` and `ShopifyCustomers` from `.sources.shopify`.
  `weekly_windowed_source` is now `windowed_source(..., weekly_audit=True)`, and a
  `SourceDeclaration`'s `parse` and `schema` take the `Rules` the declaration
  derives from its lane and flags (#343, #344). client.yaml and `contract.json`
  are unchanged. Upgrade step: none.
- Fix: `google_ads` `shopping_product_daily` defaults omitted
  `segments.product_item_id` values (such as unattributed Performance Max rows)
  to `""` instead of failing the load, and raises `days_per_run` to `14`.
  Upgrade step: none.
- Fix: `meta_ads_objects` looks up `ad_creatives` and `ad_videos` by single
  node (`GET /{id}`) instead of Meta's v26+-deprecated `?ids=` query parameter,
  and only skips `code 100, subcode 33` unreadable objects. Previously
  `ad_creatives`, `ad_images`, and `ad_videos` silently loaded zero rows on
  Graph API v27.0. Upgrade step: none.
- Calibrated lanes, lookbacks, and weekly audits from live smoke tests:
  - Enabled `incremental=True` and `rerun_days=3` on `veracore`, promoted
    `roster` to `hourly` (`incremental=True`, `days_per_run=3`), `bigquery` to
    `hourly` (`incremental=True`), and `klaviyo` to `hourly`
    (`incremental=True`, `days_per_run=1`, plus optional `included_metric_ids`
    allowlist in `klaviyo.json`).
  - Moved full-history pruning snapshots (`shopify_orders.order_ids`,
    `shopify_customers.customer_ids`, `shopify_discounts.discount_ids`, and
    `meta_ads_objects` `*_ids`) to Sunday `weekly_audit_schedule`.
  - Tuned `shopify_orders` (`days_per_run=1`), `loop_returns`
    (`days_per_run=2`), `meta_ads_hourly` (`days_per_run=7`),
    `meta_ads_breakdowns` (`rerun_days=3` + 7d `weekly_rereads`), and
    `impact_radius` (30d `weekly_rereads`).
  A client that schedules `shopify_orders`, `shopify_customers`,
  `shopify_discounts`, `meta_ads_objects`, `meta_ads_breakdowns` or
  `impact_radius` gets a new `<source>_weekly_audit_schedule`, which turns
  on with the source (next entry). Upgrade step: none.
- A source's daily and weekly audit schedules turn on with it. Each starts
  running and runs only while the source's refresh schedule is on; while the
  refresh is off its ticks skip, saying so
  ([ADR 0088](docs/adrs/0088-turn-audit-schedules-on-with-their-refresh.md)).
  Turning on `<source>_refresh_schedule` is now the one step, and an audit
  schedule a release adds to a running source runs at its next tick. Dagster
  shows an audit schedule as running while its source is off, so a tool reads
  whether a source is on from the schedule whose `analytics/schedule-role` is
  `refresh`. Upgrade step: none, unless someone stopped an audit schedule by
  hand: it stays stopped until started in Dagster.

## 5.5.0

- A source's `schedule.refresh` takes a new cadence, `every_30_minutes`, on
  every source whose lane allows `every_5_minutes` or `every_15_minutes`.
  `contract.json` lists it under `client_yaml.cadences`, and schedules name
  it in their `analytics/cadences` tag, so a tool that keeps its own list of
  cadences needs the new one. Upgrade step: none.
- VeraCore can refresh as often as every 5 minutes; its lane moves from
  `daily` to `sub_hourly`. A refresh faster than daily reads today's
  warehouse orders, packages and cancellations, and a new
  `veracore_<connection>_daily_audit_schedule` reads offers and stock once a
  day, at `schedule.audits.daily.at` when set. A daily or weekly refresh is
  unchanged. Upgrade step: none.
- Fix: a Roster delete event without `createdAt` fails the window. The feed
  is paged by that time, and a full page with such a row was counted as a
  short one, so the read ended there and the window's older deletes were
  never loaded. Upgrade step: none.

## 5.4.0

- `lake_move` and `lake_rollback` describe their `confirm` run setting, as
  every other startable job does, so a tool that builds a run form from
  Dagster's API can say what the checkbox confirms. Upgrade step: none.
- Fix: loads into a DuckLake warehouse write one table at a time
  (`LOAD__WORKERS=1`, as local loads already do). Each of dlt's 20 parallel
  write jobs attached the lake on its own connection and held the catalog in
  memory, some 200 MB each on a lake with a few months of hourly loads, so a
  large Shopify orders window ran out of the run's 2 GB. The write step of a
  load may take a little longer. Upgrade step: none.
- A Rivo record without `attributes` fails the read again. Since 5.3.0 it
  loaded as a row of nulls under its id, which a merge put over the row
  already loaded. Upgrade step: none.

## 5.3.0

- Fix: the eight Shopify report sources (`shopify_sessions`,
  `shopify_landing_pages`, `shopify_costs`, `shopify_inventory_history`,
  `shopify_gift_cards`, `shopify_store_credit_summaries`,
  `shopify_store_credit_transactions`, `shopify_subscriptions`) publish
  coverage only to the end of the last shop day that had finished when it
  was read. A client whose reporting time zone differs from the shop's no
  longer sees a partly read shop day as complete. Upgrade step: none.
- Fix: an Impact Radius action without its `Id` fails the load in place of
  reaching the merge with a null key, and the `actions` table's columns are
  frozen like every other source's. Upgrade step: none.
- DuckLake clients can prepare a verified disk-to-bucket move from Dipper and
  return to disk after new bucket writes. [Cutover and rollback](docs/lake-move.md)
- A DuckLake file copied back to disk by a rollback is as readable as one the
  writer created, not private to the ingestion user, so a reader outside the
  stack can still read the lake volume. Upgrade step: none.

- A `dbt_build` that the after-loads sensor starts rebuilds only the tables
  downstream of a raw dataset with a new dlt load, and those whose definition
  changed. It leaves the other tables in place and counts them in the new
  `kept_tables` output metadata. The first such build of each day in the
  reporting time zone, and every build started by hand, by Dipper, with a
  `ref` or after a history trim, still builds every table. A table that reads
  raw data without `source()` is no longer rebuilt after each load. Upgrade
  step: none. See [ADR 0086](docs/adrs/0086-build-only-the-tables-a-load-affects.md).
- DuckLake operators can schedule verified catalog and data backups from disk
  or object storage, monitor their age, and restore a generation into an
  isolated database and data root. [Configuration and restore drill](docs/lake-backup.md)

- DuckLake can store its Parquet files under a dedicated S3-compatible bucket
  prefix. Set `DUCKLAKE_DATA_PATH` and mount the writer settings file. The
  default remains the local lake volume. See [ADR 0084](docs/adrs/0084-store-ducklake-data-in-a-bucket.md).

## 5.2.0

- History trim publishes each source’s reporting consequences and reports calendar mismatches with the stable failure field `refusal_kind: time_zone_mismatch`. Upgrade step: none.

## 5.1.0

- A push to main no longer makes a numbered release. Once the checks its
  change needs pass, it moves the `nightly` tag and the "Pipelines nightly"
  GitHub prerelease, and a client can pin `TOOLKIT_VERSION=nightly` after
  `./scripts/platform local release nightly`. A stable release runs each
  night, or when the `check` workflow is started by hand on main, after every
  check passes in side-by-side jobs (ADR 0083). Upgrade step: none.

## 5.0.0

- GA4 has staging. Each report (`traffic_acquisition`, `landing_pages`,
  `ecommerce_items`, `events`, `devices_geo`) and `report_evidence` has a
  `stg_ga4__` model of the same name, keyed by `report_date` and the
  report's dimensions. Revenue is `purchase_revenue_amount` or
  `item_revenue_amount`, in the currency `stg_ga4__report_evidence`
  records for the day. `stg_ga4__report_evidence.time_zone` warns in every
  build when the property's zone differs from `reporting_time_zone`.
  `contract.json` lists the models under `staging.by_source.ga4`. Upgrade
  step: none; a client with `ga4` in `client.yaml` builds them in its next
  `dbt_build`.

- Breaking: `contract.json` lists the sources `source_history_trim` trims,
  `drop_jobs.jobs.source_history_trim.sources`, as a list of names in place
  of a map from each source to its exclusive-resource tag (#251). Every job
  that writes a source's data holds the source's
  `analytics/exclusive-resource` tag the same way (ADR 0061): a run of
  `source_history_trim`, `source_table_drop` or `raw_upgrade` started
  without it takes it, then refuses while a run of the source is queued or
  running, so no load can start between its check and its write. A run
  started with the tag refuses only a run that is starting, running or
  canceling. A history trim no longer fails for want of the tag,
  `source_table_drop` drops tables of different connections at once, and
  `raw_upgrade` starts by hand with just the source. Upgrade step: a caller
  reads the list and stops setting the tag on history-trim runs; Dipper
  changes before it upgrades.

- Docker removes each Dagster run container when it exits, so stopped run
  containers no longer pile up on the host (#193). A run's status and logs
  stay in Postgres and the `artifacts` volume. Upgrade step: remove the run
  containers earlier releases left with
  `docker container prune --filter label=analytics/project=<project>`.

- `dbt_check` and `analytics-check-client` check what each model reads in
  its compiled SQL, after the build, in place of a pattern scan of the
  uncompiled SQL (#276). A read through a macro, a second relation in a
  FROM list, or a relation in parentheses now fails unless `ref()` or
  `source()` declares it, and SQL that sqlglot cannot parse fails too.
  `dbt_check` reports these under the `rules` step, with the rule
  `compiled_reads`. Upgrade step: none, unless a client model reads a
  relation that `ref()` or `source()` does not declare; change it to use
  them.

- Every push to main with entries here becomes a release once the full
  check and the upgrade rehearsal pass: CI raises `VERSION`, tags the
  release `v<version>` and publishes it on GitHub with its notes. A release
  of "Fix:" entries only raises the last number (ADR 0082). Build a
  version's images with `./scripts/platform local release v<version>`.
  Upgrade step: none.

- Meta Ads objects records each id listing's start in a new raw table,
  `raw_meta_ads_objects.listings`, even when the listing finds nothing.
  Staging compares objects against it, so an account whose every campaign,
  ad set or ad is gone marks them all `DELETED`; before, an empty listing
  marked none (#272). Upgrade step: none; builds leave out the three Meta
  object staging models until the next `meta_ads_objects` load writes the
  table.

- Shopify's report models (sessions, landing pages, costs, gift cards, store
  credit, subscriptions and inventory history) warn in every build when a
  shop's time zone differs from the client's `reporting_time_zone`, since
  their days and `order_date` then fall on different dates. The test is
  `matches_reporting_time_zone`. Upgrade step: none.

- A Google Sheets tab without a `schedule` of its own tags its refresh
  schedule's `analytics/cadence-setting` and `analytics/time-setting` with
  its connection's setting, `sources.google_sheets.<connection>.schedule`,
  the one that times it (ADR 0081). A tool that changes a tab's cadence
  edits that setting, unless the tab sets its own. Upgrade step: none.

- `raw_look` runs on the local target. It opens the DuckDB file of the
  source that loads the dataset, read-only, and fails while a load writes
  that file (ADR 0055). Upgrade step: none.

- Every run has a limit: the Dagster instance stops a run without its own
  `dagster/max_runtime` after 6 hours, and `dbt_build` stops after 4. Lake
  maintenance deletes a DuckLake file only once it is older than the longest
  limit plus an hour, 25 hours today, and deletes nothing when run monitoring
  is off (ADR 0078). Upgrade step: none; the images carry the instance file.

## 4.0.0

- `dbt_docs` documents the project `dbt_build` builds, the latest commit of
  a mounted client repository when `ANALYTICS_CLIENT_REPO` is set, instead
  of the image's copy. It runs dbt through the shared runner, so a failed
  run names dbt's error and keeps dbt's log, and a failed release run
  retries up to twice instead of leaving the site stale until the next
  image. Upgrade step: none.

- Breaking: `stg_shopify_customers__company_contacts` keys on contact and
  company location, the grain ingestion loads, and drops
  `company_contact_position`, which read dlt's list index, so a pair read
  twice now fails its key test. Shopify sessions and landing pages test
  their grain with `unique_combination`, which counts NULL groups as equal,
  so a doubled day fails the build. VeraCore packages record why they have
  no key instead of keying on dlt's row ID. The order time zone test that
  compared the model's expression with itself is gone; the unit test covers
  the conversion. Upgrade step: a client model that reads
  `company_contact_position` stops reading it.

- Breaking: the Loop Returns dbt source is named `loop_returns`, after its
  source, as every other toolkit source is; it was `loop_return_headers`.
  The model checks now fail a staging model that reads another source's raw
  tables. They decide a model's layer one way, by its folder under
  `models/`: a model under another top folder, such as `src/marts/`, used to
  pass the layer checks as a mart and skip the mart column checks, and now
  fails as outside every layer. Upgrade steps: a client model that calls
  `source('loop_return_headers', 'returns')` calls
  `source('loop_returns', 'returns')`, or better, `ref`s
  `stg_loop_returns__headers`; a client staging model that reads another
  source's raw tables reads its own, or moves to intermediate; and a client
  model outside `models/<layer>/` moves under one.

- Each load of `discount_ids` now deletes from raw `discounts`, and its
  nested tables, the discounts Shopify no longer has, as customers and
  orders already did. Staging used to filter every discount model against
  the snapshot, so a discount loaded after the last snapshot was missing from
  staging until the snapshot loaded again. A deleted discount's codes stay in
  raw `discount_codes`, and staging leaves them out; staging keeps the codes
  of a discount in raw `discounts` or the snapshot. Upgrade step: none; the
  next load of `discount_ids` removes deleted discounts from raw.

- VeraCore, Roster and TikTok Ads staging read a raw text time with an
  offset, such as `2026-01-02T05:00:00-05:00`, as that instant in UTC. Both
  warehouses used to drop the offset and stage the wall-clock time. Text
  without an offset is still read as UTC. Upgrade step: none.

- A key or correctness test that sets `where`, `fail_calc` or `error_if`
  away from dbt's defaults, or `limit` to 0, no longer counts as blocking,
  since it could pass whatever its model holds. The model check names the
  test and the setting. Upgrade step: a client model whose key relies on
  such a test gets a plain one beside it.

- VeraCore staging builds on Snowflake. Reading each connection's rows
  quoted the raw column names in lower case, which Snowflake's upper-case
  raw columns do not match, so every VeraCore model failed there. Upgrade
  step: none.

- `dbt_check_drop` now refuses while a `dbt_check` whose name differs only
  in its underscores, such as `orders_` for `orders`, is queued or running.
  Both build into the same scratch namespace, and the drop used to compare
  the names as given. Upgrade step: none.

- Breaking: on the local stack, a dbt source's raw file now follows from
  its database: a source that reads `raw_<name>` reads
  `<name>/local/<name>.duckdb` under `DBT_RAW_ROOT`, the file its loader
  writes. `meta.raw_file` is no longer read, and the toolkit's 29 staging
  sources no longer state it. Upgrade step: in the client project, a source
  that reads another database on the local stack names it `raw_<name>`, after
  the source or pipe that loads it, and drops its `meta.raw_file`.

- A history load that ends while the build sensor is between reading history
  loads and reading runs now asks for its build on the next tick. The
  sensor's cursor used to move past its end when a later run succeeded in
  that moment, and no build followed. Upgrade step: none.

- Breaking: each source's dlt pipeline is now named for the source, such as
  `shopify_orders` or `google_sheets_c`, in its state folder. Names used to
  hash in the environment, destination, dataset and an account, which no
  source's state needed, and a rename left the old folder and its pending
  packages unseen. Client pipes keep their hashed names, since their cursors
  do need them. Upgrade step: before upgrading, let every source's running
  load finish, and drop any table you mean to drop with `source_table_drop`;
  after it, that job refuses a table no load has written since, naming it.
  The old pipeline folders are not read again and can be deleted.

- `shopify_products` reads a catalog of more than 25,000 products or
  collections. Each listing starts a new search after the last ID read
  before Shopify's paging limit, as orders, customers and discounts already
  did. Inventory items and levels still page by cursor alone. Upgrade step:
  none.

- A weekly refresh schedule's description now says it reads the last 7
  days, as its runs do. It used to name `rerun_days`, which a weekly refresh
  raises to a week. Upgrade step: none.

- A pipe check now refuses a draft pipe named like a connector, such as
  `shopify`, or like a connection, such as `google_sheets_catalog`, as
  `client.yaml` already refused listing one. It used to check only toolkit
  source names, so such a check wrote into that connection's database file
  and state folder. Upgrade step: rename such a draft before checking it.

- `client.yaml` now refuses two Google Sheets tabs whose
  `<connection>_<table>` is one name, such as tab `d_products` of connection
  `c` and tab `products` of `c_d`, naming both. They used to parse and then
  share one job name, which stopped the whole ingestion code location from
  loading. Upgrade step: rename one of such a pair.

- A Google Sheets tab that was deleted, or a spreadsheet no longer shared,
  now fails only the jobs of the tabs it holds. It used to fail every tab's
  job in the connection, and each tab's run listed every spreadsheet of its
  connection; a run now lists only its own tab's spreadsheet. Upgrade step:
  none.

- GA4, Google Ads, TikTok Ads, Northbeam and Search Console now claim
  coverage only to the end of the last day their API has finished. They
  claimed a window's end, so Search Console with a reporting zone east of
  Pacific claimed a Pacific day hours before it ended, and every one claimed
  today's partial numbers. Upgrade step: none.

- A push to `main` whose range also touches tooling now runs the changed
  dbt tests. It used to run none whenever one path in the range selected
  every dbt test. Upgrade step: none.

- Schedules no longer leave a hole when a machine was off for longer than a
  week. A refresh tick that finds a day never read after a table's first
  loaded day, however old, reads from there, or from the day before when
  its last read stopped before that day ended. When that is too many days
  for one run (`days_per_run` besides the first, or `rerun_days` when more
  on a daily or weekly refresh), the tick starts two: the windowed tables
  from there, and its usual run of today. A gap fills oldest first over
  several ticks while today stays current and coverage moves on. A recent
  day read only in part, as a failed run leaves it, is read before an older
  gap, so it is not left behind. The daily audit keeps to its look-back and
  leaves an older gap to the refresh. A plain run starts at that day too, or
  refuses naming it. Upgrade step: none.

- Shopify order loads no longer fail on shops without Plus rate limits
  when a window is read by several threads. The client now reserves each
  query's cost from a shared model of Shopify's bucket before sending it,
  where its threads used to wake together, be throttled and run out of
  retries. Upgrade step: none.

- A pipe's secrets are now hidden in a response its Python reads with
  `binary=True`, and where a URL or form encodes them, as in a failed
  request's address. Both used to pass a secret through to rows, sample
  rows or failure metadata. Upgrade step: none.

- A source load whose step fails after its retries is no longer relaunched
  as a whole run, which read the same window three more times, and a step
  failure marked not retryable (a pending migration, a stop at the maximum
  runtime) now ends the run. Upgrade step: none.

- A BigQuery or Snowflake table windowed on a `DATE` column now reads every
  day its window touches in the reporting time zone. It used to read days
  by their UTC midnight, so a client west of UTC never reread yesterday and
  lost rows written late in a day. Upgrade step: none; backfill such a
  table's recent days once to load what was missed.

- `source_history_trim` no longer needs a `dipper/started-by` tag, and an
  apply no longer compares it with the preview's. It still needs the
  source's `analytics/exclusive-resource` tag. Upgrade step: none.

- A BigQuery or Snowflake table whose `client.yaml` names mixed-case key or
  window columns (such as `orderId`) now prunes deleted rows. Prune asked for
  the names as written while dlt loads them in snake case, so it failed or
  skipped the table. Upgrade step: none.

- A Roster `delete_events` window that holds more than 50 deletes stamped at
  one millisecond now fails with an error naming the time. It used to end the
  read there, leaving the rest of the window's deletes unloaded. Upgrade
  step: none.

- A Shopify `order_ids` load now fails when Shopify lists more than one page
  of orders but names no newest one, where it used to end the snapshot after
  the first page and prune every later order from `orders`. Upgrade step:
  none.

- A DuckLake client now keeps 7 days of lake history. The new job
  `lake_maintenance` runs nightly from the start on
  `lake_maintenance_schedule`: it expires older snapshots, then deletes the
  files only they read and files no snapshot lists, once a day old. It never
  runs beside a dbt build. `client.yaml` may set `ducklake.time_travel_days`
  (a whole number, at least 1) for a longer or shorter window; only a
  `warehouse: ducklake` client may set it (ADR 0078). The first run on a
  lake that was never maintained can take many minutes. Upgrade step: none;
  set `ducklake.time_travel_days` before the first night to keep more than
  7 days.

- Local checks yield to a machine's real work. `check` and `verify` run at
  low CPU and IO priority, wait up to ten minutes
  (`HEAVY_CHECKS_YIELD_SECONDS`) while any stack on the machine runs Dagster
  runs or one-off load or dbt containers, and then run their lanes one at a
  time while that work continues. `HEAVY_CHECKS_FULL_SPEED=1` restores full
  speed; `HEAVY_CHECKS_CPUS` caps each check container's CPUs. A change to
  client-config's source, tests or docs no longer rebuilds every image's
  third-party dependencies. On Linux, a queued check no longer holds the
  queue for 30 minutes after it ends when no terminal is attached, and what
  it leaves behind is stopped. Upgrade step: none.

- dbt runs parse the project once instead of two or three times. With
  `ANALYTICS_DBT_STATE_PATH` set, which Compose now sets, `dbt_build` keeps its
  last successful build; a later build after loads on DuckDB or DuckLake leaves
  unchanged views in place instead of re-creating them, and reports how many in
  `kept_views`. `dbt_check` builds only what its draft changes and what depends
  on it, reads the rest from the environment's namespace, and names it in the
  new `deferred_to` metadata; a check's scratch namespace no longer holds every
  model ([ADR 0079](docs/adrs/0079-build-only-what-changed-since-the-last-build.md)).
  Upgrade step: none; the first build after the upgrade builds everything.

- Raw upgrades now leave a former pipe’s data in place when a connection reuses
  its name. If two enabled sources claim the same legacy schema or local file,
  neither moves it. Existing unambiguous connection renames keep their fingerprints.
  Upgrade step: none.

- After a raw schema rename, a removed table can be dropped without reloading
  it first. A snapshot also removes stale rows from a migrated table on its
  first load. `source_table_drop` now refuses an existing table if dlt cannot
  confirm it loaded that table. Upgrade step: none.

- Only successful raw load jobs trigger an automatic dbt build. Diagnostic
  jobs and source or table deletions no longer trigger one. No configuration
  changes are needed.

## 3.4.0

- `shopify_orders` now splits `order_ids` snapshots into up to 64 `created_at`
  work units scheduled newest-first across a 16-worker pool (up from 12 slices)
  so skewed recent order volume stays parallel instead of stalling on a single
  straggler slice. Upgrade step: none.

## 3.3.0

- `shopify_orders` now parallelizes `order_ids` snapshots across up to twelve
  `created_at` sub-windows, lowers the `orders` parallel-slice threshold from
  two hours to fifteen minutes so hourly refreshes run concurrently, and raises
  the Shopify Plus proactive pacing reserve to 5,000 points to prevent throttle
  retries during high-concurrency loads. Upgrade step: none.

## 3.2.0

- Shopify sources now use pooled keep-alive HTTPS connections with gzip
  compression and proactive rate-limit pacing when Shopify's available query
  points run low. `shopify_orders` batches fulfillment, metafield, and
  attribution reads 50 orders per request (up from 10), verifies up to five
  fulfillments inline via `fulfillmentsCount` without extra round-trips,
  rebalances inline agreement/sales page sizes, and lists wide update windows
  across up to eight parallel sub-windows with a twelve-worker completion pool.
  Upgrade step: none.

## 3.1.0

- Sub-daily refreshes on windowed sources now run narrow today-only updates
  (plus automatic missed-day recovery and `READ_FROM` incremental cursors for
  `loop_returns` and `impact_radius`), paired with a queuing
  `<prefix>_daily_audit_schedule` that reloads daily snapshots and rereads the
  lookback window once a day
  ([ADR 0077](docs/adrs/0077-pair-source-refreshes-with-described-audit-schedules.md),
  paired with Dipper commit `9c19035e`).
  Every schedule now carries `analytics/schedule-role` and a nonblank operator
  description, `<prefix>_weekly_schedule` is renamed to
  `<prefix>_weekly_audit_schedule` (also carrying `analytics/time-setting`), and
  `client.yaml` accepts optional `schedule.audits.daily.at` and
  `schedule.audits.weekly.at` overrides. Upgrade step: after upgrading, enable
  the new `<prefix>_daily_audit_schedule` schedules on sub-daily windowed
  sources and the renamed `<prefix>_weekly_audit_schedule` schedules where
  active (replacing `*_weekly_schedule`).
- `meta_ads_objects`, `meta_ads_insights`, `meta_ads_hourly`,
  `shopify_customers`, `shopify_discounts`, `gorgias`, `google_ads`, and
  `tiktok_ads` now allow `hourly` schedules in `client.yaml` (keeping
  `meta_ads_breakdowns` at `daily`), and `meta_ads_objects`,
  `shopify_customers`, `shopify_discounts`, and `gorgias` enable incremental
  `READ_FROM` cursors when scheduled `hourly`. Upgrade step: none.

## 3.0.0

- Breaking: The `development` target now requires `CLIENT_REPO_HOST_DIR`
  (`deploy/compose/development.yaml`), instead of falling back to
  `no-client-repo` with an empty `ANALYTICS_CLIENT_REPO`. `local` still allows
  it to be unset. Upgrade step: set `CLIENT_REPO_HOST_DIR` in the development
  env file (or pass it in the shell) to the absolute host path of the client's
  Git repository.

## 2.2.0

- Meta Ads insights, breakdowns and hourly loads read 500 rows a page, up
  from 100, and `meta_ads_breakdowns` reads its three tables side by side.
  Meta takes as long to answer a small page as a big one, so a day of
  breakdowns that took about 12 minutes now takes about one. Upgrade step:
  none.
- A major version now means a change of shape: a release removes, renames
  or retypes something `contract.json` lists, or makes an optional setting
  required. A changed tuning value, such as `days_per_run`, is a minor
  version
  ([ADR 0076](docs/adrs/0076-reserve-major-versions-for-shape-changes.md)).
  Upgrade step: none.

## 2.1.2

- A Loop Returns history load now runs four days per run, down from seven,
  so each read of Loop's slow list endpoint is shorter. A `loop_returns_load`
  run started without days now refuses when the load is more than four days
  behind, down from seven. Upgrade step: none.
- `scripts/platform <local|ci> upgrade` rehearses an upgrade from the last
  release: it loads data on that release's images, restarts the same volumes
  on the checkout's, and fails unless every row and value survives and loads
  and builds work. CI runs it on `main` each night, and `ci verify` runs it
  for a change to the upgrade code. A raw schema renamed without a declared
  migration now also fails the ingestion check
  (`tests/fixtures/raw_schema_names.json`)
  ([ADR 0075](docs/adrs/0075-rehearse-raw-upgrades.md)). Upgrade step: a
  source 2.0.0 renamed, loaded on both 1.x and 2.0.0, has tables under a
  legacy raw schema and its current one, and `raw_upgrade` refuses it. No
  job settles that yet. `source_drop` refuses when turning the source off
  disables staging a client model reads. Otherwise, on a shared warehouse,
  by hand: back up both copies; drop the source's current raw schema and
  dlt's `<raw schema>_staging` beside it, after confirming each holds only
  this source's rows; start `raw_upgrade` for the source with its
  `analytics/exclusive-resource` tag; then load again the days loaded on
  2.0.0. The legacy copy is kept. A reload cannot bring back rows the
  upstream no longer keeps, and coverage claims those days until it
  finishes.
- `source_drop` no longer forgets the loads of another source whose name
  differs only where this one has an underscore. Upgrade step: none.

## 2.1.1

- `raw_upgrade` refuses a run that `raw_upgrade_after_release` asked for
  before what the source declares changed, such as a run queued before a
  `client.yaml` edit turned a rename off. Before, that run could succeed
  without migrating and be recorded as if it had. Upgrade step: none.

## 2.1.0

- Checks are lighter on a developer machine. `scripts/platform local check`
  now checks only what the checkout changes compared with `main`, and
  `ci check` and `ci verify` need `--base` outside CI: every package with every
  dbt test runs only in CI. `check` and `verify` wait in a machine-wide queue
  shared with Dipper (`scripts/queue.sh`), and the test workers follow Docker's
  CPU count.
- Breaking raw schema migrations now run automatically after an upgrade
  ([ADR 0073](docs/adrs/0073-migrate-breaking-raw-schema-changes-after-an-upgrade.md)):
  `analytics_client_config.migrations` declares legacy raw schema renames
  (`0001_unify_raw_schema_names`, unifying `<source>_raw`,
  `loop_return_headers_raw`, and unambiguous `raw_<connection>` into
  `raw_<source>` / `raw_<source>_<connection>`), ingestion's
  `raw_upgrade_after_release` sensor (30s, running by default) runs
  `raw_upgrade` with each source's `analytics/exclusive-resource` tag
  and an append-only `pipelines.raw_migrations` ledger (SQL copy-and-swap on
  DuckDB/DuckLake preserving column types, defaults, and `NOT NULL`/table
  constraints while rejecting unsupported objects such as views, sequences,
  functions, types, indexes, and foreign keys; local DuckDB file migration
  verified by SHA-256 receipts in `pipelines.raw_migration_files`; and
  `ALTER SCHEMA ... RENAME TO ...` on Snowflake), and loads,
  `dbt_build`, and `dbt_check` all fail fast until pending
  migrations finish (including on local canonical connection DuckDB files not
  referenced by dbt sources, and on pending legacy load packages read from
  `DBT_RAW_ROOT` locally or payload-free `ANALYTICS_MIGRATION_STATUS_FILE` on
  remote stacks). Legacy state with pending dlt load packages is
  refused before migrating, local legacy DuckDB files are checkpointed before
  copying and verified by receipt before cleanup, interrupted cutovers finalize
  their ledger receipts on retry, and connections whose name matches a toolkit
  source, an enabled client pipe, another enabled connection, or another
  enabled connection's canonical target name are skipped automatically and
  still require manual migration. Upgrade step: none beyond ensuring no pending
  dlt load packages remain in legacy state folders before restarting the stack;
  if a legacy schema and target schema already coexist independently, reconcile
  them before running `raw_upgrade`.
- One job and one sensor now bring a source's raw data up to a
  release ([ADR 0074](docs/adrs/0074-run-every-after-upgrade-step-in-one-job.md)).
  `raw_upgrade`, started by `raw_upgrade_after_release`, migrates the source's
  legacy raw schemas and then adds its declared columns, in one run. It
  replaces `raw_columns_add` and `raw_columns_after_upgrade`, which are gone
  with no alias. Upgrade step: none. The new sensor ships running and asks for
  one `raw_upgrade` run per source on the first start, which changes nothing
  on a stack that is already up to date. Anything that started
  `raw_columns_add` by name must start `raw_upgrade` instead.
- `dbt_check` now fails fast on unmigrated legacy raw schemas or pending
  legacy load packages and skips toolkit staging whose raw tables have not
  loaded yet—matching `dbt_build`—logging one warning and reporting
  `skipped_raw_tables` and `skipped_models` in its step metadata, while
  rejecting any client model or test that depends on skipped staging before
  building (even if stale relations remain in the scratch namespace), failing on
  missing client sources, and failing when exclusions leave zero models or
  tests to run.
- Documented setting `CLIENT_REPO_HOST_DIR` in
  `deploy/compose/.env.development.example` so `dbt_rules`, `dbt_check`,
  ref-pinned `dbt_build`, and client pipes can read commits from the client
  repository.
- Dropping a source removes only the staging models listed for it in the
  toolkit contract. On local DuckDB, it now removes them from `local_staging`
  in dbt's database too. Before deleting anything, the job checks the current
  project's aliases and each existing view's toolkit ID. A table or an unmarked
  view, including one from a previous release, stops the whole drop. Review
  those objects rather than marking them by name. Upgrade both code locations
  together; new toolkit staging builds mark their own views. Leave
  `persist_docs.relation` off for toolkit staging views so their comments
  remain available for ownership.

## 2.0.0

- Breaking: The monolithic `meta_ads` source is split into four independent
  sources under the shared `meta_ads` connector and `meta-ads` API budget:
  `meta_ads_objects` (`rerun_days=2`, `days_per_run=14`), `meta_ads_insights`
  (`rerun_days=7`, `days_per_run=7`), `meta_ads_breakdowns` (`rerun_days=7`,
  `days_per_run=2`), and `meta_ads_hourly` (`rerun_days=2`, `days_per_run=2`).
  The `meta_ads` source, `meta_ads_load` job, `sources.meta_ads` configuration
  block, and all 18 `stg_meta_ads__*` staging models are removed and replaced
  by `stg_meta_ads_objects__*`, `stg_meta_ads_insights__*`,
  `stg_meta_ads_breakdowns__*`, and `stg_meta_ads_hourly__ad_insights_by_hour`.
  Upgrade steps:
  - Stop active `meta_ads_load` runs and finish any pending loads before
    removing `raw_meta_ads`. Meta's API excludes `DELETED` campaigns, ad sets,
    and ads from both object reads and insight, breakdown, and hourly replay
    (`ad.effective_status IN AD_STATUSES`), cannot recover superseded
    `ad_creatives`, `ad_images`, or `ad_videos` once an ad changes its
    `creative_id` (even after recent creative edits), rejects or clips hourly
    data older than 390 days (`HOURLY_RETENTION`), and retains roughly 37 months
    of daily insights and breakdowns. Before dropping `raw_meta_ads`, copy
    **all** existing tables across **all four** replacement datasets — not only
    old insight partitions, since even recent insights, breakdowns, and hourly
    rows for deleted ads will not be replayed — including every table's nested
    action tables and `_dlt_*` columns so nested action links remain intact,
    or verify every previously retained key (objects, creatives, media, and
    insight/action rows for deleted ads and older dates) exists in the
    replacement datasets before dropping `raw_meta_ads` (on local DuckDB, copy
    from `<state_root>/meta_ads/local/meta_ads.duckdb` into each
    `<state_root>/<source>/local/<source>.duckdb`):
    - `raw_meta_ads_objects`: `ad_accounts`, `campaigns`, `ad_sets`, `ads`,
      `campaign_ids`, `ad_set_ids`, `ad_ids`, `ad_creatives`, `ad_images`,
      `ad_videos`
    - `raw_meta_ads_insights`: `ad_insights`, `ad_insights__actions`,
      `ad_insights__action_values`, `ad_insights__cost_per_action_type`
    - `raw_meta_ads_breakdowns`: `ad_insights_age_gender`,
      `ad_insights_placement`, `ad_insights_device`, and their `__actions` and
      `__action_values` tables
    - `raw_meta_ads_hourly`: `ad_insights_hourly`
    Only brand-new setups — or clients explicitly willing to discard deleted
    ads' recent and historical insight/action rows, deleted objects, superseded
    creatives and media, and out-of-retention insight rows — may skip copying.
  - Replace `sources.meta_ads` in `client.yaml` with the desired
    `meta_ads_objects`, `meta_ads_insights`, `meta_ads_breakdowns`, and
    `meta_ads_hourly` blocks carrying `history_start` and `schedule`. Because
    Dagster aligns `history_start` at midnight in `reporting_time_zone`, pick
    an earlier `history_start` for `meta_ads_objects` if the ad account's
    time zone is ahead of `reporting_time_zone` (e.g. a Tokyo ad account with
    Los Angeles reporting zone), and early enough to cover when referenced
    campaigns, ad sets, and ads were last updated (or retain older objects
    copied from `raw_meta_ads`). Set `meta_ads_hourly.history_start` to a
    `reporting_time_zone` date whose midnight falls at or after the
    ad-account-zone cutoff midnight (390 account-calendar days back,
    `HOURLY_RETENTION`) — `meta_ads_hourly` checks the first account day each
    window touches and refuses earlier dates (e.g. with `America/New_York`
    reporting and an `America/Los_Angeles` account, start one day after the LA
    cutoff date because NY midnight falls at 21:00 on the prior LA day) — and
    keep `meta_ads_insights` / `meta_ads_breakdowns` within Meta's ~37-month
    replay window (if migrating >390-day hourly or >37-month daily history,
    copy those tables first and set `history_start` inside the allowed replay
    window; copied older rows stay intact in raw while Dagster covers
    `history_start` forward per ADR 0041). `meta_ads.json` is unchanged and
    shared by all four sources. Update any client dbt models referencing
    `stg_meta_ads__*` to the new `stg_meta_ads_<source>__*` model names.
  - On the new toolkit release, populate Dagster partitions and coverage for
    each enabled Meta Ads source (ADR 0041): `pipelines.coverage` publishes a
    source's coverage claim once every **prior** partition from
    `history_start` through the day before the final loaded day is completely
    read in Dagster (`gap_free()`) and the final partition is materialized, and
    for `meta_ads_objects` only once all four snapshot assets (`ad_accounts`,
    `campaign_ids`, `ad_set_ids`, `ad_ids`) have materialized (`held_back()`).
    During a midday upgrade run, valid coverage can therefore publish before
    today completes once all earlier partitions are complete:
    `meta_ads_insights`, `meta_ads_breakdowns`, and `meta_ads_hourly` cap
    their claim at the end of the last completed ad-account day, whereas
    `meta_ads_objects` caps its claim at `window_end` (held back by its
    snapshots). Run a history load in Dipper from each source's configured
    `history_start` through today so every partition is materialized (windowed
    Meta Ads tables merge on their keys without deleting copied `DELETED`
    objects, deleted ads' insight/action rows, superseded creatives/media,
    >37-month daily rows, or >390-day hourly rows). For `meta_ads_objects`,
    load its four snapshot assets and run a
    `meta_ads_objects` refresh (or run `meta_ads_objects_load` selecting all
    assets) after the backfill, because a snapshot-only run does not publish
    coverage for a mixed source. Verify the new raw datasets,
    `stg_meta_ads_*` staging views, and `pipelines.coverage` rows for every
    enabled `meta_ads_*` source before retiring `raw_meta_ads`.
  - Clean up the retired `meta_ads` source: because `source_drop` resolves
    only active `SOURCE_NAMES`, it rejects `meta_ads` after upgrading to this
    release. Either run `source_drop` with `source: meta_ads` **before**
    bumping the toolkit pin (after copying or backing up any retained history
    and removing `sources.meta_ads` from `client.yaml`; on the local DuckDB
    target, `source_drop` only removes the raw DuckDB file, coverage, and
    `<state_root>/meta_ads/` because `drop_staging()` runs only against a
    shared warehouse, so also drop the retired `stg_meta_ads__*` views in
    dbt's local DuckDB file), or keep `raw_meta_ads` until the new datasets are
    verified and then drop `raw_meta_ads`, the retired `stg_meta_ads__*` views,
    the `meta_ads` rows in `pipelines.coverage_records`, and
    `<state_root>/meta_ads/` directly in the warehouse and local directories.
- Windowed refresh schedules across all sources (`kit.partitioned_schedules`)
  now reread at least seven days before today when `schedule.refresh` is
  `weekly` (`WEEKLY_RERUN_DAYS`) so consecutive weekly runs overlap without
  gaps, and automatically extend back within each source's recovery cap to heal
  missed or incomplete prior partitions before today (while `gap_free()`
  withholds `pipelines.coverage` past unhealed earlier gaps).
- Breaking: Google Sheets connections now register one startable Dagster job
  (`google_sheets_<connection>_<table>_load`) and one refresh schedule
  (`google_sheets_<connection>_<table>_refresh_schedule`) per listed tab instead
  of one combined job per connection. Each tab may set an optional
  `tables.<table>.schedule` in `client.yaml` to override the connection's
  `schedule`; existing `client.yaml` files with only connection-level `schedule`
  continue to work. Upgrade step: switch on the per-tab schedules you want in
  Dagster/Dipper after upgrading.
- Breaking: Named connections now belong to their connector rather than the
  whole client (ADR 0069 / #212). `CONNECTION_CONNECTORS` replaces per-source
  connection ownership, connection settings files are named
  `<connector>_<connection>.json`, two connectors may reuse the same connection
  name, and a connection may share a toolkit source or connector name. Pipes
  collide with `<source>_<connection>` / `<connector>_<connection>` rather than
  bare `<connection>`. Upgrade step: none required for existing connectors
  (`bigquery`, `snowflake`, `veracore`, `google_sheets`) because their
  connector and source names match; remove any workarounds for cross-connector
  connection name collisions if desired.
- Breaking: Every raw dataset and local state folder follows one naming rule
  (ADR 0069 / #211): single sources load `raw_<source>` (state `<source>`) and
  named connections load `raw_<source>_<connection>` (state
  `<source>_<connection>`). The `<SOURCE>_DATASET` and `LOOP_RETURNS_DATASET`
  override variables are removed. Upgrade steps (coordinate with Dipper before
  upgrading):
  - Rename existing Shopify and Loop Returns raw schemas to `raw_<source>`
    (for example `SHOPIFY_ORDERS_RAW` -> `raw_shopify_orders`,
    `LOOP_RETURN_HEADERS_RAW` -> `raw_loop_returns`) and connection schemas to
    `raw_<source>_<connection>` (for example `raw_oms` -> `raw_veracore_oms`),
    or drop and reload them.
  - On local DuckDB targets, finish any pending loads first (because dlt's
    pipeline subdirectory name includes the database path and dataset, so
    unloaded packages from before the move would not be picked up), then move
    each connection's state folder and DuckDB file from
    `<state_root>/<connection>/local/<connection>.duckdb` to
    `<state_root>/<source>_<connection>/local/<source>_<connection>.duckdb`
    — or run a full reload as the recovery path (coverage and progress reset).
  - Remove any `<SOURCE>_DATASET` and `LOOP_RETURNS_DATASET` environment
    variables and update client dbt sources that read named connections to
    `raw_<source>_<connection>`.
- Breaking: GoodDay staging (`stg_goodday__inventory_daily`) and per-connection
  staging are removed from the toolkit (#214). Named connections without shared
  staging (BigQuery, Snowflake, Google Sheets) no longer have toolkit staging
  views; `source_drop` no longer drops per-connection staging views for them.
  Upgrade step: clients that read `stg_goodday__inventory_daily` move the
  GoodDay source and staging model into their own dbt repository.
- Breaking: a Google Sheets connection lists its tabs under `tables`, by
  the name of the table each loads into, as BigQuery and Snowflake
  connections list theirs (ADR 0071). `sheets` is no longer a setting, and
  `client.yaml` is refused while a connection still has it. Upgrade step:
  move each entry of `sources.google_sheets.<name>.sheets` to
  `sources.google_sheets.<name>.tables.<table>`, without its `table`:
  `- {table: stock, spreadsheet_id: <ID>, tab_id: 7}` becomes
  `stock: {spreadsheet_id: <ID>, tab_id: 7}`. Tables already loaded are
  kept.
- Breaking: `source_table_drop` replaces `google_sheets_tab_drop`. It takes
  `table`, written `<source>.<connection>.<table>`, and deletes one table a
  BigQuery, Snowflake or Google Sheets connection no longer lists, with the
  listing of its keys when it was windowed. A key listing loaded by an
  earlier version doesn't say whose keys it lists until its next load, and
  until then is dropped by its own name, `<table>_keys`. It reports `source`, `dataset`,
  `table`, `dropped` (the tables deleted) and `assets`. Upgrade step: a
  caller of `google_sheets_tab_drop` with `tab: <connection>.<table>` starts
  `source_table_drop` with `table: google_sheets.<connection>.<table>`.
- Breaking: Shopify sources now use per-source backfill window sizes
  (`days_per_run` in `contract.json`): 3 days for `shopify_orders` and
  `shopify_inventory_history`, 7 days for `shopify_costs` and
  `shopify_store_credit_transactions`, 14 days for `shopify_sessions` and
  `shopify_landing_pages`, and 30 days for `shopify_gift_cards`,
  `shopify_store_credit_summaries`, and `shopify_subscriptions`. All eight
  ShopifyQL report jobs also carry `analytics/api-budget: shopifyql` so
  Dagster runs them one at a time, and `ShopifyClient` backs off
  exponentially on `THROTTLED` and HTTP 429 responses. Upgrade step:
  consumers that read `contract.json` must honor each job's `days_per_run`
  instead of assuming 7 days; no client configuration or data changes are
  required.

## 1.0.0

The first version a client pins. It replaces the `0.2.0-rc-<commit>` test
builds, which no release command made.

- Breaking: VeraCore and Google Sheets take named connections, as BigQuery
  and Snowflake do (ADR 0067). A client lists each VeraCore system under
  `sources.veracore.<name>` and each group of tabs under
  `sources.google_sheets.<name>`. Each connection has its own settings file,
  dataset `raw_<name>`, job `<source>_<name>_load` and schedule.
  `stg_veracore__*` reads every VeraCore connection and gains a leading
  `connection` column, which every key includes. The old single blocks fail
  when `client.yaml` is parsed, asking for a connection name. Upgrade steps:
  - Move each block under a connection name, such as
    `sources.veracore.oms.history_start`.
  - Rename `veracore.json` to `veracore_<name>.json` and `google_sheets.json`
    to `google_sheets_<name>.json`.
  - Drop `raw_veracore` and `raw_google_sheets`, or reload them as
    `raw_<name>`: the new jobs load only the new datasets.
  - Point client models and sources at `raw_<name>` instead of
    `raw_google_sheets`.
  - Add `connection` to the joins and keys of any client model that reads
    `stg_veracore__*`.
- Breaking: Google Sheets names each tab in
  `sources.google_sheets.<name>.sheets` by `tab_id`, the number after `gid=`
  in the tab's URL, instead of its `tab` title (ADR 0068). A tab renamed in
  Google keeps loading into the same table. A connection's run fails before
  loading any tab when a spreadsheet no longer has a listed tab. Upgrade
  step: replace each tab's `tab` with `tab_id`; `client.yaml` is refused
  while a tab still has `tab`.
- A Google Sheets tab with `daily_snapshots: true` keeps one copy per day
  instead of being replaced, each row stamped with `_snapshot_date`, the day
  the run started in the reporting time zone. A later read on the same day
  replaces that day's copy. Set it before the tab's first load.
- The startable job `google_sheets_tabs` takes a `connection` and a
  `spreadsheet_id` and reports each tab's `tab_id` and title as run
  metadata, read with that connection's key. It reads no cells and loads
  nothing, and it is defined before the connection is listed.
  `contract.json` describes it under `google_sheets_tabs`.
- The startable job `google_sheets_tab_drop` deletes the table one Google
  Sheets tab loaded, named `<connection>.<table>`, once `client.yaml` no
  longer lists the tab (ADR 0068). It refuses a connection `client.yaml`
  doesn't list, a table a tab still loads into, and a connection whose load
  is queued or running. `contract.json` lists it under `drop_jobs`.
- A failed `dbt_build` or `dbt_check` names its error first, then the ID of
  every errored or failed node, then each node's own message, instead of
  only dbt's exit code. No upgrade step.
- `dbt_build` leaves out toolkit staging models whose raw tables have not
  loaded yet, such as those of a source turned on before its first load,
  logs one warning and records `skipped_raw_tables` and `skipped_models`
  output metadata. A client's own model built on a skipped one still fails
  the build. No upgrade step.
- A run of a day-based load with no days, such as one started by hand,
  catches up: it reads from `rerun_days` before the last day every selected
  table loaded through the run's start, as one window. A load that has
  never loaded a day, or is more than seven days behind, refuses before
  reading and asks for a history load. No upgrade step.
- Shopify Orders and the daily sessions, landing pages and inventory
  history reports can drop history before a date without turning the
  source off (ADR 0065). `source_history_trim` previews and applies the
  cutoff after `dbt_history_trim_check` passes the client's committed dbt
  project, and the source block takes `retain_from`, the earliest day a
  confirmed trim kept. Both jobs are in `contract.json`. No upgrade step.
- Shopify Orders history trims no longer call Shopify. Preview and apply
  delete by date in the warehouse, so they take seconds instead of listing
  every retained order. `order_ids` rows for orders that never loaded stay
  until the next load replaces the table. No upgrade step.
- Shopify Orders loads each retail order's location: `retail_location_id`
  and `retail_location_name` on the raw `orders` table and on
  `stg_shopify_orders__orders`, from Shopify's `Order.retailLocation`.
  They are null for online orders and for draft POS orders marked as paid in
  Admin.
- Upgrade step: Shopify Orders now requires the `read_locations` scope. A
  client whose Shopify token lacks it fails its next Orders run before
  reading anything, naming the scope; add it to the app first.
- Orders loaded before the upgrade keep null locations until their days are
  reloaded.
- After an upgrade, the `raw_columns_after_upgrade` sensor starts
  `raw_columns_add` for each enabled source whose declared raw columns
  changed. It adds the missing columns to existing raw tables, nullable, so
  dbt builds work before the source's next load (ADR 0066). No upgrade step:
  the sensor ships running.
- A source that freezes its declared columns, such as Klaviyo or Gorgias, now
  loads a column a release newly declares instead of failing its next load.

## 0.1.0

First toolkit version: the toolkit and its clients are separate.

- Each client keeps one `client.yaml` that turns on sources and sets
  schedules, the reporting time zone, the warehouse and Slack alerts.
- A daily or weekly `schedule` may name its time of day, `at: "HH:MM"` in
  the reporting time zone (ADR 0063). Schedules whose cadence `client.yaml`
  sets carry `analytics/time-setting`, named in `contract.json` under
  `schedule_tags.time_setting`.
- A client's dbt project installs the toolkit's dbt project as the
  `analytics_toolkit` package and adds its own models on top.
- A client's Cube models sit in their own folder beside the toolkit's.
- Client images build on the pinned toolkit images.
- Every source reads its credentials and settings from one folder of JSON
  files, one per system: `shopify.json` (all Shopify sources),
  `loop_returns.json`, `bigquery_<connection>.json`, `google_sheets.json`,
  `impact_radius.json`, `klaviyo.json`, `roster.json`, `fairing.json`,
  `okendo.json`, `postscript.json`, `rivo.json`, `veracore.json`,
  `gorgias.json`, `northbeam.json`, `tiktok_ads.json`, `google_ads.json`,
  `ga4.json`, `google_search_console.json`, `meta_ads.json` and
  `snowflake_<connection>.json`.
- Shopify sessions and landing pages load independently, replacing each complete
  shop-local day, including empty results. Each source supports an optional
  `schedule` and a `YYYY-MM-DD` `history_start` for daily history loads.
- TikTok Ads loads campaigns, ad groups and ads as snapshot tables, and a
  daily ad report as daily partitions from a `YYYY-MM-DD` `history_start`,
  for one advertiser account (ADR 0058). Its assets are
  `raw/tiktok_ads/<table>`; a `schedule` block refreshes today and the 7 days
  before it. Its `schedule` no longer takes a `start`, so no `schedule` in
  `client.yaml` takes one.
- Google Ads loads the account, campaigns, ad groups and ads as snapshot
  tables, and daily reports by campaign, ad, shopping product, keyword and
  country as daily partitions from a `YYYY-MM-DD` `history_start`, for one
  Ads account (ADR 0058). Its assets are `raw/google_ads/<table>`; a
  `schedule` block refreshes today and the 30 days before it.
  `google_ads.json` has no `developer_token`: Google retired them, and the
  service account's Cloud project now sets API access.
- Google Search Console loads one property's daily clicks, impressions, CTR
  and position by country and device, by page, by query and by search
  appearance, replacing each Pacific day it reads, and the property and its
  sitemaps as snapshot tables (ADR 0058). Its assets are
  `raw/google_search_console/<table>`; a `schedule` block refreshes today and
  the 4 days before it. `google_search_console.json` names the property
  (`site_url`) and holds the service account key.
- Meta Ads loads one ad account on the ADR 0058 interface, as
  `raw/meta_ads/<table>` assets: campaigns, ad sets and ads changed in each
  day (Meta's `updated_time`), the creatives, images and videos those ads
  show, and daily ad insights and their breakdowns, as daily partitions from
  a `YYYY-MM-DD` `history_start` in the ad account's time zone. The account
  is a snapshot. A `schedule` block (`refresh` only) rereads the last week.
- `client.yaml` lists BigQuery tables under `sources.bigquery`, as named
  connections, on the ADR 0058 interface. A table with a `window_column`
  and a `primary_key` loads the rows whose column falls in each window,
  merged on the key, as daily partitions from the connection's
  `YYYY-MM-DD` `history_start`, which is now required; a table with
  neither is a snapshot, read in full and replaced by each read, or kept
  beside earlier reads with `keep_history: true`. The
  `mode` setting, its `snapshot` captures and evidence tables, `scd2` and
  `change_timestamp` are gone, and `schedule` takes only `refresh`. Its
  assets are `raw/bigquery/<connection>/<table>`; the job is still
  `bigquery_<connection>_load`. GoodDay inventory is the connection
  `goodday`, with `inventory_by_item: {keep_history: true}`;
  `stg_goodday__inventory_daily`, each reporting day's last read, replaces
  `stg_goodday__inventory_items` and `stg_goodday__inventory_captures`. Delete an existing GoodDay raw
  file or schema before its first load.
- `client.yaml` lists Snowflake tables under `sources.snowflake`, as named
  connections like BigQuery's, each a `database`, `schema` and `warehouse`
  with the same windowed, snapshot and `keep_history` tables. A data share,
  such as Heap's export, is read as the database it is mounted as, so a
  brand that is not on Snowflake can copy it into DuckLake. Each windowed
  table's `<table>_keys` snapshot prunes rows deleted at the source; a
  windowed table of either connection too large to list in full sets
  `prune_deletes: false` to skip it. Its
  assets are `raw/snowflake/<connection>/<table>`; the job is
  `snowflake_<connection>_load`, signed in with the key pair in
  `snowflake_<connection>.json`. A connection's name may not be a BigQuery
  connection's. No staging models: the tables are the client's own.
- Loop Returns loads return headers by update time, merged on the return,
  as daily partitions from a `YYYY-MM-DD` `history_start`; a `schedule`
  block refreshes yesterday and today. Its asset is
  `raw/loop_returns/returns`. Sources are now orchestrator-agnostic: a
  manifest of tables and one `load` for a window, which the in-repo Dagster
  consumes with one asset per table (ADR 0058): windowed tables daily
  partitioned, snapshot tables unpartitioned and read in full by every run
  that includes them. A failed load is retried in place; a cancelled run, or
  one stopped at its max runtime, is not.
- Impact Radius loads actions by action date, merged on the action, as daily
  partitions from a `YYYY-MM-DD` `history_start`, which `client.yaml` now
  requires; a `schedule` block refreshes yesterday and today. Its asset is
  `raw/impact_radius/actions` and its job `impact_radius_load`, replacing
  the manual `impact_radius_actions_load`. Outside the local target it loads
  the warehouse `client.yaml` names, and it publishes coverage.
- Shopify products, collections and publications are snapshot tables on the
  ADR 0058 interface: every run reads the whole catalog and replaces them, so
  the raw tables hold what Shopify has now. Their assets are
  `raw/shopify_products/<table>` and their job `shopify_products_load`,
  replacing `shopify_products_dlt_load` and its refresh and sweep schedules.
  `sources.shopify_products.schedule` takes only `refresh`. Product and
  collection versions, the observations, evidence and reject tables, and the
  staging `source_*`, `content_hash` and `*_updated_at` version columns are
  gone; `publication_channels` is now `publications__channels`.
- Shopify discounts are on the ADR 0058 interface: `discounts` and
  `discount_codes` are daily partitions, by the day a discount was updated,
  from a `YYYY-MM-DD` `history_start` in the reporting time zone. A load
  merges each discount updated in its window, as Shopify has it now, and
  every redeem code of it, plus the codes created in the window of every
  active or scheduled code discount, since apps add codes without updating
  the discount. A new unpartitioned `discount_ids` snapshot lists every
  discount Shopify has, and new `stg_shopify_discounts__*` staging models
  leave out the discounts it no longer lists. Their assets are `raw/shopify_discounts/<table>`
  and their job `shopify_discounts_load`, replacing
  `shopify_discounts_dlt_load` and its refresh schedule; a `schedule` block
  (`refresh` only) rereads yesterday and today. Discount versions, the
  observations, evidence and reject tables, the sweep, and the children's
  `discount_updated_at` and the codes' `updated_at` columns are gone.
- Breaking: Shopify inventory is on the ADR 0058 interface. Locations,
  inventory items, inventory levels, transfers and shipments are snapshot
  tables, `raw/shopify_inventory/<table>`, each read whole and replaced by
  every load, so raw holds current stock only; daily stock history comes
  from `shopify_inventory_history`. Their job is `shopify_inventory_load`,
  replacing `shopify_inventory_dlt_load` and its sweep schedule;
  `sources.shopify_inventory` takes only `schedule.refresh`. Versions, the
  observations, evidence and reject tables, the source metadata columns and
  the children's `<record>_updated_at` keys are gone, with the staging
  `source_*`, `content_hash` and `shopify_updated_at` columns. `updated_at`
  is now Shopify's own, and transfers and shipments have none. Coverage is
  published as `shopify_inventory`.
- Breaking: the eight ShopifyQL report sources (`shopify_sessions`,
  `shopify_landing_pages`, `shopify_costs`, `shopify_inventory_history`,
  `shopify_gift_cards`, `shopify_store_credit_summaries`,
  `shopify_store_credit_transactions`, `shopify_subscriptions`) are on the
  ADR 0058 interface. Each is one table, `raw/shopify_<report>/<report>`,
  in daily partitions in the reporting time zone from a required
  `history_start`; a window reads every shop-local day it touches and
  replaces those days. Their job is `shopify_<report>_load`, replacing
  `shopify_<report>_dlt_load` and `shopify_<report>_history`;
  `schedule.start` is gone and a refresh rereads yesterday and today, with
  no catch-up of missing days: backfill partitions instead. The
  `<report>_report_days` tables and the `_run_id`, `_observed_at`,
  `_api_version` and `_extraction_revision` columns are gone, with the
  staging `source_*` columns. Every row carries `shop_time_zone`,
  `day_start` and `day_end` (UTC) and `is_day_closed`; staging exposes them
  as `shop_time_zone`, `day_started_at`, `day_ended_at` and
  `is_day_closed`.
- Breaking: Shopify customers are on the ADR 0058 interface: `customers` is
  daily partitions, by the day a customer was updated, from a `YYYY-MM-DD`
  `history_start` in the reporting time zone, merged on its key with its
  children. Shopify's order count, spend and statistics are no longer read
  (order metrics come from orders), and staging drops their `shopify_*`
  columns. A new `customer_ids` snapshot lists every customer each load; a
  customer it no longer lists is deleted from raw with its children
  (`Table.prunes`, `kit.prune`), replacing the sweep and the
  `shopify_customers_reconcile` job. `customer_field_access` is a snapshot of
  the latest load. Their assets are `raw/shopify_customers/<table>` and their
  job `shopify_customers_load`, replacing `shopify_customers_dlt_load` and its
  refresh, sweep and reconcile schedules; `sources.shopify_customers` takes
  `history_start` and `schedule.refresh` (daily lane). The rejects, evidence,
  metafield inventory and source status tables, the `_batch_id` and other
  provenance columns, and the staging `source_*` columns are gone.
- Breaking: Shopify orders are on the ADR 0058 interface: `orders` is daily
  partitions, by the day an order was updated, from a `YYYY-MM-DD`
  `history_start` in the reporting time zone, merged on its key with every
  child. A new `order_ids` snapshot lists every order; an order it no longer
  lists is deleted from raw with its children (`Table.prunes`), replacing
  the weekly reconciliation. Their assets are `raw/shopify_orders/<table>`
  and their job `shopify_orders_load`, replacing `shopify_orders_dlt_load`,
  `shopify_orders_history`, `shopify_orders_reconcile_counts`, the source
  status asset and its checks, and the refresh, nightly lookback and
  reconcile schedules. `sources.shopify_orders` takes `history_start` and
  `schedule.refresh` (sub-hourly lane); `schedule.start`, `lookback` and
  `refresh_workers` are gone. The refresh's first tick each day rereads
  yesterday and today and lists every order ID; each later tick reads only
  the orders changed since the last read. The `ingestion_batches`, rejects
  and source status tables, the provenance columns and
  `stg_shopify_orders__ingestion_batches` are gone, as are the
  `source_observed_at`, `source_query_version` and `extraction_revision`
  columns of `stg_shopify_orders__orders`. To upgrade, replace
  `schedule.start` with `history_start` and backfill `orders` from it.
- Breaking: Google Sheets loads each tab in `sources.google_sheets.sheets`
  in full into its own table, replaced by each read, on the ADR 0058
  interface. Each tab names its `table`, `spreadsheet_id` and `tab` title;
  `sheet_id`, `columns` and `text_columns` are gone, and the first row names
  the columns, every cell loaded as displayed text. Its assets are
  `raw/google_sheets/<table>` and its job `google_sheets_load`, replacing
  `google_sheets_capture`, its `<table>_rows` and `<table>_captures` tables
  and the local-only gate. To upgrade, replace each tab's `sheet_id` and
  `columns` with its `tab` title.
- Breaking: Klaviyo is on the ADR 0058 interface, enabled by a
  `history_start` in `client.yaml`, which it now requires. Every event with
  its attributions, the profiles behind conversions and daily flow
  performance, named by flow and message, load by day, merged on their
  keys. Definitions (metrics, campaigns and their messages, flows, lists,
  segments), list and segment membership and the last 365 days of campaign
  performance are snapshots replaced by each read; membership reads ten
  lists and ten segments at a time. Its assets are `raw/klaviyo/<table>`,
  loaded by `klaviyo_load`, replacing `klaviyo_activity_load`; a `schedule`
  block refreshes yesterday and today with every snapshot but segment
  membership, which `klaviyo_weekly_schedule` reads alone early each Sunday.
  `klaviyo.json` may name the `conversion_metric_id` reports count,
  `excluded_metric_ids`, metrics whose events are not loaded (aggregate
  metrics, which have no events, are skipped), and `excluded_list_ids`,
  lists whose members are not loaded.
- Roster loads attributions, referral rewards and clicks by day, merged on
  Roster's ids, as daily partitions from a `YYYY-MM-DD` `history_start`,
  and contacts as a snapshot replaced by each read; a `schedule` block
  refreshes yesterday and today. Its assets are `raw/roster/<table>`, on the
  ADR 0058 interface. `delete_events` loads Roster's delete events, and staging
  leaves the deleted attributions and rewards out. Staging models:
  `stg_roster__attributions`, `stg_roster__referral_rewards`,
  `stg_roster__clicks` and `stg_roster__contacts`.
- Fairing loads post-purchase survey responses by update time, merged on
  their id, as daily partitions from a `YYYY-MM-DD` `history_start`, and the
  questions as a snapshot. `response_ids` lists every response Fairing has
  and deletes the ones it no longer lists from raw. Its assets are
  `raw/fairing/<table>`, on the ADR 0058 interface; a `schedule` block
  refreshes yesterday and today. Staging models: `stg_fairing__responses`
  and `stg_fairing__questions`.
- Northbeam loads attributed ad performance per ad and day, for every
  attribution model, cash, and accrual windows of 1, 7 and 30 days, as
  daily partitions from a `YYYY-MM-DD` `history_start`, read through one
  Data Export API export per window. Each day read again replaces all of
  its rows, so restated numbers and rows Northbeam drops are replaced; a
  `schedule` block rereads today and the 7 days before it, and
  `northbeam_weekly_schedule` the 36 days before each Sunday. Its asset is
  `raw/northbeam/sales`, on the ADR 0058 interface; `northbeam.json` holds
  `api_key` and `client_id`. Staging model:
  `stg_northbeam__ad_attribution_daily`, with each row's revenue from
  `rev` (cash) or `revAttributed` (accrual), since Northbeam fills only one
  per mode.
- A windowed table whose late data outlasts a source's `rerun_days` can be
  reread weekly (`Plan.weekly_rereads`): the refresh reads it as usual and
  the weekly schedule reads it again over the days given.
- Okendo loads every product review of every moderation status as one
  snapshot table, `raw/okendo/reviews`, replaced by each read so a deleted
  review leaves; a `schedule` block refreshes it daily. Staging model:
  `stg_okendo__reviews`.
- Postscript loads SMS subscribers by update time, five minutes at a time
  and several slices at once, each read by keyset on `ps_id`, merged on
  their id, as daily partitions from a `YYYY-MM-DD` `history_start`, and the
  shop's keywords as a snapshot.
  `subscriber_ids` lists every subscriber Postscript has, weekly, and
  deletes the ones it no longer lists from raw. Its assets are
  `raw/postscript/<table>`, on the ADR 0058 interface; a `schedule` block
  refreshes yesterday and today and adds the weekly id listing. Staging
  models: `stg_postscript__subscribers` and `stg_postscript__keywords`.
- Rivo loads the loyalty points ledger, referral widget events and program
  metrics by time, merged on their ids, as daily partitions from a
  `YYYY-MM-DD` `history_start`, and customers, redemptions, referrals, VIP
  tier memberships, rewards, VIP tiers, earning rules and referral campaigns
  as snapshots replaced by each read. Its assets are `raw/rivo/<table>`, on
  the ADR 0058 interface; a `schedule` block refreshes the last three days
  and every snapshot, and rereads 35 days of points events weekly for
  revocations. Staging models: `stg_rivo__*`, one per table; the ledger
  leaves out the events of customers Rivo no longer lists.
- VeraCore loads warehouse orders by creation time, packages by the time
  they were recorded as shipped and fully canceled orders by cancellation
  time as daily partitions from a `YYYY-MM-DD` `history_start` (orders
  merged on their keys; packages, which VeraCore sends without an ID,
  replaced per reread window), and offers and per-warehouse stock as snapshots; a
  `schedule` block refreshes yesterday and today daily. Its assets are
  `raw/veracore/<table>`, on the ADR 0058 interface, signed in with the web
  service user in `veracore.json`. Only declared columns load, so no names or
  street addresses. Staging models: `stg_veracore__warehouse_orders` (marked
  `is_canceled`), `stg_veracore__warehouse_order_items`,
  `stg_veracore__packages` and `stg_veracore__package_items` (voided packages
  left out), `stg_veracore__canceled_orders`,
  `stg_veracore__canceled_order_items`, `stg_veracore__offers` and
  `stg_veracore__inventory`. Item models are keyed by their place in
  VeraCore's list, since VeraCore often leaves the line number empty.
- Gorgias loads tickets, messages, customers, its event log and
  satisfaction surveys by day, merged on Gorgias's ids, as daily partitions
  from a `YYYY-MM-DD` `history_start`, and users, teams and tags as
  snapshots; a `schedule` block refreshes yesterday and today. Its assets
  are `raw/gorgias/<table>`, on the ADR 0058 interface. Staging resolves
  Gorgias's merges, its only deletes: it leaves out merged-away tickets and
  customers and moves their messages, surveys and tickets to the record they
  merged into. Surveys take their later send and answer from events. Staging
  models: `stg_gorgias__tickets`, `stg_gorgias__messages`,
  `stg_gorgias__customers`, `stg_gorgias__events`, `stg_gorgias__merges`,
  `stg_gorgias__satisfaction_surveys`, `stg_gorgias__users`,
  `stg_gorgias__teams` and `stg_gorgias__tags`.
- GA4 loads fixed daily reports for one property, with their evidence, as
  daily partitions from a `YYYY-MM-DD` `history_start` in the reporting time
  zone, and the property's dimension and metric catalog as snapshot tables
  (ADR 0058). Its assets are `raw/ga4/<table>` and its job is `ga4_load`; a
  `schedule` block refreshes today and the 13 days before it.
  `report_evidence` has one row per report and day, from its last read.
- The toolkit sets no source's schedule
  ([ADR 0040](docs/adrs/0040-schedule-sources-by-lane.md)). A `schedule` block
  must name `schedule.refresh` as a cadence (`every_5_minutes`,
  `every_15_minutes`, `hourly`, `daily` or `weekly`), no faster than the
  source's lane. Cron expressions are no longer accepted. Google Sheets
  accepts a `schedule` block.
- Every source records how far its raw data is complete
  in `pipelines.coverage`, one row per source with `source` and
  `complete_until`, written after each completed load.
- Each release ships `contract.json`: staging models with columns and types,
  the coverage relation, the jobs that may be started by hand, every
  `client.yaml` setting and each source's settings file. Toolkit images hold
  it at `/opt/analytics/contract.json`.
- Load jobs that are safe to start by hand carry the tag
  `analytics/startable: "true"`, with described run settings.
- Shopify sale costs load as their own source, `shopify_costs`: the cost of
  goods Shopify recorded for each product sale when it sold, read through
  ShopifyQL by shop-local day, with coverage published as `shopify.costs`.
- Shopify sessions, landing pages and sale costs have staging models:
  `stg_shopify_sessions__sessions`,
  `stg_shopify_landing_pages__landing_pages` and
  `stg_shopify_costs__sale_costs`.
- Shopify gift cards, store credit and subscriptions load as four ShopifyQL
  sources on the same report machinery: `shopify_gift_cards`,
  `shopify_store_credit_summaries` and `shopify_subscriptions` hold
  Shopify's own daily totals, and `shopify_store_credit_transactions` holds
  each store credit credit, debit and expiry with its customer and order.
  Each has a staging model: `stg_shopify_gift_cards__daily_totals`,
  `stg_shopify_store_credit_summaries__daily_balances`,
  `stg_shopify_store_credit_transactions__transactions` and
  `stg_shopify_subscriptions__daily_counts`.
- Shopify products, variants, variant options and inventory items have
  staging models at each record's current version. Records Shopify no
  longer has are left out of staging and stay in raw.
- Klaviyo's account and metric definitions have staging models:
  `stg_klaviyo__accounts`, `stg_klaviyo__metrics`,
  `stg_klaviyo__custom_metrics` and `stg_klaviyo__mapped_metrics`. The
  account's contact details stay in raw.
- TikTok Ads has staging models: `stg_tiktok_ads__campaigns`,
  `stg_tiktok_ads__ad_groups`, `stg_tiktok_ads__ads` and
  `stg_tiktok_ads__ad_daily_report`. The loader keeps TikTok's values as
  text; staging gives each its real type. A TikTok Ads run now creates every
  table even when the account has nothing to read.
- Google Ads has staging models, `stg_google_ads__*`: customers, campaigns,
  ad groups, ads, and daily reports by campaign, ad, shopping product,
  keyword and country. Staging gives Google's text values their real types
  and turns micros into currency amounts. A Google Ads run now creates every
  table even when the account has nothing to read. Shopping product rows have
  no view-through conversions, which Google does not report for them.
- Meta Ads has staging models, `stg_meta_ads__*`: ad accounts, campaigns, ad
  sets, ads, ad creatives and daily ad insights, plus the actions, action
  values and costs per action of each insights row, keyed by ad, day and
  action type with every attribution window as a column. A Meta Ads run now
  creates every table, the nested action tables included, even when it reads
  nothing.
- Meta Ads also loads each day's ad insights by age and gender, by platform
  and placement, and by device platform, with actions and action values;
  hourly ad delivery for the days Meta keeps by hour (13 months); video
  metrics (plays, ThruPlays, 25 to 100% watched, 30-second views, average
  watch time); and the ad account's image and video library. Creatives
  carry `image_hash` and `video_id` to join them to the library. Staging adds
  `stg_meta_ads__ad_insights_by_*`, `stg_meta_ads__ad_insight_actions_by_*`,
  `stg_meta_ads__ad_images` and `stg_meta_ads__ad_videos`.
- A Shopify orders lookback can compare before it reads: with
  `lookback: compare` in `client.yaml`, it lists each order's ID and change
  time and reads in full only the orders raw lacks or holds at an older one.
  The default, `reread`, is unchanged.
- Shopify orders also load each order's fulfillment orders (with lines and
  holds), fulfillments (with lines and tracking numbers), metafields, custom
  attributes, note, sales channel and app, and customer journey (first and
  last visit with landing page, referrer and UTM parameters). Nine new
  `stg_shopify_orders__*` staging models expose them. Upgrade: the Shopify
  token needs `read_merchant_managed_fulfillment_orders` and
  `read_third_party_fulfillment_orders`, or the orders load fails before
  reading; run the history job over the weeks that need the new data.
- The `dbt_build` job builds the client's dbt project: the staging its
  sources enable, its own models and every test. With
  `dbt.build_after_loads: true` in `client.yaml`, a sensor starts it once
  loads have changed raw data; otherwise it runs when started by hand.
- `dbt_build` may be started by hand through Dagster's API: it carries the
  `analytics/startable` tag, and `contract.json` lists it under `dbt_jobs`.
- With `ANALYTICS_CLIENT_REPO` naming the client's git repository, dbt jobs
  read the client's dbt project from its latest commit when a run starts,
  instead of the copy in the client's image.
- `dbt_check` checks a draft of the client's dbt project from a branch or
  commit: the model checks, then a build with every test into a scratch
  namespace, `<environment>_check_<name>`. It reports each model's and test's
  outcome, with dbt's own message for each one that did not succeed, and may
  be started by hand. A message can quote a value from the warehouse, so a
  consumer shows it only to the people who may read the models. A failed
  check's reason ends with each failed model's and test's message. A failed
  check names the step that stopped it (`parse`, `rules` or `build`), and the
  model checks report every problem at once, each with its rule and node, as
  the `problems` metadata entry.
- `dbt_rules` checks a draft against the model checks alone: it takes
  `dbt_check`'s settings, runs `dbt parse` and the model checks, and builds
  nothing. It reports `step` and `problems` as `dbt_check` does, queues in
  the `rules` lane, and runs beside a load on every target, DuckDB included
  ([ADR 0060](docs/adrs/0060-check-a-drafts-rules-beside-any-run.md)).
- Jobs that open the warehouse carry `analytics/uses-warehouse: true`. Each
  kind of warehouse has its own Dagster instance file, which `DAGSTER_HOME`
  selects; `ANALYTICS_MAX_CONCURRENT_RUNS` is gone. Upgrade: a client's own
  Compose overlay that set it sets `DAGSTER_HOME` to
  `/opt/dagster/instances/duckdb` or `/opt/dagster/instances/concurrent-writers`.
- `contract.json` lists, under `secrets_folder.forms`, each settings file a
  person may fill in from a form: its fields, which are secret, how each must
  look and the hosts the loader sends them to
  ([ADR 0047](docs/adrs/0047-describe-each-settings-file-a-person-fills-in.md)).
  Loaders read their files through the same declarations.
- A client may keep its own pipes, as dlt REST API settings in
  `pipes/<name>.yaml` in its repository
  ([ADR 0049](docs/adrs/0049-run-a-clients-own-pipes-from-its-repository.md)).
  `source_check` loads a sample of a draft from a commit into `check_<name>`,
  sending requests only to the hosts the pipe lists, and reports each table's
  rows, columns and sample rows. `contract.json` lists it under
  `client_pipes`.
- A client's published pipes load on their own
  ([ADR 0050](docs/adrs/0050-load-a-clients-published-pipes-on-a-schedule.md)).
  Each pipe listed under `pipes` in `client.yaml` gets the startable job
  `pipe_<name>_load`, which loads `pipes/<name>.yaml` from the client
  repository's latest commit into `raw_<name>`, and with
  `pipes.<name>.schedule.refresh` (hourly, daily or weekly) the schedule
  `pipe_<name>_refresh_schedule`, stopped at first and tagged so its cadence
  can change. Listing a pipe needs `ANALYTICS_CLIENT_REPO`.
- A client's pipe may name a Python function in `pipes/<name>.py` for a
  resource dlt's REST API settings can't describe
  ([ADR 0051](docs/adrs/0051-run-a-pipes-python-in-a-process-of-its-own.md)).
  The function runs in a process of its own, holds no key, and reaches the
  pipe's hosts only through the toolkit. `contract.json` lists its rules under
  `client_pipes.python`.

**Upgrade steps:** none. This is the first version.
- `contract.json` publishes, under `client_yaml.blocks`, the JSON Schema of
  each source's block in `client.yaml`, so a tool can check a block before it
  writes it ([ADR 0049](docs/adrs/0048-publish-the-shape-of-each-source-block.md)).
- Breaking: Google Sheets' tabs move from `google_sheets.json` to
  `sources.google_sheets.sheets` in `client.yaml`, and `google_sheets.json`
  holds only `service_account`. Each `bigquery_<connection>.json` holds its key
  under `service_account`. Both files have a form in
  `secrets_folder.forms`. To upgrade, move the `sheets` list into
  `client.yaml` and wrap each BigQuery key in `{"service_account": ...}`.
- The startable job `raw_look` reads a raw dataset a load writes: its tables
  with each column and type as the warehouse stores them, or one table with
  up to 5 of its rows, as run metadata. It loads nothing and refuses any
  dataset no load names. `contract.json` describes it under `raw_look`
  ([ADR 0055](docs/adrs/0055-look-at-a-raw-dataset-through-a-job.md)).
- Shopify inventory history loads as its own source,
  `shopify_inventory_history`: each tracked item's units at each location at
  the start and end of each shop-local day, read through ShopifyQL's
  `inventory_by_location`, with coverage published as
  `shopify.inventory_history`.
- Staging covers every Shopify inventory table: locations, inventory levels,
  item customs codes, transfers and shipments with their children, and
  `stg_shopify_inventory_history__daily_levels`.
- A backfill of a load's days runs up to seven days per run, each run
  reading its days as one window, in place of one run per day.
  `contract.json` lists the loads that take history by day, with the days a
  run takes, under `startable_jobs.history`.
- A Shopify orders load completes several pages of orders at once (dlt's
  extract pool, five by default) while it lists the next, and logs its
  Shopify request counts, throttling and query cost every minute and when
  its last page is read.
- Startable jobs delete, by name, what a source or a check wrote
  ([ADR 0061](docs/adrs/0061-delete-data-through-named-jobs.md)), each
  refusing while what it deletes is in use. `contract.json` lists them under
  `drop_jobs`, with each one's setting, lane and run metadata, so a caller
  offers them as deletions and never as loads. `source_check_drop` drops the
  scratch dataset `check_<name>` a `source_check` left, and refuses while a
  `source_check` of that name is queued or running. `dbt_check_drop` drops
  every schema of the scratch namespace a `dbt_check` of that name built in,
  and refuses while one is queued or running. `dbt_model_drop` drops the
  relations a model the client removed left in the environment's staging,
  intermediate and marts schemas, and refuses while the client project's
  latest commit, or the toolkit, has a model of that name. `source_drop`
  deletes a turned-off source's raw dataset, the toolkit's staging views of
  it, dlt's state, its coverage records and its assets' materializations, and
  for a client pipe its check scratch; it refuses a name it doesn't know, a
  source `client.yaml` turns on, and one with a run queued or running. A
  pipe removed from the client repository is still known by its history.
- Intermediate models and marts read seeds and snapshots directly, not only
  staging models ([ADR 0062](docs/adrs/0062-read-seeds-and-snapshots-from-every-layer.md)).
  `dbt_model_drop` also drops a removed seed's or snapshot's relation from the
  environment's seeds and snapshots schemas, with the same refusal while any
  node of that name remains.
- `contract.json` names each source's connector, the outside tool it loads
  from, under `client_yaml.connectors`. Every Shopify source names
  `shopify`; any other source names itself, so a caller can group one tool's
  sources by it.
- Shopify sessions can refresh every 15 minutes. A new lane,
  `quarter_hourly`, allows `every_15_minutes` and slower; `contract.json`
  lists it under `client_yaml.lanes`.
- `analytics-check-client`, a client repository's `./check`, no longer lints
  the client's model SQL. It runs the checks `dbt_check` runs on a draft:
  parse, the model checks and the build, so a model that passed `dbt_check`
  passes `./check`. SQLFluff leaves the runtime image and lints only the
  toolkit's own models.
