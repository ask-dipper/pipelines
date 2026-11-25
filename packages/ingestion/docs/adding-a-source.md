# Adding a source
Follow [ADR 0017](../../../docs/adrs/0017-ingest-data-with-dlt.md)'s order: a
verified dlt connector, then dlt's declarative REST API source, then custom code.
The shared kit in `analytics_ingestion.kit` supplies everything else.

**Start from the windowed shape
([ADR 0058](../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).**
A source is orchestrator-agnostic. Its module returns a
`kit.windowed.WindowedSource`: a manifest of `Table`s, each with its primary
key and the field it filters on (or none, for a snapshot), and
`read(env, start, end)`, dlt resources for that window, usually one
`rest_api` config. Anyone runs it with `kit.windowed.load(source, env,
(start, end), tables)`. The source imports no Dagster, keeps no cursor,
lookback or reconciliation, and takes client settings as arguments; add it to
`tests/test_source_boundary.py`.

The reference Dagster consumer is then one call in `defs/<source>.py`:
`kit.partitioned.partitioned_capture` with a `Plan` (first day from
`history_start`, job, `schedule`). It builds one asset per table,
`raw/<source>/<table>`, daily partitions for windowed tables, an
unpartitioned asset for each snapshot table, the startable job, retries, the
refresh schedule, row counts and coverage. Every run that includes a snapshot
table reads it in full, so a refresh of days refreshes the snapshots too, and
a snapshot table also runs on its own without days. Coverage counts each
snapshot table from the start of its last read.
[Loop Returns](sources/loop-returns.md) is the reference.

The sections below describe the kit the older loaders use. BigQuery, Google
Sheets, Impact Radius, TikTok Ads, Google Ads, Meta Ads and GA4 use all of it.
Shopify orders and customers use its target and write policy, and keep their
own credential files and `client.yaml` options. A snapshot source named
`<source>` needs:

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
  [startable tag](../README.md#jobs-that-may-be-started-by-hand) and the asset's
  description. It is stopped at
  first and runs in `reporting_time_zone` at the `schedule.refresh`
  [cadence](client-configuration.md#schedules-and-lanes). A tick skips before `schedule.start` and
  while a run of the job is queued, running or canceling. A source with
  several connections, such as BigQuery, passes `connection=`: it is listed as
  `<source>.<connection>` and reads `<source>_<connection>.json`.
  Such a source needs its own `client.yaml` options and its lane, with the
  reason for it, in `packages/client-config`.
  A source with several run kinds, such as refresh and sweep, builds its own
  asset and job instead and gets its schedules from `kit.dagster.build_schedules`
  (see [Scheduling](sources/shopify-orders.md#scheduling)) after checking its files with
  `kit.dagster.require_files`, as the Shopify sources do.
- A field named after the source in the client configuration's `Sources`, in
  `packages/client-config`; `SOURCE_NAMES` and `Sources.enabled` follow from
  its fields. A source whose only option is `schedule` uses `Scheduled`.
- A coverage claim. After its load the source calls `kit.coverage.publish`
  with its name and the instant its raw data is complete until (see
  [Published coverage](../README.md#published-coverage)). A source that cannot state one
  truthfully publishes nothing, and its section says why.
- Offline fixture tests. CI never reads a live source.
- A page in [docs/sources](sources/) saying what the source loads, how it
  recovers and what it does not do, linked from the ingestion README.

No deployment file changes. These conventions replace per-source settings:

| Convention | Value |
| --- | --- |
| On/off | List `<source>` under `sources` in `client.yaml`. Unlisted sources register no job |
| Settings | One JSON object, `<source>.json`, in `ANALYTICS_SOURCE_SECRETS_ROOT` (default `/run/secrets/sources`). It holds credentials and plain settings. Errors name the file, never its contents. Shopify and Loop Returns use the same folder: `shopify.json` and `loop_returns.json` |
| State | `<ANALYTICS_INGESTION_STATE_ROOT>/<source>/<environment>/` (default root `/var/lib/analytics/ingestion`), one folder per dlt pipeline. `Target.source_pipeline(dataset, scope=...)` names the pipeline `<source>_<digest>` from the environment, destination, dataset and scope (such as the account), so a changed destination or account never resumes another's state. |
| Local raw file | `<source>.duckdb` in that state folder, the file local dbt attaches |
| Remote destination | The warehouse `client.yaml` names, unless the source is local-only: DuckLake from the `DUCKLAKE_*` settings, or Snowflake from the `SNOWFLAKE_*` settings ([ADR 0038](../../../docs/adrs/0038-serve-each-client-from-ducklake-or-snowflake.md)). The DuckLake attaches as `lake` with Postgres metadata schema `lake`, as dbt attaches it; the catalog password reaches libpq through `PGPASSWORD`, so it never appears in the attach string that DuckDB repeats in errors. A missing setting stops the run; nothing falls back to another target |
| Environment | `ANALYTICS_ENVIRONMENT` must be `local`, `development` or `production`; CI is refused |

Activation checks that the settings file, and remotely the DuckLake catalog
password or Snowflake key, is
readable. It makes no network calls. A listed source with a missing file stops
the code location from loading. Only the local stack mounts the settings folder
today; remote kit sources need their own secret delivery first.

## Report windows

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
TikTok Ads requests at most 30 days. A new source uses these instead of writing its own loop.

## Write policy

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
  A package the destination will never accept, such as one whose schema
  change the warehouse refuses, fails every later run before the source is
  read. Discard it by hand with dlt's
  `dlt pipeline --pipelines-dir <state root>/<source>/<environment> <name> abort-packages`
  (`--list-pipelines` names the pipeline), then run again. The next run
  reads the source again, so nothing is lost.
- Payload files. A loaded package keeps no job files, because several sources
  hold personal data. Failed and pending packages keep theirs for recovery.
