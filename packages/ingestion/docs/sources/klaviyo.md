# Klaviyo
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
| `schedule.refresh` | Sweep [cadence](../client-configuration.md#schedules-and-lanes), `daily` or `weekly`. Required in a `schedule` block. Hourly event refreshes (#24) would move the source to a faster lane |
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
