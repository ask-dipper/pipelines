# Impact Radius actions
`analytics_ingestion.impact_radius` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
The code location registers it when `client.yaml` lists `impact_radius`. It
has no dbt models yet.

## What it loads

One table, `actions`, in the dataset `raw_impact_radius`: Impact's v14
`Actions` for one advertiser account and program. Only the documented fields
in `impact_radius.source.FIELDS` are kept, all as source text, such as the
action and program IDs, partner, event type, action date (`EventDate`),
locking date, state, amounts and payouts. Customer contact and network
fields are dropped before loading.

## How it reads

`source.windowed()` is the source: a manifest with one windowed table,
`actions`, keyed on `id` and filtered on `event_date`, and dlt's REST
client on `GET /Advertisers/<account SID>/Actions` with `CampaignId`,
`ActionDateStart` and `ActionDateEnd` set to the window and 20,000 actions a
page. The same window is then read again by `LockingDateStart` and
`LockingDateEnd`: the actions that locked in it, at their final state. Impact's bounds are inclusive and second-precise, so the window is
sent in whole UTC seconds; merge makes the shared instant harmless. Any
caller loads it with `kit.windowed.load`; it imports no orchestrator.

dlt numbers pages from 1 up to the response's `@numpages`, retries rate
limits and server errors with a timeout on each request, and merges rows on
`id`. An action read again lands once, at its latest state. It keeps no dlt
state of its own, so there is nothing to resume or repair.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/impact_radius/actions` is daily-partitioned in the client's
  reporting time zone, from `history_start` through today. Today's partition
  reads up to the moment its run starts.
- `impact_radius_load` is startable by hand for any partition or range, and
  is serialized on the `impact-radius` exclusive-resource tag. A failed
  window is retried twice.
- A `schedule` block adds `impact_radius_refresh_schedule`, stopped at
  first, skipping while a run of the job is active. At `hourly`, it runs an
  incremental refresh of today's actions (and any recoverable gap) from five
  minutes before the end of that day's last read, and pairs with
  `impact_radius_daily_audit_schedule`, which queues behind active loads once
  a day to reread yesterday and today. At `daily` or `weekly`, the refresh
  reads yesterday and today with no daily audit schedule. At every cadence
  the block also adds `impact_radius_weekly_audit_schedule`, on while the
  refresh schedule is, which rereads the last 30 days of actions early each Sunday.
- A first load is a Dagster backfill of the days you want, run from the
  asset's page. Impact keeps actions for 750 days.
- Coverage (`impact_radius` in `pipelines.coverage`) moves to a window's end
  once every earlier day has loaded.

Another orchestrator can call the same `load` with its own windows.

Impact never deletes an action. Its state and amounts can change after its
action date, until its locking date: a reversal sets `state` to `REVERSED`.
Because each window also reads the actions that locked in it, a refresh of
yesterday and today lands every action at its final state once it locks,
reversals included, without rereading older partitions. Until then an
action holds the state of its last read.

Impact errors when one request matches more than ten pages, and may limit
the length of one date filter. Load a long history as a backfill, which
reads up to seven days per run, rather than one run over the whole range.
A run of more than ten pages of actions fails; backfill such busy days in
shorter ranges.

## Settings

In `client.yaml`, under `sources.impact_radius`:

- `history_start`: the first day of actions, `YYYY-MM-DD`, in the reporting
  time zone.
- `schedule.refresh`: optional; `hourly` or slower.
- `schedule.audits.daily.at`: optional quoted `"HH:MM"` time of day for
  `impact_radius_daily_audit_schedule` when `schedule.refresh` is `hourly`.
- `schedule.audits.weekly.at`: optional quoted `"HH:MM"` time of day for
  `impact_radius_weekly_audit_schedule` on Sunday.

`impact_radius.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `account_sid`,
`auth_token` and `campaign_id`, the numeric program ID as a string (see
[Impact credentials](../credentials/impact.md)). `ANALYTICS_ENVIRONMENT`
selects the target: local runs load
`<state root>/impact_radius/local/impact_radius.duckdb`, and development and
production load the warehouse `client.yaml` names.
