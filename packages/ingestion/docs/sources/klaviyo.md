# Klaviyo
`analytics_ingestion.klaviyo` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
The code location registers it when `client.yaml` lists `klaviyo` with a
`history_start`.

## What it loads

Dataset `raw_klaviyo`, from Klaviyo's REST API at revision `2026-10-15`:

| Table | Content | Kind |
| --- | --- | --- |
| `account` | The account: time zone, currency | Snapshot, `id` |
| `metrics`, `custom_metrics`, `mapped_metrics` | Event types and Klaviyo's metric roles | Snapshot, `id` |
| `campaigns`, `campaign_messages` | Campaigns of every channel and their messages; `definition` is JSON | Snapshot; messages `campaign_id`, `id` |
| `flows` | Flows, with status and trigger | Snapshot, `id` |
| `lists`, `segments` | Lists and segments | Snapshot, `id` |
| `list_members`, `segment_members` | Each profile on a list or in a segment, with when it joined | Snapshot; `list_id` or `segment_id`, `profile_id` |
| `campaign_values` | Campaign report over the last 365 days | Snapshot; `campaign_id`, `campaign_message_id`, `send_channel` |
| `events` | Every event, with its metric and profile ids; `event_properties` is JSON | Windowed on `datetime`, merged on `id` |
| `event_attributions` | The campaign or flow message Klaviyo credits with an event | Windowed on the event's `datetime`, merged on `event_id`, `id` |
| `profiles` | The profiles the window's conversion events are for, with properties and consent as JSON | Windowed on the event's `datetime`, merged on `id` |
| `profile_ids` | Every profile id Klaviyo has now | Snapshot, `id`; prunes `profiles` |
| `flow_daily` | Flow series report by day, with flow and message names | Snapshot (chunked to <=60 days/request, Klaviyo's limit for a daily series), merged on `flow_id`, `flow_message_id`, `send_channel`, `day` |

A snapshot is read in full and replaced by every load that includes it, so
a record Klaviyo no longer returns, such as a deleted flow or a profile that
left a list, is gone after the next read. Klaviyo reports no deleted or
merged profiles but stops listing them, so each load of `profile_ids`
deletes from `profiles` every profile it no longer lists that was last
updated before the listing began (`kit.prune`). A deleted profile's events
stay, as Klaviyo keeps them, redacted. Every table and column carries a
description in the dlt schema, and a value that no longer fits its declared
type fails the load. A field Klaviyo adds is ignored until it is declared.

| Module | Responsibility |
| --- | --- |
| `klaviyo/api.py` | Client, settings, tables, and how a JSON:API record becomes a row |
| `klaviyo/entities.py` | The snapshot entities and their declared columns |
| `klaviyo/events.py` | Events, attributions and conversion profiles for a window |
| `klaviyo/readers.py` | Parallel event readers and the profile ID listing |
| `klaviyo/membership.py` | List and segment members |
| `klaviyo/reports.py` | Conversion metric, campaign values and flow series reports |
| `klaviyo/source.py` | The manifest (`KLAVIYO`) and `read`, one dlt resource per table |
| `klaviyo/source_declaration.py`, `defs/sources.py` | The source's declaration, and the reference Dagster consumer built from it |

## How it reads

If a key listing would delete every eligible profile row, the load fails
before pruning. Check the account and the complete key listing before retrying.

A response containing errors cannot replace a snapshot. Events must match
both the requested time range and any metric filter. Membership reads reject
missing or repeated parent IDs before starting workers. A profile ID page
with a missing key or an empty page followed by another page fails the read.

`source.KLAVIYO` is the source. Any caller loads it with
`kit.windowed.load(KLAVIYO, env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor. Windowed tables read `[start, end)` at any
instants, so a consumer that loads hourly reads an hour of events.

- **Requests.** Every request sends `revision: 2026-10-15` and
  `Authorization: Klaviyo-API-Key <key>`, follows `links.next` and names the
  declared fields. dlt's session retries rate limits and server errors and
  honours `Retry-After` per reader. Campaign messages come in
  the campaigns' own pages (`include=campaign-messages`). Flow messages are
  not read: Klaviyo reads them one flow action at a time at 60 requests a
  minute, so `flow_daily` carries each message's name instead.
- **Parallel reads.** Both settings in `klaviyo.json` are optional strings
  and default to `"1"`. `event_readers` accepts `"1"`, `"2"` or `"3"`.
  Larger whole-second windows can be read concurrently in disjoint ranges
  of at least one hour each. Each reader buffers at most one pending page;
  all feed one writer. `profile_readers: "2"` scans the profile ID listing
  from both ends. Both scans must be strictly ordered and agree where they
  meet. An empty or inconsistent paired scan fails before replacing the
  listing. More readers can use more of the account's rate limit.
- **Membership.** Klaviyo has no membership change feed, so membership reads
  every list's and segment's profiles, 100 a page (`klaviyo/membership.py`).
  Read one list at a time, a live account on 2026-11-25 passed four hours
  and 1.3 million members of each kind without finishing, mostly waiting on
  responses. Klaviyo allows about 700 of these requests a minute, so ten
  lists and ten segments are read at once, each on its own client; a failed
  list fails the load and stops the rest. The lists or segments are read for
  their ids and not stored when only membership is asked for. Klaviyo keeps
  only the latest `joined_group_at`. One account on 2026-11-25 had 4.5
  million list memberships, 2.9 million of them in three catch-all lists,
  and 52.5 million segment memberships: 13 to 20 hours at the rate limit.
  `excluded_list_ids` skips lists whose members no one needs.
- **Events.** A window reads every event whose `datetime` is in it, 1,000 a
  page, with the attributions included; metric and profile ids come in each
  event's relationships. A live account recorded about 300,000 events a day,
  mostly opens and receipts, read at about 15,000 a minute, so a day takes
  about 20 minutes; a busier account on 2026-11-23 recorded 1.87 million,
  read in 80 minutes at about 25,000 a minute. A shorter window is a smaller
  run. Klaviyo returns each event once a read, so events and attributions
  merge without dlt's deduplication, which cannot spill to disk and ran out
  of memory on that day's wide `event_properties`.
- **Profiles.** A window reads the profiles its conversion events are for,
  not every profile with an event or updated in it. It collects up to 100
  distinct ids across event pages and requests a short batch at the end of
  each metric's pagination. For example, 205 pages with one new conversion
  each take three profile lookups instead of 205. A truncated chain fails
  the read. Events and attributions alone request no profiles. A
  live account updated over 117,000 in a day through imports and consent
  syncs. A profile is refreshed whenever a later window has a conversion for
  it.
- **Reports.** Both reports count conversions of `conversion_metric_id`, or
  the account's one metric named Placed Order, looked up only when a table
  that needs it is read. Both allow 2 requests a minute and 225 a day.
  Klaviyo reads report days in the account's time zone, so `flow_daily`
  reads the account days the window touches, from `/accounts`; rows merge,
  so rereading a day is harmless.
- **Recovery.** A failed read loads nothing; a failed load keeps its
  package, and the next load finishes it first.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/klaviyo/events`, `raw/klaviyo/event_attributions` and
  `raw/klaviyo/profiles` are daily-partitioned in the client's reporting time
  zone, from `history_start` through today.
- Every other table (including `raw/klaviyo/flow_daily`) is an unpartitioned
  asset; `flow_daily` reads from `history_start` in chunks of at most 60 days
  and merges on `(flow_id, flow_message_id, send_channel, day)`, so hourly
  refreshes and 1-day event backfills do not spend the flow report's 225/day
  request limit.
- `klaviyo_load` is startable by hand for any tables and days, and is
  serialized on the `klaviyo` exclusive-resource tag. A failed window is
  retried twice. Run monitoring stops a run after four hours.
- A `schedule` block adds `klaviyo_refresh_schedule`, stopped at first. A
  daily or weekly tick reads yesterday and today, and every snapshot but
  segment membership and profile ids. At `hourly`, a tick reads only today's
  dated tables incrementally, and `klaviyo_daily_audit_schedule` rereads
  yesterday and today with those snapshots once a day. It also adds `klaviyo_weekly_audit_schedule`, on while the
  refresh schedule is, which reads those two alone early each Sunday, as both page through
  every profile 100 at a time, queued behind a running load, with up to a day
  to finish. Coverage does not wait for it.
- A first load is a Dagster backfill of the days you want.
- Coverage (`klaviyo` in `pipelines.coverage`) moves to a window's end once
  every dated table has every earlier day and the snapshots were read since.

Another orchestrator can call the same `load` with its own windows and
tables, such as segment membership once a week and events every hour.

## Known limits

- An event Klaviyo records long after its `datetime`, such as an import, is
  missed until its window is read again.
- `campaign_values` covers Klaviyo's last 365 days, so a campaign older than
  a year drops out of it.
- Klaviyo copies a merged profile's events to the profile it merged into,
  with their original `datetime`, so a window already read does not see the
  copies; the originals stay under the merged profile's id.

## Settings

A Klaviyo error can include details about the request. Ingestion masks the
private API key in those details and omits it when displaying settings.

In `client.yaml`, under `sources.klaviyo`:

- `history_start`: the first day of events and flow figures, `YYYY-MM-DD`,
  in the reporting time zone.
- `schedule.refresh`: optional; `hourly`, `daily` or `weekly`.
- `schedule.audits.daily.at`: optional quoted `"HH:MM"` time of day for
  `klaviyo_daily_audit_schedule` when `refresh: hourly`.
- `schedule.audits.weekly.at`: optional quoted `"HH:MM"` time of day for
  `klaviyo_weekly_audit_schedule` on Sunday.

`klaviyo.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `api_key`, a
Read-only private key (`pk_...`)
([credentials](../credentials/klaviyo.md)), and optionally
`conversion_metric_id`, the metric reports count as a conversion and whose
events' profiles load. Without it, the account's one metric named Placed
Order; none or several fails the load. `included_metric_ids`, optional, lists
the only metrics whose events are loaded, separated by commas (mutually
exclusive with `excluded_metric_ids`), avoiding both high-volume send/skip
noise and querying every other metric. `excluded_metric_ids`, also
optional, lists metrics whose events are not loaded, separated by commas,
such as `Vr6Pgd` for a Rise.ai wallet sync that made a quarter of one
account's events. Klaviyo filters events by one metric at a time and
cannot leave one out, so with exclusions the events are read metric by
metric, one request or more for each other metric. Klaviyo refuses that
read for an aggregate metric, which keeps only totals and whose events no
read returns. The metrics API does not say which metrics are aggregates, so
only a first-page refusal for that reason skips a metric. A refusal after
any page fails the whole read, as does any other refusal. The error includes
Klaviyo's reason. `excluded_list_ids`, optional, names lists
whose members are not loaded, separated by commas, such as a list of every
subscriber; the lists themselves still load. Choose them by name: a list's
`updated` changes only when the list itself is edited, not when its members
do, so it says nothing about whether a list is in use. Local runs load
`<state root>/klaviyo/local/klaviyo.duckdb`; build staging with
`scripts/platform local dbt build --select staging.klaviyo`.
