# Klaviyo
Klaviyo loads dataset `raw_klaviyo` from Klaviyo's REST API at revision
`2026-10-15`, through dlt's declarative REST API source, to the client's
warehouse like the other kit sources. Two jobs share it, one Klaviyo run at a
time:

- `klaviyo_load` sweeps every definition, list and segment membership and the
  campaign values report (`klaviyo/source.py`). The source's `load` takes the
  tables to sweep, every one by default, so a consumer can read membership
  less often than the rest: on a large account it takes far longer.
- `klaviyo_activity_load` reads events, profiles and the flow series report
  for a window of days (`klaviyo/activity.py`). It keeps no backfill or retry
  logic: Dagster asks for a window with `start` and `end`.

| Module | Responsibility |
| --- | --- |
| `klaviyo/api.py` | Client, settings, and how a JSON:API record becomes a row |
| `klaviyo/entities.py` | The swept entities and their declared columns |
| `klaviyo/source.py` | The sweep of the tables asked for, its evidence rows and coverage |
| `klaviyo/reports.py` | Conversion metric, campaign values and flow series reports |
| `klaviyo/activity.py` | Events, attributions, profiles and flow figures for a window |
| `defs/klaviyo.py` | Assets `raw/klaviyo/klaviyo_raw` and `raw/klaviyo/klaviyo_activity_raw`, their jobs and schedules |

| Setting | Meaning |
| --- | --- |
| `sources.klaviyo` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | Required in a `schedule` block; no tick runs before it, and recent activity windows start no earlier than its day |
| `schedule.refresh` | [Cadence](../client-configuration.md#schedules-and-lanes) of both jobs, `daily` or `weekly` |
| `klaviyo.json` `api_key` | A private API key (`pk_...`) with the read scopes below |
| `klaviyo.json` `conversion_metric_id` | Optional. The metric reports count as a conversion; without it, the account's one metric named Placed Order. None or several fails the run |
| `klaviyo.json` `event_metric_ids` | Optional. Comma-separated metric ids whose events load alongside the conversion metric's, such as Started Checkout |

The key needs read access to accounts, metrics, campaigns, flows, lists,
segments, profiles and events (`accounts:read`, `metrics:read`,
`campaigns:read`, `flows:read`, `lists:read`, `segments:read`,
`profiles:read`, `events:read`). Klaviyo's Read-only key has all of them.

## Tables

| Table | Read by | Content and key |
| --- | --- | --- |
| `account` | Sweep | The account: time zone, currency. `id` |
| `metrics`, `custom_metrics`, `mapped_metrics` | Sweep | Event types and Klaviyo's metric roles. `id` |
| `campaigns`, `campaign_messages` | Sweep | Campaigns of every channel and their messages; `definition` is JSON. Messages: `campaign_id`, `id` |
| `flows` | Sweep | Flows, with status and trigger. `id` |
| `lists`, `segments` | Sweep | Lists and segments. `id` |
| `list_members`, `segment_members` | Sweep | Each profile on a list or in a segment, with when it joined. `list_id` or `segment_id`, `profile_id` |
| `campaign_values` | Sweep | Campaign report over the last 365 days. `campaign_id`, `campaign_message_id`, `send_channel` |
| `klaviyo_batch_evidence` | Sweep | One row per entity per completed sweep |
| `events` | Window | Conversion events, and those of `event_metric_ids`, whose `datetime` is in the window; `event_properties` is JSON. `id` |
| `event_attributions` | Window | The campaign or flow message Klaviyo credits with an event. `event_id`, `id` |
| `profiles` | Window | The profiles the window's events are for, with properties and consent as JSON. `id` |
| `flow_daily` | Window | Flow series report by day, with flow and message names. `flow_id`, `flow_message_id`, `send_channel`, `day` |

Every table and column carries a description in the dlt schema, and a value
that no longer fits its declared type fails the run.

## How it reads

- **Requests.** Every request sends `revision: 2026-10-15` and
  `Authorization: Klaviyo-API-Key <key>`, follows `links.next` and names the
  declared fields, so a field Klaviyo adds is ignored until it is declared.
  dlt's session retries rate limits and server errors and honours
  `Retry-After`. dlt's REST client reads each endpoint page by page, one
  request at a time. Campaign messages come in the campaigns' own pages
  (`include=campaign-messages`), so the only per-record reads are list and
  segment membership. Flow messages are not swept: Klaviyo reads them one flow
  action at a time at 60 requests a minute, so `flow_daily` carries each
  message's name instead. Events are read 1,000 a page.
- **Sweep and deletions.** Each swept row carries `_seen_at`, the start of the
  last sweep that read it. After an entity's last page, the same load package
  appends a `klaviyo_batch_evidence` row. A row whose `_seen_at` is older than
  its entity's latest sweep is a record Klaviyo no longer returns; staging
  leaves it out and raw keeps it.
- **Membership.** Klaviyo has no membership change feed, so a sweep of
  membership reads every list's and segment's profiles, 100 a page. Requests run one
  after another, so a live account read about 4,600 members a minute, well
  under Klaviyo's 750 requests a minute. A profile that left drops out of
  staging by the rule above, and raw keeps its last membership. Klaviyo keeps
  only the latest `joined_group_at`.
- **Events.** A window reads only the conversion metric's events and those of
  `event_metric_ids`, one metric at a time, 1,000 a page. A live account
  recorded over 445,000 events a day, mostly opens and receipts that the
  campaign and flow reports already count, which took over 30 minutes for one
  day.
- **Reports.** Both reports allow 2 requests a minute and 225 a day. The sweep
  makes one campaign values request; a window makes one flow series request
  per 7 days. Klaviyo reads their days in the account's time zone, so keep
  `reporting_time_zone` equal to it.
- **Windows.** Days are in `reporting_time_zone`. Without `start`, a run
  rereads the 2 days before the last day recent runs covered, through today,
  at most 7 days a run; the first starts at `schedule.start`'s day. A
  requested window longer than 7 days is loaded 7 days at a time
  (`kit.window`). Rows merge on their keys, so rereading a window never
  duplicates.
- **Profiles.** A window reads the profiles its events are for, 100 ids a
  request, not every profile updated in it: a live account updated over
  117,000 in a day through imports and consent syncs. A profile is refreshed
  whenever a later window has an event for it. Klaviyo does not report
  deleted or merged profiles; their rows stay.
- **Recovery.** A failed read loads nothing. A failed load keeps its package,
  and the next run loads it before reading.

Open until the first live read: whether `GET /campaigns` returns every
channel without a channel filter (this revision documents none), whether
included `attribution` records carry their campaign and flow relationships,
and whether `additional-fields[profile]=subscriptions` lowers the profile
rate limit.

Known limits: an event Klaviyo records long after its `datetime`, such as an
import, is missed until its window is read again. Campaign figures older than
a year keep their last values.

## Running it locally

1. Create a Read-only private API key in Klaviyo (Settings > API keys) and
   save `{"api_key": "pk_..."}` as `klaviyo.json` in the local settings
   folder ([local stack](../../../../deploy/compose/README.md)).
2. List `klaviyo` under `sources` in `client.yaml`; add a `schedule` block to
   run it on a cadence.
3. Start the stack, then launch `klaviyo_load` with no config. Its metadata
   names the conversion metric it used.
4. Launch `klaviyo_activity_load` with `start` and `end`, such as
   `{"ops": {"raw__klaviyo__klaviyo_activity_raw": {"config": {"start": "2026-11-01", "end": "2026-11-07"}}}}`.
   Without config it reads recent days.
5. Build staging with `scripts/platform local dbt build --select staging.klaviyo`.

Raw lands in `<state root>/klaviyo/local/klaviyo.duckdb`, and coverage
publishes as `klaviyo` (a sweep of every table) and `klaviyo.activity`
(recent windows). Run
monitoring stops a run after an hour.
