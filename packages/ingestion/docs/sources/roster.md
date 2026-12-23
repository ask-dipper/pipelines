# Roster
`analytics_ingestion.roster` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
The code location registers it when `client.yaml` lists `roster`.

## What it loads

Dataset `raw_roster`, one table per Roster v2 list:

| Table | Content | Kind |
| --- | --- | --- |
| `attributions` | Orders Roster credits to an ambassador | Windowed on `updated_at`, merged on `attribution_id` |
| `referral_rewards` | Commission or points earned for a referral | Windowed on `updated_at`, merged on `referral_reward_id` |
| `clicks` | Clicks on referral links | Windowed on `created_at`, merged on `click_id` |
| `contacts` | Ambassador profiles | Snapshot: read in full and replaced |
| `delete_events` | Attributions and referral rewards Roster deleted | Windowed on `created_at`, merged on `event_id` |

Each table keeps only the columns declared in `roster.tables`, named as dlt
names nested fields (`order__total_price`). Keys are whole numbers. Every
other value stays text in JSON's spelling, so no number or time is
reinterpreted at load; staging gives each its type. A field Roster adds is
ignored until it is declared. Every row carries `_synced_at`, when the read
that last returned it began.

## How it reads

`source.ROSTER` is the source: the manifest above and a dlt `rest_api`
config. A windowed table is read with Roster's `<field>Min` and `<field>Max`
set to the window; contacts ignore the window. `delete_events` reads
`/v2/events?verb=deleted`: Roster keeps no deleted attribution or reward,
but records each delete there, with the deleted row's id as `subject_id` and
`attribution` or `referralReward` as `subject_type`. The event's copy of the
deleted row, which holds the ambassador's name and email, is not loaded. Any caller loads it with
`kit.windowed.load(ROSTER, env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor. dlt pages, retries and merges, except that
`roster.rewards` pages referral rewards itself to check their count.

Roster's quirks, each seen against one account on 2026-11-16 and 17:

- **Inclusive bounds.** A row stamped exactly at a window's end is read by
  both windows it touches; merge keeps one.
- **Reward counts.** Read 250 rewards per page. If the gateway still returns
  504 after retrying, start again at ten per page. Roster may reorder rows
  with tied timestamps. Before loading any rewards, compare distinct IDs to
  `totalRecords`. If short, read across repeated boundaries with different
  page sizes, within one extra pass. Restart once if the total changes.
  Conflicting copies or an unresolved gap fail the read. Memory use grows
  with the number of rewards in the window.
- **The events feed ignores the page.** Every page index answers the same
  newest 50 events in the window, whatever page size is asked for. Each
  request after the first ends at the oldest `createdAt` the last one
  returned (`source.WalkBack`); the boundary event is read twice and merge
  keeps one. Seen 2026-11-25. A full page of events at one millisecond
  cannot be paged past, so more than 50 events stamped at one time fail the
  window with an error naming the time, rather than leaving the rest unread.
  An event without `createdAt` fails the window too: counted as a short
  page, it would end the read early.
- **No other deletion signal.** `isActive` on attributions is accepted and
  ignored, a deleted row's lookup by id answers 404, and a reward is never
  `rejected` in place of being deleted. Seen 2026-11-25.
- **Wide windows are slow.** Roster slows as a date window widens, so read
  history a week or less at a time, as the reference consumer's backfills do.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/roster/attributions`, `raw/roster/referral_rewards`,
  `raw/roster/clicks` and `raw/roster/delete_events` are daily-partitioned in the client's reporting time
  zone, from `history_start` through today. Today's partition reads up to
  the moment its run starts.
- `raw/roster/contacts` is unpartitioned; every run that includes it reads
  every contact.
- `roster_load` is startable by hand for any tables and days, and is
  serialized on the `roster` exclusive-resource tag. A failed window is
  retried twice. Run monitoring stops a run after two hours.
- A `schedule` block adds `roster_refresh_schedule`, stopped at first,
  skipping while a run of the job is active. At `hourly`, it runs an
  incremental refresh of today's dated tables (and any recoverable gap) from
  five minutes before the end of that day's last read, and pairs with
  `roster_daily_audit_schedule`, which queues behind active loads once a day
  to reread yesterday and today and read every contact. At `daily` or
  `weekly`, the refresh reads yesterday and today, and every contact, a
  quarter of an hour or more, with no daily audit schedule.
- A first load is a Dagster backfill of the days you want.
- Coverage (`roster` in `pipelines.coverage`) moves to a window's end once
  every dated table has every earlier day and contacts were read since.

Another orchestrator can call the same `load` with its own windows.

## Known limits

- An attribution or reward Roster deletes stays in its raw table; staging
  leaves it out once `delete_events` has loaded the day it was deleted. Roster's
  events start in 2024, so a delete before then is not seen. A click Roster
  deletes stays.
- A change Roster makes without moving `updatedAt` is seen only when a later
  read of that row's day picks it up.
- A failed contacts read leaves the last snapshot; a successful one replaces
  it, so a contact Roster no longer returns is gone.

## Settings

In `client.yaml`, under `sources.roster`:

- `history_start`: the first day of attributions, rewards and clicks,
  `YYYY-MM-DD`, in the reporting time zone.
- `schedule.refresh`: optional; `hourly`, `daily` or `weekly`.
- `schedule.audits.daily.at`: optional quoted `"HH:MM"` time of day for
  `roster_daily_audit_schedule` when `schedule.refresh` is `hourly`.

`roster.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `api_token`, a Roster
v2 API token ([credentials](../credentials/roster.md)). Local runs load
`<state root>/roster/local/roster.duckdb`.

## Before the first real run

Offline tests prove the paging, window bounds, merge and snapshot. The
events feed's paging and the deletion signal were probed live on
2026-11-25, but no table has been loaded through this source yet: load one
day and compare its counts with Roster's dashboard. That probe also saw two
reward pages share a row, which is why the loader checks distinct IDs.
The feed's created events are no count of attributions: Roster
repeated them 15 to 40 times for existing attributions from 2025-08-19 to
2025-08-25, so attributions are read from their own list.
