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

Each table keeps only the columns declared in `roster.tables`, named as dlt
names nested fields (`order__total_price`). Keys are whole numbers. Every
other value stays text in JSON's spelling, so no number or time is
reinterpreted at load; staging gives each its type. A field Roster adds is
ignored until it is declared. Every row carries `_synced_at`, when the read
that last returned it began.

## How it reads

`source.ROSTER` is the source: the manifest above and a dlt `rest_api`
config. A windowed table is read with Roster's `<field>Min` and `<field>Max`
set to the window; contacts ignore the window. Any caller loads it with
`kit.windowed.load(ROSTER, env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor. dlt pages, retries and merges.

Roster's quirks, each seen against one account on 2026-11-16 and 17:

- **Inclusive bounds.** A row stamped exactly at a window's end is read by
  both windows it touches; merge keeps one.
- **Slow rewards.** Roster can take a second or more per reward row, and its
  gateway answers 504 at 120 seconds. Rewards are read ten a page;
  attributions 5,000 and the rest 250, the largest Roster accepts.
- **Wide windows are slow.** Roster slows as a date window widens, so read
  history a day or a few at a time, as the reference consumer's backfills do.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/roster/attributions`, `raw/roster/referral_rewards` and
  `raw/roster/clicks` are daily-partitioned in the client's reporting time
  zone, from `history_start` through today. Today's partition reads up to
  the moment its run starts.
- `raw/roster/contacts` is unpartitioned; every run that includes it reads
  every contact.
- `roster_load` is startable by hand for any tables and days, and is
  serialized on the `roster` exclusive-resource tag. A failed window is
  retried twice. Run monitoring stops a run after two hours.
- A `schedule` block adds `roster_refresh_schedule`, stopped at first. Each
  tick reads yesterday and today, and every contact. It skips while a run of
  the job is active.
- A first load is a Dagster backfill of the days you want.
- Coverage (`roster` in `pipelines.coverage`) moves to a window's end once
  every dated table has every earlier day and contacts were read since.

Another orchestrator can call the same `load` with its own windows.

## Known limits

- An attribution, reward or click Roster deletes stays in its table, and so
  in staging. Dropping the table and loading its days again removes it.
- A change Roster makes without moving `updatedAt` is seen only when a later
  read of that row's day picks it up.
- A failed contacts read leaves the last snapshot; a successful one replaces
  it, so a contact Roster no longer returns is gone.

## Settings

In `client.yaml`, under `sources.roster`:

- `history_start`: the first day of attributions, rewards and clicks,
  `YYYY-MM-DD`, in the reporting time zone.
- `schedule.refresh`: optional; `daily` or `weekly`.

`roster.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `api_token`, a Roster
v2 API token ([credentials](../credentials/roster.md)). Local runs load
`<state root>/roster/local/roster.duckdb`.

## Before the first real run

Offline tests prove the paging, window bounds, merge and snapshot. The live
API has not been read through this source: confirm by loading one day and
comparing its reward and attribution counts with Roster's dashboard.
