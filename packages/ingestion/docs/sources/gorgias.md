# Gorgias
`analytics_ingestion.gorgias` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
The code location registers it when `client.yaml` lists `gorgias`.

## What it loads

Dataset `raw_gorgias`, one table per Gorgias REST list:

| Table | Content | Kind |
| --- | --- | --- |
| `tickets` | Support tickets, trashed ones included | Windowed on `updated_datetime`, merged on `id` |
| `messages` | Messages and internal notes on tickets | Windowed on `created_datetime`, merged on `id` |
| `customers` | Helpdesk customers | Windowed on `updated_datetime`, merged on `id` |
| `events` | Gorgias's change log: ticket created, assigned, closed, deleted and so on | Windowed on `created_datetime`, merged on `id` |
| `satisfaction_surveys` | Satisfaction (CSAT) surveys and their scores | Snapshot: read in full and replaced |
| `users` | Agents, admins and bots | Snapshot |
| `teams` | Teams of users | Snapshot |
| `tags` | Ticket tags | Snapshot |

Each table keeps only the columns declared in `gorgias.tables`. A field of
an object in a record is a column named with `__`, such as
`customer__email`; a list, such as a ticket's `tags`, or an object Gorgias
shapes by channel or integration stays one JSON column. Values keep
Gorgias's JSON types, and times are UTC. A message keeps its plain-text
body; its HTML copy, headers and signature are not loaded. A field Gorgias
adds is ignored until it is declared. Every row carries `_synced_at`, when
the read that last returned it began.

## How it reads

`source.GORGIAS` is the source: the manifest above and a dlt `rest_api`
config, signed in with HTTP basic auth and paged by `meta.next_cursor`, 100
records a page. Any caller loads it with
`kit.windowed.load(GORGIAS, env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor. dlt pages, retries and merges.

- **Events** are the one list Gorgias filters by time: each read asks for
  `created_datetime[gte]` and `created_datetime[lt]` set to the window.
- **Tickets, messages and customers** have no time filter. Each is listed
  newest first by the time it is windowed on (`order_by=<field>:desc`), and
  dlt's incremental, bounded by the window, keeps the rows in it and stops
  at the first row older than the window's start. A recent window reads a
  few pages; an older one first pages through everything newer, so load
  history as one wide window (a Dagster backfill runs a range of days as
  one run) rather than day by day.
- **Snapshots** ignore the window.
- **Rate limit.** An API key may make 40 requests in 20 seconds. Past it,
  Gorgias answers 429 with `Retry-After`, which dlt's retry waits out.

## Deletes

Gorgias keeps no deleted ticket, message or customer, but its events record
each delete. Staging leaves out a ticket a `ticket-deleted` event names, a
message a `ticket-message-deleted` event names, has a `deleted_datetime` or
sits on a deleted ticket, and a customer a `customer-deleted` event names.
Raw keeps them. A trashed ticket is not deleted: it stays, with
`trashed_datetime`, and staging's `is_trashed`. Snapshots drop what Gorgias
no longer lists; staging also leaves out a tag with a `deleted_datetime`.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/gorgias/tickets`, `raw/gorgias/messages`, `raw/gorgias/customers`
  and `raw/gorgias/events` are daily-partitioned in the client's reporting
  time zone, from `history_start` through today. Today's partition reads up
  to the moment its run starts.
- `raw/gorgias/satisfaction_surveys`, `raw/gorgias/users`,
  `raw/gorgias/teams` and `raw/gorgias/tags` are unpartitioned; every run
  that includes them reads them in full.
- `gorgias_load` is startable by hand for any tables and days, and is
  serialized on the `gorgias` exclusive-resource tag. A failed window is
  retried twice.
- A `schedule` block adds `gorgias_refresh_schedule`, stopped at first. Each
  tick reads yesterday and today, and every snapshot. It skips while a run of
  the job is active.
- A first load is a Dagster backfill of the days you want.
- Coverage (`gorgias` in `pipelines.coverage`) moves to a window's end once
  every dated table has every earlier day and every snapshot was read since.

Another orchestrator can call the same `load` with its own windows.

## Known limits

- A survey is scored after it is sent, so surveys are a snapshot rather
  than windowed on creation; a large helpdesk reads a few thousand surveys
  each run.
- A message edited after it was sent, which Gorgias allows for failed
  sends, is seen only when a later read of its creation day picks it up.
- A ticket updated while a read pages past it moves to the top of the list;
  the read of its new update time picks it up.

## Settings

In `client.yaml`, under `sources.gorgias`:

- `history_start`: the first day of tickets, messages, customers and
  events, `YYYY-MM-DD`, in the reporting time zone.
- `schedule.refresh`: optional; `daily` or `weekly`.

`gorgias.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `domain`, `email`
and `api_key` ([credentials](../credentials/gorgias.md)). Local runs load
`<state root>/gorgias/local/gorgias.duckdb`.
