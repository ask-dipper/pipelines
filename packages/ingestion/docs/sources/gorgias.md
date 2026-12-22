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
| `satisfaction_surveys` | Satisfaction (CSAT) surveys and their scores | Windowed on `created_datetime`, merged on `id` |
| `users` | Agents, admins and bots | Snapshot |
| `teams` | Teams of users | Snapshot |
| `tags` | Ticket tags | Snapshot |

Each table keeps only the columns declared in `gorgias.tables`. A field of
an object in a record is a column named with `__`, such as
`customer__email`; a list, such as a ticket's `tags`, or an object Gorgias
shapes by channel or integration stays one JSON column. Values keep
Gorgias's JSON types, and times are UTC. A message keeps its plain-text
body; its HTML copy, headers and signature are not loaded. An event keeps
only the details staging uses (a survey answer's score and comment, and the
record a merge merged away), not its whole `data`: a ticket-merged event's
holds the merged ticket and its customer in full. A field Gorgias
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
- **Tickets, messages, customers and surveys** have no time filter. Each is
  listed newest first by the time it is windowed on
  (`order_by=<field>:desc`), starting at the window's end, and dlt's
  incremental, bounded by the window, keeps the rows in it and stops at the
  first row older than the window's start. Gorgias pages by keyset: its
  `meta.next_cursor` is base64 JSON `["next", <sort value>, <id>]`, and the
  first request sends one built for the window's end (`source.before`), so
  any window, however old, reads only its own pages. The cursor's format is
  not documented. If Gorgias stops reading it, a read either fails or starts
  at the top of the list, slower but loading the same rows.
- **Snapshots** ignore the window.
- **Rate limit.** Gorgias allows 40 requests per 20 seconds. Each read spaces
  attempts at least 625 ms apart, including retries. A 429 or reported account
  usage of at least 75% pauses requests for five seconds. A longer `Retry-After`
  still applies. Separate reads do not share a timer.

## Deletes and merges

Gorgias deletes a ticket or customer only by merging it into another: each
`ticket-merged` or `customer-merged` event names the record that survives
(`object_id`) and the one merged away, and Gorgias also records a delete of
the merged-away one. In the busiest month probed, every delete was a merge,
and a survivor was sometimes merged again later.

`stg_gorgias__merges` follows each chain to its last survivor. Staging
leaves out merged-away tickets and customers, points a message, survey or
ticket at the ticket or customer it merged into (a message keeps
`original_ticket_id`), and also leaves out a message a
`ticket-message-deleted` event names or that has a `deleted_datetime`. Raw
keeps everything. A trashed ticket is still listed: it stays, with
`trashed_datetime` and staging's `is_trashed`. Snapshots drop what Gorgias
no longer lists; staging also leaves out a tag with a `deleted_datetime`.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/gorgias/tickets`, `raw/gorgias/messages`, `raw/gorgias/customers`,
  `raw/gorgias/events` and `raw/gorgias/satisfaction_surveys` are
  daily-partitioned in the client's reporting time zone, from
  `history_start` through today. Today's partition reads up to the moment
  its run starts.
- `raw/gorgias/users`, `raw/gorgias/teams` and `raw/gorgias/tags` are
  unpartitioned; every run that includes them reads them in full.
- `gorgias_load` is startable by hand for any tables and days, and is
  serialized on the `gorgias` exclusive-resource tag. A failed window is
  retried twice.
- A `schedule` block adds `gorgias_refresh_schedule`, stopped at first, skipping
  while a run of the job is active. At `hourly`, it runs an incremental
  refresh of today's updated tickets, messages, customers, and events (plus
  any recoverable gap) from five minutes before the end of that day's last
  read, and pairs with `gorgias_daily_audit_schedule`, which queues behind
  active loads once a day to reload `users`, `teams`, and `tags` and reread
  yesterday and today (including `satisfaction_surveys`). At `daily` or
  `weekly`, the refresh loads everything together with no daily audit schedule.
- A first load is a Dagster backfill of the days you want, one run per day.
  In November 2026 a busy helpdesk's day (about 65,000 events, 7,000
  messages, 5,000 customers and 2,500 tickets updated) read in some five
  minutes, most of it events.
- Coverage (`gorgias` in `pipelines.coverage`) moves to a window's end once
  every dated table has every earlier day and every snapshot was read since.

Another orchestrator can call the same `load` with its own windows.

## Known limits

- A survey is created when its ticket closes, sent about a week later and
  answered, if ever, up to about three weeks after creation, with no update
  time to read changes by. Its row is read by creation day; staging takes
  the send time from the latest `satisfaction-survey-sent` event and the
  score, comment and answer time from the latest
  `satisfaction-survey-responded` event.
- A message edited after it was sent, which Gorgias allows for failed
  sends, is seen only when a later read of its creation day picks it up.
- A ticket updated while a read pages past it moves to the top of the list;
  the read of its new update time picks it up.

## Settings

In `client.yaml`, under `sources.gorgias`:

- `history_start`: the first day of tickets, messages, customers and
  events, `YYYY-MM-DD`, in the reporting time zone.
- `schedule.refresh`: optional; `hourly`, `daily`, or `weekly`.
- `schedule.audits.daily.at`: optional quoted `"HH:MM"` time of day for
  `gorgias_daily_audit_schedule` when `schedule.refresh` is `hourly`.

`gorgias.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `domain`, `email`
and `api_key` ([credentials](../credentials/gorgias.md)). Local runs load
`<state root>/gorgias/local/gorgias.duckdb`.
