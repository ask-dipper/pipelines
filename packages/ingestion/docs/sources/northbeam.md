# Northbeam
`analytics_ingestion.northbeam` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
for Northbeam's attributed ad performance. The code location registers it
when `client.yaml` lists `northbeam`.

## What it loads

Dataset `raw_northbeam`:

| Table | Content | Kind |
| --- | --- | --- |
| `sales` | Spend, impressions, visits, attributed orders and revenue per ad and day, for every attribution model: cash, and accrual over 1 and 7 days | Windowed on `date`; a day read again replaces all of its rows |
| `sales_long_windows` | The same columns for accrual over 14, 30 and 90 days | Windowed on `date`; a day read again replaces all of its rows |

One row is a day, campaign, ad set, ad, traffic kind, platform, accounting
mode, attribution model and attribution window. Northbeam reports traffic
from no ad platform too: email, SMS, organic and referrals carry their UTM
values in the campaign, ad set and ad names, empty ids, and a `platform`
that is their UTM medium and source as JSON text. Every value stays text as
Northbeam writes it (`2004.4100000000003`, empty for none) except `date`;
staging gives each its type. The two tables are split only so the long
windows can be reread far back less often; staging unions them.

Spend, impressions and visits repeat on every mode, model and window of an
ad's day. Sum them over one of each, never over all rows.

## How it reads

`source.windowed(time_zone)` is the source. A window `[start, end)` reads
every day it touches in the reporting time zone, which should be the
Northbeam account's (Settings > Profile). Each table is one sales
attribution export of `https://api.northbeam.io/v1/exports/data-export`, at
ad level, daily, with `export_aggregation: DATE`:

1. `GET /attribution-models` lists the account's enabled models.
2. `POST /data-export` asks for those models, the table's accounting modes
   and accrual windows in `EXPORTS` and the metrics in `METRICS`, each
   labelled with its column name. `period_ending_at` is the
   last second of the last day, because Northbeam includes the day it falls
   on.
3. `GET /data-export/result/<id>` is polled every 5 seconds, for up to 30
   minutes, until `SUCCESS`.
4. Each CSV file it links to, on Google Cloud Storage, is streamed without
   the API key. Its header must equal the declared columns, and every row's
   day must be in the window, or the load fails. The source adds each row's
   `attribution_model_id` from the model list, since the export names models.
   It keeps only rows of the modes and windows the table asked for:
   Northbeam sends cash rows to an accrual-only export too.

Northbeam fills revenue in a different metric per mode: cash rows carry it
in `rev` and `revFt` (`revenue`, `revenue_first_time`), accrual rows in
`revAttributed` and `revAttributedFt` (`revenue_attributed`,
`revenue_attributed_first_time`); the other pair is empty. Both are read,
and staging takes whichever the row has. Orders (`txns`, `txnsFt`) are
filled in both modes. A refused export fails with Northbeam's own reason,
such as a 422 listing the windows it accepts.

Each table merges with dlt's delete-insert on `date`: every row of each day
in the load replaces every older row of that day in that table. An export's
rows are unique on the key, so the merge is told they are deduplicated and
skips the deduplicating window function, which a long reread of these
wide rows may not fit in memory for. Any caller loads it with
`kit.windowed.load(windowed(zone), env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor. Errors name a file's path, never its
signed query.

## Restatements and deletes

Northbeam reprocesses its attribution several times a day, and accrual
credits an order to the day of its touchpoint, so a day's accrual revenue
grows for as long as its window. A row Northbeam stops reporting, such as
a deleted ad's, has no delete feed. Both are handled by rereading days:
the whole day is replaced, so restated numbers take the new value and a
row Northbeam dropped leaves raw with the reread. `LATE_DAYS`, each table's
longest window (7 for `sales`, 90 for `sales_long_windows`), is how far
back a caller rereads it. A day that Northbeam returns empty
keeps its older rows; a live day always has rows.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/northbeam/sales` and `raw/northbeam/sales_long_windows` are
  daily-partitioned in the client's reporting time zone, from
  `history_start` through today. A backfill reads up to seven days per run,
  as one export per table.
- `northbeam_load` is startable by hand for any days and either table. A
  failed window is retried twice.
- A `schedule` block adds two schedules, stopped at first.
  `northbeam_refresh_schedule` reads both tables for today and the 7 days
  before it. `northbeam_weekly_schedule`, early each Sunday, reads
  `sales_long_windows` for today and the 96 days before it: 90 for the
  window and 6 more, so every day is read once after its 90-day window has
  closed, whichever weekday it falls on. That run is about 3.4 million rows
  on Lola's account; rereading 90 days on every refresh would be that much
  every day.

Another orchestrator can call the same `load` with its own windows.

## Settings

In `client.yaml`, under `sources.northbeam`:

- `history_start`: the first day, `YYYY-MM-DD`, in the Northbeam account's
  time zone.
- `schedule.refresh`: optional; `daily` or `weekly`.

`northbeam.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `api_key` and
`client_id` ([credentials](../credentials/northbeam.md)). Local runs load
`<state root>/northbeam/local/northbeam.duckdb`.

## Known limits

- Only the sales attribution export. Northbeam's orders export writes only
  into a customer's own S3 or GCS bucket, which Northbeam must be able to
  reach, and touchpoint exports exist only as scheduled exports in its UI.
- The metrics are a fixed list of additive measures. Ratios such as ROAS
  and CAC are left to models, which divide the sums.
- Breakdowns (Northbeam's category, targeting and similar groupings) are
  not read.
- Between Sundays, the 14, 30 and 90 day numbers of days more than a week
  old lag by up to a week. Rerun `sales_long_windows` for those days by hand
  for a fresher figure.
- Northbeam's other windows (3 and 60 days) and hourly granularity are not
  read.
- Northbeam returns only the accrual windows turned on in the account's
  attribution settings, and accepts a request for any other without an
  error. On 2026-11-27 Lola's account had 1, 7 and 30 days, so
  `sales_long_windows` held 30 days only until 14 and 90 were turned on.

## Checked live

On 2026-11-27 exports against Lola's account took about six seconds each.
A day is about 32,000 rows with six models, cash and accrual windows of 1
and 7 days, about 9 MB of uncompressed CSV. Exporting a day again returned
identical rows. Dates are plain account-time-zone days. `rev` is empty, not
zero, on rows with no attributed revenue; spend is never empty. Cash rows
have the window `lifetime`. Northbeam processes data about every six hours
(`/pipeline-processing`).
