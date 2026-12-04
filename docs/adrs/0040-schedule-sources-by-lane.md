# 0040: Schedule sources by lane

Date: 2026-11-15

## Status

Accepted by the owner on 2026-11-15. Extended by
[0063](0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md), which
lets a client name a daily or weekly refresh's time of day, and by
[0077](0077-pair-source-refreshes-with-described-audit-schedules.md), which splits
fast windowed refreshes from described, time-configurable audit schedules.

## Context

[0030](0030-ship-a-toolkit-with-one-deployment-per-client.md) says the toolkit
contains no client-specific schedules, and
[0039](0039-focus-the-toolkit-on-source-pipelines.md) says each source runs on
a schedule a client can change. The code did otherwise. Every schedulable
source carried its own default cron expressions: orders every five minutes,
products hourly at :05, inventory hourly at :15, discounts at 02:15, the
customer reconciliation at 04:30, ads at 06:00 and so on. A `schedule` block
in `client.yaml` turned those times on, and `schedule.refresh` could replace
one of them with another cron expression.

Those expressions mixed two things:

- What the load can tolerate: its cost, and the source's rate limits. This is
  a property of the pipeline.
- When a brand wants it to run. This is a client's decision, and the toolkit
  has no client yet to base it on.

Eighteen hand-picked times read as settled decisions about a business nobody
has described. They also hid the useful part. "Orders can run every few
minutes" and "a full Klaviyo sweep should not run more than daily" were only
visible as minute fields.

## Decision

The toolkit names no source's schedule. It gives each schedulable source a
**lane**, and the client names a **cadence**.

- A cadence is how often a load runs: `every_5_minutes`, `every_15_minutes`,
  `hourly`, `daily` or `weekly`. `schedule.refresh` takes a cadence, not a
  cron expression, and a `schedule` block requires it. There is no default.
- A lane is the fastest cadence a source's load can run at for most brands:
  `sub_hourly`, `hourly`, `daily` or `weekly`. It is a floor. A client may
  name the lane's fastest cadence or any slower one. A faster one fails when
  `client.yaml` is parsed.
- Each lane is recorded once, beside the client configuration, with a
  one-line reason. A lane is an estimate from the load's cost and the
  source's limits. It is not a measurement across brands and makes no
  freshness promise.
- A source with no lane has no schedule and runs by hand. A source gets a
  lane when its load is known to be safe to repeat unattended.

Lanes on 2026-11-15:

| Lane | Sources |
| --- | --- |
| `sub_hourly` | Shopify orders, Shopify customers, Google Sheets |
| `hourly` | Shopify products, Shopify inventory, Shopify sessions |
| `daily` | Shopify landing pages, Shopify discounts, Klaviyo, Google Ads, Meta Ads, TikTok Ads, GA4, BigQuery connections |
| None | Loop Returns, Impact Radius |

Some sources have further scheduled runs that the client does not set,
because they follow from how the source loads: a nightly lookback or sweep,
and a reconciliation. A nightly run is daily. A reconciliation is daily or
weekly, stated per source with its reason; customers reconcile daily so that
a confirmed deletion leaves raw within a day.

The toolkit turns a cadence into a cron expression by one rule:

- Daily and weekly refreshes run in the 06:00 hour of the reporting time
  zone, nightly loads in the 01:00 hour and reconciliations in the 04:00
  hour. Weekly runs fall on Sunday. These three hours keep a reconciliation
  after the nightly load it checks, and a daily refresh after sources have
  settled the previous day.
- The minute is a stable offset derived from the schedule's name, so
  schedules at one cadence do not all start together.

Schedules still start stopped and follow the reporting time zone.

## Consequences

- A client states how often each source runs, so nothing runs on a time the
  toolkit invented. Turning a schedule on now takes one more line.
- A new source needs a lane and a reason, not a cron expression.
- A client cannot ask for a cadence faster than the lane, or for a specific
  time of day. When a real client needs either, change the lane with
  evidence, or add a setting, in a new record.
- The three hours and the Sunday are still toolkit choices. They are three
  choices for the whole toolkit instead of one per source.
- Derived minutes are not memorable. Dagster shows each schedule's cron
  expression.
- Google Sheets can now be scheduled; each scheduled run appends another
  capture of every tab.
- Sessions sit in the hourly lane and landing pages in the daily lane,
  following their previous defaults. Klaviyo stays daily while every run is
  a full sweep.
