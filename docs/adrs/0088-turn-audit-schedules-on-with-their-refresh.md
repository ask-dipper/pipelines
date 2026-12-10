# 0088: Turn audit schedules on with their refresh

Date: 2026-12-10

## Status

Accepted by the owner on 2026-12-10. Amends
[0077](0077-pair-source-refreshes-with-described-audit-schedules.md), under
which an audit schedule started stopped, a consumer turned a job's refresh
and audit schedules on together, and the changelog told an upgrading client
to start each new one. [0040](0040-schedule-sources-by-lane.md) still holds
for a refresh schedule: it starts stopped.

## Context

An audit is not optional. A narrow refresh without its daily audit never
rereads the look-back, and a source without its weekly audit keeps records
that were deleted upstream (`shopify_orders`, `shopify_customers`,
`shopify_discounts`, `meta_ads_objects`) and never rereads late data
(`meta_ads_breakdowns`, `impact_radius`, `northbeam`, `rivo`).

Under 0077 each audit schedule was a second and third switch. A person
running Pipelines alone turned on a source's refresh in Dagster and had to
know to turn on its audits too; nothing said so but the source guide. A
release that added an audit schedule to a source already running left it off
until someone read the changelog. 0077 gave the coupling to the consumer, so
every consumer had to build it, and Pipelines alone had none.

## Decision

- **A source has one switch: its refresh schedule.** It starts stopped, and a
  person or a tool turns it on.
- **An audit schedule starts running** (`default_status` `RUNNING`) **and
  follows the refresh.** Each audit tick first looks for the refresh schedule
  of its job among the schedules turned on in the Dagster instance. While the
  refresh is off the tick skips, saying `<prefix>_refresh_schedule is off`.
  While it is on the audit runs as 0077 describes.
- The rule is the same for every source and both audit slots. It is neither
  a setting in `client.yaml` nor a field a source declares.
- An audit schedule can still be stopped by hand in Dagster. A stopped one
  stays stopped until someone starts it or resets it to its default.

## Consequences

- Turning a source on, or adding a faster cadence or a release that gives it
  a new audit schedule, needs no second step. A new audit schedule on a
  running source runs at its next tick.
- Turning the refresh off stops the audits too, so a paused source makes no
  request upstream.
- Dagster shows an audit schedule as running while its source is off; its
  ticks are skips that name the reason. A consumer that reads "is this source
  on" from schedule state reads the refresh schedule
  (`analytics/schedule-role` `refresh`), not any schedule of the job.
- A consumer no longer has to toggle audits with the refresh, or start a new
  `daily_audit` schedule when a running source moves to a faster cadence.
  Doing so still works: a start is a no-op, and a stop it made stays until it
  starts the schedule again.
- An audit schedule that someone stopped by hand before upgrading stays
  stopped. One nobody touched has no stored state and takes the new default.
- The audit tick reads schedule state through Dagster's instance by schedule
  name. Names are unique within the ingestion code location, where a prefix
  names the source or connection.

## Alternatives considered

- **Start audit schedules running, with no check of the refresh.** One line.
  Rejected because a source with a `schedule` block whose refresh nobody
  turned on would still load once a day or week, against 0040.
- **Fold the audits into the refresh schedule.** One schedule cannot drift.
  Rejected in 0077 for reasons that still hold: an audit needs its own
  description, time of day and place in the run history.
- **Start the refresh schedule running too.** A `schedule` block would then
  be the switch. Rejected because a first load is a backfill a person runs
  before the schedule, and 0040 keeps that step theirs.
- **Leave it to the consumer**, as 0077 did. Rejected because Pipelines alone
  then silently skips required work.
