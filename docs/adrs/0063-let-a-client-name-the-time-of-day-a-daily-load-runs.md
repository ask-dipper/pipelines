# 0063: Let a client name the time of day a daily load runs

Date: 2026-11-29

## Status

Accepted by the owner on 2026-11-29. Extended by
[0077](0077-pair-source-refreshes-with-described-audit-schedules.md), which also
lets a client name the time of day of a source's companion audit schedules.

## Context

[0040](0040-schedule-sources-by-lane.md) lets a client name how often a
source's load runs, but not when. A daily or weekly refresh starts somewhere
in the 06:00 hour of the reporting time zone, at a minute derived from the
schedule's name. 0040 said to add a setting when a client needed a specific
time. One does: a brand wants every daily load to run at midnight, so
yesterday's data is in before anyone looks, and Dipper could not move them
([0046](0046-tag-the-schedules-client-yaml-times.md) tags only the cadence).

## Decision

A `schedule` block may name the time of day a daily or weekly refresh starts.

```yaml
sources:
  shopify_sessions:
    schedule:
      refresh: daily
      at: "00:00"
```

- `at` is a time of day on the 24-hour clock, `HH:MM`, in the client's
  reporting time zone, the zone every schedule already runs in. A schedule
  has no zone of its own.
- `at` is quoted text. YAML reads an unquoted `18:30` as a number, so the
  parser refuses a value that is not text, and says to quote it.
- `at` is allowed only with a `daily` or `weekly` refresh; a faster cadence
  has no time of day, and naming one fails when `client.yaml` is parsed. A
  weekly run still falls on Sunday.
- Without `at`, nothing changes: the 06:00 hour and the derived minute.
- It applies to every `schedule` block: each source, each BigQuery and
  Snowflake connection, and each of the client's own pipes. Nightly and
  reconciliation schedules keep the toolkit's hours.
- The schedule that carries 0046's two tags carries a third,
  `analytics/time-setting`, the path of its `at`, such as
  `sources.shopify_sessions.schedule.at`, whether or not it is set.
  `contract.json` names it under `schedule_tags.time_setting`, and each
  block's JSON Schema describes `at`.

## Consequences

- A client, or a tool such as Dipper, can pick when a daily load runs, by
  one line of `client.yaml` and with no change when a source is added.
- Schedules given one time start together. Load jobs are serialized per
  resource and Dagster's queue takes them in turn, so they wait rather than
  overlap, but the last may finish well after the time named.
- A tool that changes a cadence from daily to a faster one must drop `at` in
  the same change, or the file fails to parse.
- The time is read in the reporting time zone. A tool that takes a time in
  another zone converts it, and a conversion holds only while both zones
  keep the same offset.
