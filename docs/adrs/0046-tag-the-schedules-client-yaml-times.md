# 0046: Tag the schedules client.yaml times

Date: 2026-11-21

## Status

Accepted by the owner on 2026-11-21.
Extended by [0063](0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md), which tags the configurable time of day as well as cadence, and by [0077](0077-pair-source-refreshes-with-described-audit-schedules.md), which adds `analytics/schedule-role` and tags audit schedules with their time setting.

## Context

[0040](0040-schedule-sources-by-lane.md) lets a client name each source's
cadence in `client.yaml`, no faster than the source's lane. Dipper, which
already lists and starts loads through Dagster's API
([0042](0042-ship-a-contract-with-each-release.md)), will let a person change
that cadence: it edits the one setting, commits `client.yaml` to the client
repository and asks Dagster to reload the code location.

To do that, a tool needs to know which schedule a setting times, where the
setting is in `client.yaml`, and which cadences it may write. Matching
schedule names to sources, or copying the lanes, would tie the tool to the
toolkit's internals and go stale when a source or a lane changes.

## Decision

The schedule whose cadence `client.yaml` sets carries two schedule tags:

| Tag | Value |
| --- | --- |
| `analytics/cadence-setting` | The setting's path, such as `sources.shopify_orders.schedule.refresh` or `sources.bigquery.<connection>.schedule.refresh` |
| `analytics/cadences` | The cadences the source's lane allows, fastest first, separated by spaces |

- Nightly and reconciliation schedules run at times the toolkit sets and carry
  neither tag.
- The schedules run through an evaluation function, so the tags annotate the
  schedule and are not copied to its runs.
- The tag names are in `contract.json` under `schedule_tags`.

## Consequences

- A tool can change a cadence from Dagster's API and `client.yaml` alone, and
  a new source or lane reaches it with no change to the tool.
- A cadence the tags allow still fails when `client.yaml` is parsed if the
  lanes changed in between; the toolkit's own check stays the authority.
- Code locations run `dagster code-server start`, not `dagster api grpc`. Only
  a code server loads its definitions again when asked to reload, so a
  committed `client.yaml` takes effect without restarting the container, as
  long as the file the container mounts is the one the commit changed. A
  reload keeps each schedule switched on or off as it was.
