# 0077: Pair source refreshes with described audit schedules

Date: 2026-12-04

## Status

Accepted by the owner on 2026-12-04. Extends
[0040](0040-schedule-sources-by-lane.md),
[0046](0046-tag-the-schedules-client-yaml-times.md) and
[0063](0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md): fast
windowed refreshes split out a daily audit schedule, all companion audit
schedules carry human descriptions and contract tags, and clients may name
their time of day in `client.yaml`.
[0088](0088-turn-audit-schedules-on-with-their-refresh.md) amends the
starting state: an audit schedule starts running and follows its refresh.
[0089](0089-let-a-table-say-which-scheduled-run-reads-it.md) amends which
scheduled run reads a table: one `reads` field, and a windowed table may
wait for the weekly audit.

## Context

[0040](0040-schedule-sources-by-lane.md) anticipated companion nightly and
reconciliation runs alongside a client's `schedule.refresh`, while
[0046](0046-tag-the-schedules-client-yaml-times.md) and
[0063](0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md) tagged and
timed only the refresh schedule.

Two gaps follow from that split:

- **Fast windowed sources either repeat full lookbacks on every tick or hide
  them at midnight.** Most sub-daily windowed sources (`shopify_sessions`,
  `shopify_costs`, `shopify_store_credit_transactions`,
  `shopify_inventory_history`, `loop_returns`, `impact_radius`) reread their
  entire `rerun_days` window and daily snapshots on every tick, spending
  upstream API and query budgets needlessly and keeping throttled sources such
  as Meta Ads (`meta_ads_objects`, `meta_ads_insights`, `meta_ads_hourly`),
  Google Ads and TikTok Ads in the `daily` lane. The one exception,
  `shopify_orders`, hides its daily lookback and delete-pruning sweep inside
  the first post-midnight tick of `refresh_schedule`. That runs before
  day-grain upstreams settle the previous day, mixes fast ticks with heavy
  sweeps under one schedule, and gives clients no way to see or move when the
  sweep runs.
- **Existing companion schedules are invisible to clients and tools.** Four
  sources (`klaviyo`, `northbeam`, `postscript`, `rivo`) already register a
  second schedule (`<prefix>_weekly_schedule`) for slow snapshots or long
  late-data rereads. Those schedules have no human description, no contract
  tags, and no time-of-day setting, so an operator or a tool such as Dipper
  cannot explain what they do, move when they run, or keep them coupled with
  the source's refresh schedule.

The people operating a brand's schedules—often a first-hire analyst, an ops
lead or a managed-services team rather than a pipeline engineer—need a clear
model: keep data fresh on a chosen cadence, and periodically run the connector's
required audit, without authoring correctness mechanics or risking silent drift
from running narrow refreshes without their lookback or cleanup.

## Decision

### 1. Two schedule roles: refresh and audits

- Every scheduled source (and every scheduled pipe) keeps its primary
  **refresh** schedule (`<prefix>_refresh_schedule`), paced by
  `schedule.refresh` in `client.yaml`.
- When a windowed source runs faster than `daily` (`every_5_minutes`,
  `every_15_minutes` or `hourly`), its refresh narrows and the toolkit pairs it
  with a **daily audit** schedule (`<prefix>_daily_audit_schedule`):
  - **Refresh** selects only the source's windowed tables, skipping daily
    snapshots and delete-pruning sweeps. Timestamp-filtered sources read from
    `OVERLAP` (5 minutes) before the earliest `window_end` of the windowed
    tables' latest reads; day-grain sources read today only (`rerun_days = 0`).
    Standard partition recovery still closes out an incomplete prior partition,
    so the first tick after reporting-zone midnight finishes yesterday in one
    pass (using the overlap cursor on timestamp-filtered sources) and missed
    days recover up to the recovery cap.
  - **Daily audit** runs the full load a `daily` refresh would run: every
    non-weekly table (windowed tables—including windowed tables declared in
    `daily` that sub-daily refreshes skip—plus daily snapshots and pruning
    sweeps) over `[today - rerun_days, today]` (plus recovery), without a
    narrow read cursor. Without a client time, it runs in the `06:00` hour
    (`REFRESH_HOUR`) of the reporting time zone, at a minute derived from its
    name.
  - Pure snapshot sources (`shopify_products`, `shopify_inventory`, `okendo`,
    `google_sheets`) and client pipes replace or append on every run and have
    no daily audit.
  - When a windowed source runs `daily` or `weekly`, its refresh already runs
    the full lookback and daily snapshots, so no `daily_audit` schedule exists.
- When a source declares slow snapshot tables (`weekly`) or long late-data
  rereads (`weekly_rereads`), the toolkit pairs its refresh with a **weekly
  audit** schedule (`<prefix>_weekly_audit_schedule`, replacing
  `<prefix>_weekly_schedule`) whenever the source has a `schedule` block,
  regardless of `schedule.refresh`. Without a client time, it runs in the
  `01:00` hour on Sunday (`NIGHTLY_HOUR`) of the reporting time zone, at a
  minute derived from its name.
- **Queuing:** Refresh schedules still skip while any run of their job is
  active (`QUEUED`, `NOT_STARTED`, `STARTING`, `STARTED`, `CANCELING`). Both
  daily and weekly audit schedules queue behind an active run at background
  priority (`-5`) rather than skip, so frequent refresh ticks cannot starve an
  audit; while an audit is queued or running, the refresh skips until it
  finishes.
- Sources remain orchestrator-agnostic
  ([0058](0058-sources-are-orchestrator-agnostic.md)): narrow refreshes and
  audits live in the reference Dagster consumer (`kit.partitioned`) and source
  declarations, never inside source loaders.

### 2. Implicit in `client.yaml`, with optional time-of-day overrides

- Audits follow from the source and its `schedule.refresh` cadence; clients do
  not declare, invent or disable audits in `client.yaml`.
- A `schedule` block may include an optional `audits` mapping keyed by the
  audit slot (`daily`, `weekly`), each with an optional `at` (quoted `"HH:MM"`
  on the 24-hour clock in the reporting time zone, following
  [0063](0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md)):

```yaml
sources:
  meta_ads_insights:
    history_start: 2025-01-01
    schedule:
      refresh: hourly
      audits:
        daily:
          at: "04:00"
  klaviyo:
    history_start: 2025-01-01
    schedule:
      refresh: daily
      at: "05:00"
      audits:
        weekly:
          at: "02:00"
```

- `audits.daily` is allowed only when the source has a daily audit (a windowed
  source with `refresh` faster than `daily`); `audits.weekly` is allowed only
  when the source has a weekly audit. Naming an audit slot that does not apply
  fails `client.yaml` parsing, just as naming `schedule.at` on a sub-daily
  refresh fails under 0063. A weekly audit with `at` still runs on Sunday.
- Without `audits`, existing `client.yaml` files remain valid and use the
  toolkit's default hours and derived minutes.
- Each source's JSON Schema in `contract.json`
  ([0048](0048-publish-the-shape-of-each-source-block.md)) exposes only the
  audit slots valid for that source and cadence.

### 3. Plain-English descriptions and contract tags on every schedule

- Every schedule emitted by the toolkit sets a nonblank, short human-readable
  `description` on its Dagster `ScheduleDefinition` stating what it loads or
  checks (for example, `"Today's ad spend, impressions and conversions."`,
  `"Daily 7-day attribution lookback."` or
  `"Weekly segment membership and deleted-profile sweep."`). Package checks
  enforce that every schedule carries a nonblank description.
- Every schedule carries `analytics/schedule-role` with value `"refresh"`,
  `"daily_audit"` or `"weekly_audit"`. `contract.json` publishes this tag under
  `schedule_tags.role`.
- A `refresh` schedule keeps all three tags from 0046 and 0063
  (`analytics/cadence-setting`, `analytics/cadences`, `analytics/time-setting`).
- An audit schedule (`daily_audit` or `weekly_audit`) carries
  `analytics/schedule-role` and `analytics/time-setting` (such as
  `sources.meta_ads_insights.schedule.audits.daily.at` or
  `sources.klaviyo.schedule.audits.weekly.at`), and neither
  `analytics/cadence-setting` nor `analytics/cadences`, since the toolkit owns
  its cadence.
- All schedules for a source target the same load job (`job_name`). A tool such
  as Dipper groups schedules by job, presents one freshness control with its
  companion audit rows and descriptions, toggles a job's refresh and audit
  schedules together so narrow refreshes do not run without their audit, starts
  a newly materialized `daily_audit` schedule when moving a running source from
  `daily` to a faster cadence, and drops `audits.daily` when moving from a
  faster cadence to `daily` or `weekly`.
- Schedules still start `STOPPED` in Dagster (0040).

## Consequences

- Fast windowed sources stop rereading multi-day lookbacks and daily snapshots
  on every tick, cutting load on already-fast sources (`shopify_sessions`,
  `shopify_costs`, `shopify_store_credit_transactions`,
  `shopify_inventory_history`, `loop_returns`, `impact_radius`) and unlocking
  `hourly` lanes for API-throttled sources such as `meta_ads_objects`,
  `meta_ads_insights` (and, after checking account quota, `meta_ads_hourly`),
  `google_ads`, `tiktok_ads`, `shopify_customers`, `shopify_discounts` and
  `gorgias`.
- `shopify_orders` drops its special-case post-midnight full run; its daily
  lookback and `order_ids` prune move onto `shopify_orders_daily_audit_schedule`
  at a visible, movable settled hour.
- Daily lookbacks and weekly sweeps share one mechanism, one `client.yaml`
  shape and plain-English descriptions readable in both Dagster and Dipper.
- Renaming `<prefix>_weekly_schedule` to `<prefix>_weekly_audit_schedule` and
  adding `<prefix>_daily_audit_schedule` for existing sub-daily windowed
  sources means upgrading clients will see new or renamed audit schedules start
  `STOPPED` in Dagster until enabled; the release `CHANGELOG.md` will state
  this upgrade step.
- Consumers reading `analytics/time-setting` can no longer assume every
  schedule carrying it also carries `analytics/cadence-setting`; they inspect
  `analytics/schedule-role` instead. Coordinate a companion Dipper update
  alongside implementation, and check under
  [0076](0076-reserve-major-versions-for-shape-changes.md) whether existing
  consumer behavior treats audit schedules carrying `analytics/time-setting` as
  a breaking shape change when cutting the release.
- Source coverage ([0041](0041-publish-source-coverage-from-ingestion.md)) is
  unchanged: pruning snapshots and weekly tables do not hold coverage back,
  while non-pruning daily snapshots hold coverage at their last read until the
  daily audit runs.
- Changing an audit's cadence (for example, slowing a daily audit to weekly),
  user-defined custom schedules and one-click manual audit runs remain out of
  scope until a real client needs them.

## Alternatives considered

- **Keep one schedule (`refresh_schedule`) and upgrade `incremental=True` with
  a settled audit hour.** Guarantees refresh and daily audit cannot drift out
  of sync in Dagster without consumer coupling. Rejected because weekly sweeps
  (`klaviyo`, `northbeam`, `postscript`, `rivo`) still need a second schedule,
  fast ticks and heavy daily sweeps stay mixed in one schedule's run history,
  and the daily audit cannot carry its own description and `at` time cleanly.
- **Use a singular `schedule.audit.at` instead of `schedule.audits.<slot>.at`.**
  Shorter when a source has one audit. Rejected because a source with both a
  sub-daily refresh and a weekly sweep (such as `postscript` if moved to
  `hourly`) would have two audits colliding on one `time-setting` path, and
  `audits.daily` / `audits.weekly` states the audit's cadence plainly when
  reading `client.yaml` by hand.
- **Let clients author or list schedules explicitly in `client.yaml`.** Offers
  flexibility for bespoke crons or custom lookback depths. Rejected because
  decoupling narrow refreshes from required audits invites silent attribution
  drift and missed delete pruning, and pushes connector correctness rules into
  consumers such as Dipper.
