# Delivery policy

Deliver reliable, configurable pipelines for common direct-to-consumer (D2C)
sources: each source loads, recovers from failure, lands in staging models and
runs on a schedule for at least one client. The toolkit does not own metrics,
dashboards or business-question marts
([ADR 0039](adrs/0039-focus-the-toolkit-on-source-pipelines.md)); clients build
those on top. About 20 reliable sources is a coverage target, not the
definition of success.

This policy owns delivery and acceptance. [Engineering standards](../engineering-standards.md)
own technical requirements. Use whichever issue tracker your team prefers;
GitHub Issues works well. "Issue" below means an item in that tracker.

## Current focus: raw reliable and staged

Set by the owner on 2026-11-12 and widened on 2026-11-16; the
[roadmap](../ROADMAP.md) names the active work. Until the owner changes it:

- Work targets the **Raw reliable** and **Staged** stages: dlt loading with
  Dagster assets, schedules and recovery, then staging models. The Running
  and Accepted stages are paused.
- Both stages are shown on local DuckDB with offline fixtures, plus a read
  against the live source where credentials exist. No serving warehouse or
  mart is required, so the Snowflake half of Staged waits with Phase 3.
- A source issue closes at Staged and records the stages it leaves open.
  Those stages get their own issues when the pause ends.
- Raw coverage of a source can be comprehensive. Staging and anything built on
  it still start from the entities common D2C questions use.
- New pipelines keep using the shared ingestion target and `client.yaml`, so
  the paused stages need no rework.

## Plan around sources

- Use one parent issue per source system, such as Klaviyo or Meta Ads. Its
  outcome is that a client can switch the source on in `client.yaml` and rely
  on its raw tables and staging models.
- Use sub-issues for independently verifiable work, such as a new entity or
  incremental loading. Small steps can remain a checklist; do not create
  tickets for every action.
- Track shared platform work once and link it as a dependency of each affected
  source. Reuse existing issues instead of duplicating them.
- Name the entities and history each source needs, and refine them as the work
  shows what is needed. When an issue asks for comprehensive raw coverage,
  list every entity the API offers and record a reason for each one left out.
  Otherwise start with the entities common D2C questions use.
- Keep fixes and necessary platform work as concrete issues. State the
  reliability problem or risk they address.

Use this outline for a source issue:

```text
Source and first client:
Entities and history:
Keys, cursor, updates and deletions:
Lane:
Acceptance evidence:
Sub-issues:
```

Fill in what is known and mark the rest "Not yet agreed". Work can start before
every field is settled; settle them before acceptance. Record acceptance
results in the issue, including the environment and any known coverage limits.

## Schedules, not freshness targets

Each source runs on a schedule that the client sets in `client.yaml`. The
toolkit sets no schedule of its own: it gives each source a lane, the fastest
cadence its load can run at for most brands, with the reason for it
([ADR 0040](adrs/0040-schedule-sources-by-lane.md)). The toolkit sets no
freshness targets or guarantees. A client sets them later, when
a business relies on the data and can say how old it may be. Build pipelines to
be efficient, so they can run often and cheaply, but do not design them around
a particular freshness promise.

## Definition of done

| Stage | Required evidence |
| --- | --- |
| Raw reliable | Required history and entities load; keys, updates, deletions, and coverage limits are defined; failed loads can recover; offline fixtures cover pagination, nested data and recovery. |
| Staged | Staging models rename, type and key the raw data, with descriptions and personal-data classification; required tests pass on DuckDB and Snowflake. |
| Running | The source runs on its schedule in a client's warehouse, and failed runs alert the operator. |
| Accepted | The operator confirms the source meets its issue's scope, with evidence linked in the issue. |

Apply the technical checks in engineering standards; these stages do not
replace or weaken them. A merged connector is not a running source.

Work can be checked first in local DuckDB under
[ADR 0028](adrs/0028-develop-locally-before-shared-snowflake-release.md). Local
results never prove the client's DuckLake or Snowflake warehouse
([ADR 0038](adrs/0038-serve-each-client-from-ducklake-or-snowflake.md)); a
source is running only when it runs in a client's own deployment.

A sub-issue can finish when its own acceptance checks pass. The parent remains
open until all stages are complete, or until Staged while the
[current focus](#current-focus-raw-reliable-and-staged) applies. Mark a stage not applicable only with a
stated reason. Applicable PRs must merge before the associated issue is Done;
checked but unmerged work remains In Review.

## Keep focus

- Keep one source in active delivery and one next source in preparation.
  Preparation covers access, API discovery and entity scope, not a second
  implementation stream.
- Parallelize independent tasks within the active source and preparation work.
- New requests enter the backlog or explicitly replace a current priority.
  They do not silently expand active scope.
- When urgent reliability or security work interrupts delivery, record the
  reason, the paused source, and the condition for resuming it.
- Review weekly: what became reliable, what blocks it, what stops or moves
  later, and whether the next source is ready.

## Keep the implementation simple

- Load only the entities a source issue names. Record a reason for exceptions,
  such as preserving history before a source removes it.
- Reuse the stage checklist and established source patterns. Keep
  source-specific exceptions local.
- Add shared abstractions only when repeated concrete needs justify them.
- Add infrastructure only for a current delivery blocker or a concrete risk.
- Keep business rules out of staging models; they belong in a client's marts.
- Keep accepted architecture choices stable unless new evidence warrants review.
  Simplicity does not waive correctness, security, or recovery requirements.

## Track progress once

The issue tracker owns priorities, progress, blockers, and acceptance evidence.
Repository documentation owns durable behavior, contracts, and procedures. Do
not maintain parallel status reports in repository files or a spreadsheet.

Keep a source coverage table in one tracker document. Link to it from other
projects rather than copying it. Add known sources as their scope is assessed;
do not create placeholder tickets solely to reach 20.

| Source | Now / next / later | Entities and history | Access ready | Raw reliable | Staged | Running | Owner and blocker |
| --- | --- | --- | --- | --- | --- | --- | --- |

Count each source system once for coverage, not each table or connector job.
State the accepted scope and any gaps.

At the weekly review, check reliable-source coverage against the target, and
elapsed time from starting a source to acceptance. Review failed runs and
manual recovery work alongside these indicators. Do not use closed-ticket
counts as a substitute for running sources.
