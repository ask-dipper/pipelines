# 0072: Protect client models when dropping source staging

Date: 2026-12-02

## Status

Accepted. Extends [0061](0061-delete-data-through-named-jobs.md).

## Context

Once a toolkit model is disabled, a client model can use its physical name
through a dbt alias. Neither a name prefix nor a listing in the release
contract proves that the current client project no longer claims the relation.
Only the transformations location has dbt and the deployed client project.

## Decision

Keep one removal action, `source_drop`. When it would remove toolkit staging,
hold the same exclusive resource as dbt builds. Start a fresh parse-only
`dbt_staging_owners` run in the rules lane, which has a slot beside a warehouse
writer. Compare the release's exact staging names with the parsed project’s
non-toolkit relations in the destination catalog and staging schema, using
dbt's resolved aliases. Use the image project or the latest mounted client
commit, just as a normal build does. Do not accept a list of tables from the
caller or reuse a previous run's approval.

Before any deletion, refuse a conflict by naming the model and relation. Refuse
if the check is unavailable, the code location changes during the check, the
project or settings no longer match, or the source is no longer safe to remove.

## Consequences

Clients can reuse disabled toolkit names without losing their own tables.
Source removal can take an additional dbt parse and needs both code locations
available when the source owns staging. On refusal, raw data, loader state,
coverage, staging and materializations stay intact. Sources with no published
staging to remove do not need the project check.
