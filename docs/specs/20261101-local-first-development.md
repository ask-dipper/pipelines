# Local-first single-user analytics development

Date: 2026-11-01\
Status: Reduced on 2026-11-23 to what stays in force. It implements
[ADR 0028](../adrs/0028-develop-locally-before-shared-snowflake-release.md).
The local Cube serving command, the orders marts and the publication mechanism
it first described were removed in [Roadmap](../../ROADMAP.md) Phase 1 and by
[ADR 0039](../adrs/0039-focus-the-toolkit-on-source-pipelines.md); marts are
built in place under [ADR 0037](../adrs/0037-build-marts-in-place-in-the-serving-warehouse.md).
Git history keeps the full text.

## Each worktree owns its files

Each worktree selects explicit absolute paths to its own working database and
ingestion state. There is no automatic shared default file across branches, no
hard link to another branch's writable database, and no implicit path outside
the selected worktree data directory. Secrets and data stay ignored and outside
images. Give each stack distinct ports and a distinct Compose project.

To copy a development database: stop its writers and readers, checkpoint it,
close every handle, and copy it to a new destination; never overwrite another
branch's file or copy a live WAL. Reopen and validate the copy before use.
Copying a database is not proof that its source is complete. Destination and
pipeline state must agree before ingestion resumes; never share a dlt
checkpoint between branches.

The working file may hold raw and restricted data. Do not mount it, or its
parent directory, into any reader that the contract does not allow.

## Before shared Snowflake use

Local results never count as Snowflake acceptance. Before a shared Snowflake
environment serves users, separately run: adapter type and value parity,
compatibility with the actual previous release, publication, failure and
concurrency checks, persistent-reader and access-denial checks, the approved
personal-data boundaries, and intended-user access. Budget and target each live
run, and never mark these checks passed because local development succeeded.
