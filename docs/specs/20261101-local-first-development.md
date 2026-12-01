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

The local stack stores the working database and ingestion state in named
Docker volumes scoped to its Compose project. `scripts/platform` derives the
local project name from the checkout's folder name. If two folders have the
same name, set a distinct `ANALYTICS_PROJECT` for each. Use separate ports
and never share writable files between stacks. Keep secrets and data out of images.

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
the documented upgrade from the client's pinned release, publication, failure and
concurrency checks, persistent-reader and access-denial checks, the approved
personal-data boundaries, and intended-user access. Budget and target each live
run, and never mark these checks passed because local development succeeded.
