# Analytics Platform agent instructions

Paths in this guide are relative to the repository root. Read the scoped
`AGENTS.md` in each folder you work in; scoped instructions supplement this guide.

## Repository context

This monorepo contains dlt ingestion, dbt Core transformations and Dagster
orchestration, using Snowflake and local DuckDB targets.
Read `README.md`, `engineering-standards.md`, and the relevant accepted records
in `docs/adrs/` before changing a component. Accepted ADRs and engineering
standards define the direction.
Verify implementation in source and configuration rather than assuming an
accepted decision or a scaffolding README describes completed functionality.

## Current stage: no deployments, one consumer

Nothing is deployed to a server. The platform runs locally, in Docker on a
developer machine. One system depends on it there:
[Dipper](https://github.com/ask-dipper/dipper) drives a client's loads,
schedules, pipes and dbt checks through Dagster. It reads `contract.json`, the
tags on jobs, schedules and runs, and the job names. A change to any of those
needs the matching Dipper change, and Dipper's end-to-end check (`pnpm e2e` in
Dipper) before it merges.

- Make breaking changes freely when they produce a simpler design. Do not keep
  shims, fallbacks, deprecated paths or migration windows for existing users.
- Prefer strict, uniform checks. A failing check costs a local rerun, not an
  outage.
- Keep building the release and compatibility safeguards that
  accepted ADRs describe; they are part of the product. Do not weaken a design
  to protect current behavior or data.
- Current focus is raw data pipelines and their staging models: dlt loading
  with Dagster assets and schedules, staging, and the records readers rely
  on, proven on local DuckDB. Server deployment is paused, and the reporting
  layer lives in Dipper (ADR 0039); keep `client.yaml` and the warehouse
  choice working. See the
  [roadmap](../ROADMAP.md#current-focus-raw-data-pipelines-and-their-staging).
- Update this section when the first shared deployment exists.

## Folder guidance

| Folder | Responsibility |
| --- | --- |
| `packages/` | Independently buildable components and dependency boundaries |
| `packages/ingestion/` | Source extraction, loading, state, and recovery |
| `packages/transformations/` | dbt project, models, tests, and published marts |
| `packages/client-config/` | `client.yaml` parsing, cadence lanes, and shared run tags |
| `examples/sample-client/` | The template client repository |
| `deploy/` | Deployment configuration and runtime topology |
| `deploy/dagster/` | Control-plane configuration and code-location registration |
| `deploy/compose/` | Container builds and environment-specific service wiring |
| `docs/` | Architecture decisions and specifications |
| `docs/adrs/` | Architectural decisions and their index |
| `docs/specs/` | Implementation specifications as they are introduced |
| `scripts/` | Shared validation and container helpers |

## Working and validating changes

- Preserve unrelated work in the checkout and keep changes scoped to the request.
- Keep package dependencies, lockfiles, and environments independent. Declare
  cross-package dependencies and use public APIs rather than sibling internals.
- Follow `engineering-standards.md` for typing, boundary parsing, SQL portability,
  environment isolation, and container execution. Use the relevant local skill
  for dlt, Dagster, dbt, Snowflake, or architectural decision work.
- For nontrivial behavior changes, start with a meaningful failing test. Run
  relevant checks in the owning component's container and update its documentation.
  `scripts/check-python.sh` contains the Python validation gates. Check the
  current deployment files for supported build and execution commands.
- GitHub runs the platform checks on every pull request and push to `main`
  (`.github/workflows/check.yml`), so CI is the gate. Running them locally
  before pushing is optional; use it for faster feedback while iterating. See
  [CI checks](../deploy/compose/README.md#ci-checks). Report the CI result.
- For documentation-only changes, verify paths, links, and instruction symlinks.
  Report checks actually run and distinguish local validation from deployment.
- Keep secrets out of source and output. Live integration and deployment commands
  require explicit environment selection; ordinary checks use offline fixtures.

## Shared agent configuration

Edit all agentic items, including skills, MCP configuration, and agent instructions,
in `.agents/`. Treat `.agents/` as the canonical source and symlink the corresponding
files or directories into `.pi/` and `.claude/` for parity across agents.

Apply the work-tracking policy in `engineering-standards.md` (Documentation and
work tracking) before making changes.

Add and update skills in `.agents/skills/`; `.pi/skills` and `.claude/skills` link
to that directory. Keep shared changes in the canonical files and verify that
the symlinks resolve after changes.

Codex discovers repository skills in `.agents/skills/`. The root `AGENTS.md`
and `.pi/AGENTS.md` link to this file. Scoped folder guides live in
`.agents/instructions/`, mirroring their repository folder paths, with an
`AGENTS.md` symlink in each owning folder. Claude Code reads `CLAUDE.md`, so
each folder with an `AGENTS.md` also has a `CLAUDE.md` symlink to it; add one
beside every new `AGENTS.md`. Edit the canonical targets and
keep placeholders small until component-specific guidance is established.

`REVIEW.md` holds review guidance for any agent or person reviewing a change.
Keep it a regular file at the repository root, not a symlink: review tools read
it from the base branch and reject linked guidance.

Use `.agents/` as the only shared agent directory; do not create `.agent/`.
Keep platform-specific skill paths linked to it.
