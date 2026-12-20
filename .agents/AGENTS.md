# Analytics Platform agent instructions

Paths in this guide are relative to the repository root. Read the scoped
`AGENTS.md` in each folder you work in; scoped instructions supplement this guide.

## Repository context

This monorepo contains dlt ingestion, dbt Core transformations and Dagster
orchestration. Clients choose DuckLake, MotherDuck or Snowflake; offline checks use DuckDB. Read `README.md` (the
repository map), `engineering-standards.md` and the relevant accepted ADRs in
`docs/adrs/`, which define the direction. Verify implementation in source and
configuration; an accepted decision or a README may describe unbuilt work.

## Current stage: no deployments, one consumer

Nothing is deployed to a server: the platform runs in Docker on a developer
machine. One system depends on it: [Dipper](https://github.com/ask-dipper/dipper)
drives a client's loads, schedules, pipes and dbt checks through Dagster. It
reads `contract.json`, the job names, and job, schedule and run tags. Pipelines
verifies its contract with its own tests and CI. Coordinate consumer changes with
Dipper. Its `pnpm e2e` verifies compatibility and does not gate Pipelines merges.

- Make breaking changes freely when they produce a simpler design. Do not keep
  shims, fallbacks, deprecated paths or migration windows for existing users.
- Prefer strict, uniform checks: a failure costs a local rerun, not an outage.
- Keep building the release and compatibility safeguards that accepted ADRs
  describe. Do not weaken a design to protect current behavior or data.
- Current focus is raw data pipelines and their staging, proven on local DuckDB
  ([roadmap](../ROADMAP.md#current-focus-raw-data-pipelines-and-their-staging)).
  The reporting layer lives in Dipper (ADR 0039).
- Update this section when the first shared deployment exists.

## Pipelines

- Sources are orchestrator-agnostic (ADR 0058): a manifest of tables and one
  `load(source, env, (start, end), tables)`. A source holds no Dagster, jobs,
  schedules, partitions, progress state or client-specific code.
- The Dagster here is a reference consumer that proves the sources; it picks
  tables, windows and timing. Keep sources simple and lean on dlt.
- Dipper is a consumer, never a design input: no behavior here depends on it,
  and every job is one a person running Pipelines alone would start by hand.
- A caller tells a job what to do, such as which source to remove, never how:
  no SQL or relation names come in from outside.

## Working and validating changes

- Preserve unrelated work in the checkout and keep changes scoped to the request.
- Keep package dependencies, lockfiles and environments independent, and use
  another package's public API, not its internals.
- Follow `engineering-standards.md` and the owning package's guide for data
  tooling. Use the repository ADR skill for architectural decisions.
- For nontrivial behavior changes, start with a meaningful failing test. Run relevant checks in the
  owning component's container and update its docs. `scripts/check-python.sh` holds the Python gates.
- Pull requests have no CI attached, so a PR shows no checks: that is expected, never wait for
  them. CI (the `check` workflow) runs only after a merge to main. A passing run promotes main to
  `nightly`; the nightly scheduled run then promotes it to stable once every check passes. A
  failing run promotes nothing, and its changes wait for the next passing run.
  While fixing, rerun only the failing test; run `scripts/platform local check` once at most.
- For documentation-only changes, verify paths, links, and instruction symlinks.
  Report checks actually run and distinguish local validation from deployment.
- Keep secrets out of source and output. Live integration and deployment commands
  require explicit environment selection; ordinary checks use offline fixtures.
- Add a `CHANGELOG.md` entry for a change users would notice. A passing push to
  main moves nightly, and entries become a stable release each night; never
  edit `VERSION` by hand
  (`engineering-standards.md`, "Containers and releases").

## Review guidelines

Follow [`REVIEW.md`](../REVIEW.md): it routes each changed path to the
standards that apply, and says what blocks a merge and how to report. Keep it a
regular file at the root: review tools read the base branch and reject a link.

## Shared agent configuration

- `.agents/` is the one canonical place for skills (`.agents/skills/`), MCP
  configuration and agent instructions; never create `.agent/`. `.pi/` and
  `.claude/` link into it. Edit the canonical files and check the links resolve.
- Folder guides live in `.agents/instructions/`, mirroring the folder paths.
  Each owning folder has an `AGENTS.md` symlink to its guide and a `CLAUDE.md`
  symlink beside it, since Claude Code reads only `CLAUDE.md`.
  `scripts/agents_md.py` holds every guide to 80 lines and checks the links.
- Apply `engineering-standards.md`'s work-tracking policy before making changes.
