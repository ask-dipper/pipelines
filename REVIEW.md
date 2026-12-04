# Review guidance

This is the manual for any agent or person reviewing a change in this
repository. The rules themselves live in
[`engineering-standards.md`](engineering-standards.md), [`AGENTS.md`](AGENTS.md),
the scoped `AGENTS.md` in each folder, and the accepted
[ADRs](docs/adrs/README.md). This file says which of them apply to the code in
front of you, what blocks a merge, and how to report.

## How to review a change

1. Read the whole diff and the pull request's description. Note what the
   change claims to do.
2. For each changed path, find its row in
   [Which standards apply](#which-standards-apply) and read what it names.
   Read the scoped `AGENTS.md` of every folder the change touches.
3. Read the code around the diff: callers, tests, fixtures and the
   documentation that describes the old behavior. A change is incomplete when
   one of them still describes or expects the old behavior.
4. Check the change against each applicable rule, then against
   [the checks for every change](#checks-for-every-change).
5. Report as [Report findings with evidence](#report-findings-with-evidence)
   says.

Review what the standards say today, in the repository at the change's head.
When a rule and the code disagree and the change does not explain why, report
it; do not pick one silently.

## Which standards apply

Every path also falls under the root [`AGENTS.md`](AGENTS.md). "Standards"
means the named sections of
[`engineering-standards.md`](engineering-standards.md).

| Changed path | Read | Standards sections |
| --- | --- | --- |
| `packages/ingestion/src/analytics_ingestion/<source>/` (a source) | [Ingestion guide](packages/ingestion/AGENTS.md), [adding a source](packages/ingestion/docs/adding-a-source.md), the source's page in `packages/ingestion/docs/sources/`, [ADR 0058](docs/adrs/0058-sources-are-orchestrator-agnostic.md) | Ingestion, Parse at boundaries, Freshness ownership, Strict typing |
| `packages/ingestion/src/analytics_ingestion/defs/` and `kit/` (Dagster jobs, schedules, assets, shared loading) | [Ingestion guide](packages/ingestion/AGENTS.md), [Dagster guide](deploy/dagster/AGENTS.md), [ADR 0057](docs/adrs/0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md) | Freshness ownership, Environment isolation |
| `packages/transformations/dbt/` (models, sources, macros) | [Transformations guide](packages/transformations/AGENTS.md), [package README](packages/transformations/README.md) | Transformation naming, Transformation contracts and tests, Personal-data classification and exposure, Materialization, DuckDB, DuckLake and Snowflake |
| `packages/transformations/src/` (model checks, dbt jobs, code location) | [Transformations guide](packages/transformations/AGENTS.md) | Governance enforcement, Strict typing |
| `packages/client-config/` (`client.yaml`, lanes, run tags) | [Client configuration guide](packages/client-config/AGENTS.md) | Parse at boundaries, Strict typing |
| `contract.json`, `packages/*/tests/fixtures/contract.json`, `CHANGELOG.md`, `VERSION` | [ADR 0042](docs/adrs/0042-ship-a-contract-with-each-release.md), [ADR 0036](docs/adrs/0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md) | Containers and releases |
| Any `pyproject.toml` or `uv.lock` | [Packages guide](packages/AGENTS.md) | Package isolation, Tooling |
| Any `tests/` folder | The owning package's guide | Tests |
| `deploy/compose/`, Dockerfiles | [Deployment guide](deploy/AGENTS.md), [Compose guide](deploy/compose/AGENTS.md), [Compose README](deploy/compose/README.md) | Containers and releases, Environment isolation |
| `deploy/dagster/` | [Dagster guide](deploy/dagster/AGENTS.md), [Dagster README](deploy/dagster/README.md) | Freshness ownership, Environment isolation |
| `scripts/`, `.github/workflows/`, `.githooks/` | [Scripts guide](scripts/AGENTS.md) | Tooling, Environment isolation |
| `suppressions.json`, `size-limits.json`, `ruff.toml`, `.gitleaks.toml` | [Scripts guide](scripts/AGENTS.md) | Strict typing, Tooling |
| `examples/sample-client/` | [Sample client README](examples/sample-client/README.md) | Transformation naming, Personal-data classification and exposure |
| `docs/`, READMEs, `GLOSSARY.md` | [Documentation guide](docs/AGENTS.md), [delivery policy](docs/delivery-policy.md) | Documentation and work tracking |
| `.agents/`, any `AGENTS.md` | Root [`AGENTS.md`](AGENTS.md), "Shared agent configuration" | Documentation and work tracking |

A path with no row still falls under the root guide and the checks below.
Say so in the report when a change touches an area that no standard covers.

## Checks for every change

- **It does what it says.** The code matches the pull request's description,
  and nothing outside that scope changed.
- **Tests.** A behavior change has a test that fails without it. Flag tests
  that only restate the implementation, test private helpers, or re-verify
  shared infrastructure, frameworks, or static snapshots (such as
  `kit.partitioned`, `SettingsFile`, dbt generic tests, trivial casts, or raw
  schemas and descriptions already checked centrally; see
  [Tests](engineering-standards.md#tests)). When a change centralizes behavior or
  adds a generic check, require the superseded per-instance tests to be deleted
  in the same change. Tests are offline and deterministic.
- **Documentation.** A change to behavior, contracts or procedures updates the
  owning documentation in the same change: the package README, the source's
  page, the scoped `AGENTS.md`, or an ADR for a new architectural decision.
- **What users rely on.** `contract.json` lists it: staging tables and
  columns, `client.yaml` settings, the secrets folder, job names, and job,
  schedule and run tags. A change to any of them regenerates the package's
  record and `contract.json`, and adds a `CHANGELOG.md` entry under
  `## Unreleased` that names the upgrade step, or says there is none. A change
  users would notice without a contract change, such as new load behavior,
  needs an entry too. A change of shape is breaking, and its entry starts
  with "Breaking:": a removed, renamed or retyped contract entry, or an
  optional setting made required. A changed tuning value, such as
  `days_per_run`, is not
  ([ADR 0076](docs/adrs/0076-reserve-major-versions-for-shape-changes.md)).
- **Dipper.** [Dipper](https://github.com/ask-dipper/dipper) reads
  `contract.json`, job names and tags. A change to one of them names its
  companion Dipper pull request and the merge order. No behavior here depends
  on Dipper, and no job takes SQL or relation names from a caller.
- **Current stage.** Read "Current stage" in [`AGENTS.md`](AGENTS.md). Today
  it asks for breaking changes over shims: flag fallbacks, deprecated paths
  and migration windows kept for existing users.
- **Simplicity.** The change adds no abstraction, option or infrastructure
  without a current need
  ([delivery policy](docs/delivery-policy.md#keep-the-implementation-simple)),
  and it [prefers existing tools](#prefer-existing-tools).
- **Loosened checks.** A raised allowance in `suppressions.json` or
  `size-limits.json`, a new suppression, a skipped test, or a relaxed rule
  needs a stated reason in the change. Report each one.

## Blocking findings

A finding blocks the merge when the change:

- loses, duplicates or silently drops source rows, or breaks replay or
  recovery from a failed load;
- puts a secret in source, images, build arguments, output or logs;
- lets a live, deploy or warehouse command run without an explicit
  environment, or fall back to production;
- lets personal or `restricted` data reach the docs site, logs, or any
  reader that the contract does not allow;
- removes, renames or retypes a `contract.json` entry, a job name or a tag
  Dipper reads, or makes an optional setting required, without a "Breaking:" `CHANGELOG.md` entry and its upgrade step;
- makes a source import an orchestrator, keep its own progress state, or hold
  client-specific code
  ([ADR 0058](docs/adrs/0058-sources-are-orchestrator-agnostic.md));
- removes or skips a required error-severity test, or downgrades a
  correctness check to a warning without preserving its guarantee;
- changes shared models without portable implementations, or treats local
  execution or compilation as proof of Snowflake compatibility
  ([ADR 0028](docs/adrs/0028-develop-locally-before-shared-snowflake-release.md));
- imports another package's internals instead of its public API, or joins
  package dependencies or lockfiles;
- builds functionality that the standard library, a dependency the project
  already has, or a widely used library provides, or would provide with small
  configuration. See [below](#prefer-existing-tools).

Everything else is non-blocking. A review tool that ranks findings by
priority treats a blocking finding as its highest priorities (P0 or P1) and a
non-blocking one as lower.

## Prefer existing tools

Before accepting new framework code, ask what already does the job. Check, in
order: this repository, the language's standard library, current
dependencies (dlt, dbt, Dagster), then well-known maintained libraries.
Require a concrete prevented failure and a contributor-cost justification for
new governance declarations or validators. Naming preferences are review
guidance, not blocking checks. Preserve privacy, layer boundaries and consumer
contracts. Flag new code that rebuilds features those tools offer, such as
state, retries, pagination, incremental loading, schema handling, scheduling
or test types. The finding should name the existing feature and the code it
replaces.

[ADR 0024](docs/adrs/0024-load-shopify-orders-with-dlt-incremental-merge.md)
records why: the first Shopify orders pipeline grew to about 6,000 lines of
batch ledgers, locks and version guards around dlt, then was rebuilt on dlt's
own incremental merge. Custom code is acceptable when the change shows that
the existing tool cannot meet a stated requirement.

## What failure looks like here

Weigh findings by the harm each area can do:

| Area | Failure |
| --- | --- |
| Ingestion (`packages/ingestion/`) | Rows are lost, duplicated or loaded twice after a retry |
| Transformations (`packages/transformations/`) | A staging model holds wrong values, the wrong grain, or a misclassified personal column |
| Client configuration (`packages/client-config/`) | A valid `client.yaml` is refused, or an invalid one is accepted without a message a person can act on |
| Contract and release (`contract.json`, `CHANGELOG.md`, `VERSION`) | A client upgrades and breaks, because nothing told it what changed |
| Deployment (`deploy/`, `scripts/`) | A command touches the wrong environment or leaks a secret |
| Documentation (`docs/`, READMEs, `AGENTS.md`) | It describes behavior the code does not have |

## What not to report

- What CI already enforces: formatting, lint, types, file and function size,
  duplicate code, documentation links, missing descriptions, missing privacy
  declarations, and `contract.json` differing from the packages' records.
  Rules marked *(checked)* in the standards name their gate. Report these
  only when the change weakens the gate itself.
- Generated and vendored files. Review the generator and its check, not the
  output. Skim lockfiles (`uv.lock`) only to confirm that they were
  regenerated, and review them through the dependency change that produced
  them.
- Naming and style preferences beyond three comments in total.
- Code the change did not touch, unless the change makes it wrong.

## Report findings with evidence

- Cite a file and line for every finding. Quote the code or output that shows
  the problem; do not infer behavior from a name.
- Name the rule: the standards section, guide or ADR the finding rests on.
- Reproduce a defect when you can, with a fixture, a focused test or a command,
  and give the command. Say when a finding is unverified.
- State the impact: who or what breaks, and when.
- Order findings by impact. Mark each one **blocking** or **non-blocking**.
- Report no findings when you find none.
