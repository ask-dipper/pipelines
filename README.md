# Analytics platform

A container-first analytics platform using dlt for ingestion, Dagster for
orchestration, dbt Core for transformations and a client-chosen DuckLake or
Snowflake warehouse. Single-user development and offline checks use local
DuckDB files.

The repository includes source connectors (the
[sources list](packages/ingestion/README.md#client-configuration)), dbt staging
models, a local Docker Compose stack and independent package checks. It ships
local, CI and DuckLake development targets; running it on a shared host needs
your own deployment.

The platform is becoming a reusable toolkit for small D2C brands, with one VM
and one DuckLake or Snowflake warehouse per client. The [roadmap](ROADMAP.md)
describes the phases. The current focus is raw data pipelines and their
staging models: dlt loading with Dagster assets and schedules, proven on
local DuckDB. Server deployment is paused, and the toolkit has no reporting
layer.

## Pipelines and Dipper

This repository works on its own: a client can load, stage and build its dbt
project with nothing else. [Dipper](https://github.com/ask-dipper/dipper) is
the reporting layer built on top. It reads the staging tables, and drives a
client's loads, schedules, custom pipes and dbt checks through this toolkit's
Dagster. What Dipper relies on is written down:

- `contract.json` lists the staging models, the jobs that are safe to start by
  hand, the shape of each `client.yaml` block and settings file, and where a
  client's own pipes live ([ADR 0042](docs/adrs/0042-ship-a-contract-with-each-release.md)).
  `python3 scripts/contract.py` keeps it equal to the code.
- Job, schedule and run tags name what Dipper may start, the dataset a load
  writes, a schedule's cadence setting and a run's lane
  ([ADR 0046](docs/adrs/0046-tag-the-schedules-client-yaml-times.md),
  [ADR 0053](docs/adrs/0053-name-each-loads-dataset-on-its-job.md),
  [ADR 0054](docs/adrs/0054-run-a-check-beside-a-load-where-the-warehouse-allows.md)).

Dipper's own docs cover what a person does in Dipper; running this toolkit by
hand is described here.

- [Roadmap](ROADMAP.md)
- [Architecture decisions](docs/adrs/README.md)
- [Engineering standards](engineering-standards.md)
- [Delivery policy](docs/delivery-policy.md) — outcomes, acceptance, focus, and tracking
- [Shared terminology](GLOSSARY.md)
- [Shopify order raw field contract](docs/specs/20261009-shopify-raw-ingestion.md)

Accepted ADRs and engineering standards define the current direction.

## Repository structure

```text
packages/
  client-config/     # client.yaml parsing, cadence lanes and shared run tags
  ingestion/         # dlt + ingestion Dagster code location
  transformations/   # dbt project + transformation code location
deploy/
  dagster/           # Control-plane configuration
  compose/           # Local, CI and development Compose configuration
examples/
  sample-client/     # Template client repository
scripts/             # Platform dispatcher and shared validation
docs/
  adrs/              # Accepted architecture decisions
  specs/             # Implementation specifications
.agents/             # Canonical shared agent configuration
contract.json        # What users of the toolkit may rely on
```

Each folder with its own rules has an `AGENTS.md` (and a `CLAUDE.md` link to
it) for coding agents.

Python packages use `src/` and `tests/`, with independent dependency declarations,
uv lockfiles, and build environments. Shared packages are added when a concrete
shared contract exists.

## Quickstart

Install Python 3.10 or newer and Docker with Compose, then run
from the checkout:

```sh
./scripts/platform local check
```

Enable the commit hook, which blocks secrets, data files and files over
500 KB, once per clone (needs
[gitleaks](https://github.com/gitleaks/gitleaks)):

```sh
git config core.hooksPath .githooks
```

For optional service-scaffold checks, run `local up` and `local smoke`.
These do not serve fixture data. Dagster is available at
[localhost:3000](http://localhost:3000). Initial builds download dependencies;
the ordinary package checks then run with networking disabled. Host Python renders
run-container settings using only its standard library.

The smoke check waits for each Dagster code location to load, then launches
`scaffold_check` in both code locations and builds the password-protected dbt
docs site. It does not serve fixture data. Snowflake behavior requires explicit development Snowflake
acceptance; local smoke checks do not prove an end-to-end business pipeline.

```sh
./scripts/platform local check ingestion  # Or transformations / client-config / sample-client
./scripts/platform local logs --tail 100
./scripts/platform local down             # Retains named volumes
./scripts/platform help
```

Run `local up` again after source or dependency changes to rebuild the installed
packages.

See [deployment and state](deploy/compose/README.md) for environment
configuration.

## Configure for your business

Each business keeps its own client repository; the
[sample client](examples/sample-client/README.md) is the template. Its
`client.yaml` names the sources to run, their schedules, the warehouse and the
reporting time zone. Its `.env` holds passwords and the host folder of source
settings files, one JSON file per system, such as `shopify.json`. See
[settings each service reads](deploy/compose/README.md#settings-each-service-reads).

## Worktrunk worktrees

Install [Worktrunk](https://worktrunk.dev/) and `uv` for automatic host
development setup. Container checks remain the validation path
described above. Enable directory switching with `wt config shell install`.

```sh
wt switch --create my-change
```

The shared [Worktrunk config](.config/wt.toml) runs
[`scripts/worktree-setup.sh`](scripts/worktree-setup.sh) synchronously when a
worktree is created. Worktrunk asks you to approve the hook on first use.
Your personal Worktrunk `worktree-path` setting controls its location;
`.worktrees/` is ignored for nested worktrees.

Setup copies `deploy/compose/.env.local` from the primary checkout if it exists.
Keep it local-only. An existing destination file is preserved, the copy
receives owner-only permissions, and a symlinked source is rejected.

It runs `uv sync --frozen` independently in each Python package
(`packages/client-config`, `packages/ingestion` and `packages/transformations`),
the isolated `packages/transformations/lineage` CLI environment, and
`deploy/dagster`, including
declared development dependencies. Each Python project gets its own `.venv`; lockfiles stay fixed.
To retry setup or prepare an existing checkout, run from its root:

```sh
sh scripts/worktree-setup.sh /absolute/path/to/primary-checkout
```

Each checkout's local stack is named after its folder (`analytics-<folder>`),
so worktrees keep separate volumes. To run two stacks at once, select distinct
ports:

```sh
DAGSTER_PORT=3100 DOCS_PORT=8180 ./scripts/platform local up
```

The `local` target reads `deploy/compose/.env.local` when it exists and the
fixture example otherwise. Use the same ports for subsequent commands. See
[deployment configuration](deploy/compose/README.md) for details.

## Agent MCP configuration

`.agents/mcp.json` is the canonical project MCP configuration. `.pi/mcp.json`
and Claude Code's root `.mcp.json` symlink to it, matching the shared skills setup.

The Dagster MCP server runs through `uv` in an isolated tool environment, using
a pinned upstream commit and MCP SDK version. Install `uv` and restart the agent
to load the configuration; Pi requires project trust and Claude Code may prompt
for project MCP approval.

The server starts and exposes its tools before a Dagster project exists. Tool
calls require a running Dagster instance at `http://localhost:3000/graphql`.
Once the project is ready, start its local Dagster webserver on port 3000.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
