# Analytics platform

A container-first analytics platform using dlt for ingestion, Dagster for
orchestration, dbt Core for transformations and a client-chosen DuckLake or
Snowflake warehouse. Single-user development and offline checks use local
DuckDB files.

The repository includes source connectors (the
[sources list](packages/ingestion/README.md#source-guides)), dbt staging
models, a local Docker Compose stack and independent package checks. It ships
local, CI and DuckLake development targets; running it on a shared host needs
your own deployment.

The platform is becoming a reusable toolkit for small D2C brands, with one VM
and one DuckLake, MotherDuck or Snowflake warehouse per client. The [roadmap](ROADMAP.md)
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
  hand, the jobs that delete data by name, the shape of each `client.yaml`
  block and settings file, each source's connector (the outside tool it loads
  from, such as Shopify), and where a client's own pipes live
  ([ADR 0042](docs/adrs/0042-ship-a-contract-with-each-release.md),
  [ADR 0061](docs/adrs/0061-delete-data-through-named-jobs.md)).
  `python3 scripts/contract.py` keeps it equal to the code.
- Job, schedule and run tags name what Dipper may start, each
  [startable job's role](packages/ingestion/README.md#jobs-that-may-be-started-by-hand)
  (`load`, [`build`](packages/transformations/README.md#where-a-run-reads-the-project),
  `lookup`, `check` or `maintenance`), the dataset a load writes, a schedule's
  cadence and time-of-day settings and a run's lane
  ([ADR 0046](docs/adrs/0046-tag-the-schedules-client-yaml-times.md),
  [ADR 0063](docs/adrs/0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md),
  [ADR 0053](docs/adrs/0053-name-each-loads-dataset-on-its-job.md),
  [ADR 0060](docs/adrs/0060-check-a-drafts-rules-beside-any-run.md)).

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

This checks what the checkout changes compared with `main`, and waits while
another check runs on the machine. It runs at low priority and first waits,
for up to ten minutes, while any stack on the machine runs Dagster runs or
dbt; `HEAVY_CHECKS_FULL_SPEED=1` runs it at once at full speed
([checks](deploy/compose/README.md)). Every package with every dbt test, the
full check, runs only in CI.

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
./scripts/platform local check ingestion  # Or another folder of packages/, or sample-client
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
settings files, such as `shopify.json` or `google_sheets_<connection>.json`. See
[settings each service reads](deploy/compose/README.md#settings-each-service-reads).

## Development setup

[Development setup](docs/development.md) covers Worktrunk worktrees, running
two local stacks side by side, and the agents' MCP configuration.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
