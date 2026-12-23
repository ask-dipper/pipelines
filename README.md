> [!IMPORTANT]
> **Pipelines has moved** to the [`pipelines/` folder of ask-dipper/dipper](https://github.com/ask-dipper/dipper/tree/main/pipelines),
> with its full history. 8.1.0 is the last release from this repository. Later ones are tagged
> `pipelines-v<version>` there. To move a client, follow the upgrade steps in the
> [changelog](https://github.com/ask-dipper/dipper/blob/main/pipelines/CHANGELOG.md).

<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/pipelines-dark.png">
    <img src="docs/pipelines.png" width="232" alt="Pipelines">
  </picture>
</h1>

<p align="center"><strong>Source connectors, raw loading and staging for direct-to-consumer brands.</strong></p>

<p align="center">
  Load Shopify, Klaviyo, Google Ads and more than 20 other tools into DuckLake or Snowflake.<br>
  Built on dlt, Dagster and dbt Core, with one server and one warehouse per brand.
</p>

<p align="center">
  <a href="#quickstart">Quickstart</a> ·
  <a href="packages/ingestion/docs/sources/">Browse the sources</a> ·
  <a href="ROADMAP.md">Read the roadmap</a> ·
  <a href="https://github.com/ask-dipper/dipper">Meet Dipper</a>
</p>

> [!WARNING]
> **Public preview.** Pipelines is early software that changes quickly. Expect bugs, edge
> cases and frequent breaking changes between releases, and read the
> [changelog](CHANGELOG.md) before you upgrade. When something breaks or looks wrong,
> please [open an issue](https://github.com/ask-dipper/pipelines/issues/new).

## What Pipelines does

- **Loads each source.** [dlt](https://dlthub.com) pulls raw data from each tool into your
  warehouse, with history backfills and incremental updates.
- **Cleans it into staging models.** dbt Core turns raw tables into staging tables with
  consistent names and types. Your own models read staging, never raw tables.
- **Schedules and runs the work.** Dagster runs each load on the schedule your client
  settings name, in the brand's reporting time zone.
- **Runs where you choose.** Each brand gets its own Docker server and its own DuckLake or
  Snowflake warehouse. Local development and offline checks use DuckDB files.

Pipelines stops at staging. It builds no metrics, dashboards or business marts
([ADR 0039](docs/adrs/0039-focus-the-toolkit-on-source-pipelines.md)).

## Sources

| Area | Sources |
| --- | --- |
| Store | Shopify orders, customers, products, inventory, discounts, sessions, costs, gift cards, store credit, subscriptions and landing pages |
| Marketing | Google Ads, Meta Ads, TikTok Ads, Klaviyo, Postscript, Impact Radius, Northbeam |
| Analytics | Google Analytics 4, Google Search Console |
| Customer experience | Gorgias, Okendo, Fairing, Loop Returns, Rivo, Roster |
| Fulfillment | Extensiv, VeraCore |
| Warehouses and files | BigQuery, Snowflake, Google Sheets |

Each source has a guide in [`packages/ingestion/docs/sources/`](packages/ingestion/docs/sources/).
`contract.json` lists every source name under `client_yaml.lanes`.

## Pipelines and Dipper

Pipelines works on its own: a brand can load, stage and build its dbt project with nothing
else. [Dipper](https://github.com/ask-dipper/dipper) is the reporting layer built on top. It
reads the staging tables and starts a brand's loads, schedules, custom pipes and dbt checks
through this toolkit's Dagster. In Dipper, a person does all of that from chat or the app.

What Dipper relies on is written down, so either side can change safely:

- `contract.json` lists the staging models, the jobs that are safe to start by hand, the jobs
  that delete data by name, the shape of each `client.yaml` block and settings file, each
  source's connector, and where a client's own pipes live
  ([ADR 0042](docs/adrs/0042-ship-a-contract-with-each-release.md),
  [ADR 0061](docs/adrs/0061-delete-data-through-named-jobs.md)).
  `python3 scripts/contract.py` keeps it equal to the code.
- Job, schedule and run tags name what Dipper may start, the dataset a load writes, a
  schedule's cadence and time of day, and a run's lane
  ([ADR 0046](docs/adrs/0046-tag-the-schedules-client-yaml-times.md),
  [ADR 0063](docs/adrs/0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md),
  [ADR 0053](docs/adrs/0053-name-each-loads-dataset-on-its-job.md),
  [ADR 0060](docs/adrs/0060-check-a-drafts-rules-beside-any-run.md)).

Dipper's docs cover what a person does in Dipper. This repository covers running the
toolkit by hand.

## Quickstart

Install Python 3.10 or newer and Docker with Compose. Then, from a local copy of this repo:

```sh
./scripts/platform local check
```

This checks what your copy changes compared with `main`. It runs at low priority, and waits
up to ten minutes while another check, Dagster run or dbt build is running on the machine.
Set `HEAVY_CHECKS_FULL_SPEED=1` to run it right away at full speed
([checks](deploy/compose/README.md)). Only CI runs every package with every dbt test.

To start the local services and check that they come up:

```sh
./scripts/platform local up
./scripts/platform local smoke
```

Dagster opens at [localhost:3000](http://localhost:3000). The smoke check waits for each
Dagster code location to load, launches `scaffold_check` in both, and builds the
password-protected dbt docs site. It serves no fixture data and doesn't prove a full business
pipeline. Snowflake behavior needs a separate development Snowflake check.

```sh
./scripts/platform local check ingestion  # Or another folder of packages/, or sample-client
./scripts/platform local logs --tail 100
./scripts/platform local down             # Keeps named volumes
./scripts/platform help
```

Run `local up` again after source or dependency changes to rebuild the installed packages.
See [deployment and state](deploy/compose/README.md) for environment settings.

## Configure for your business

Each business keeps its own client repository, and the
[sample client](examples/sample-client/README.md) is the template. Its `client.yaml` names the
sources to run, their schedules, the warehouse and the reporting time zone. Its `.env` holds
passwords and the host folder of source settings files, such as `shopify.json` or
`google_sheets_<connection>.json`. See
[settings each service reads](deploy/compose/README.md#settings-each-service-reads).

## Repository map

```text
packages/
  client-config/     # client.yaml parsing, cadence lanes and shared run tags
  ingestion/         # dlt sources and the ingestion Dagster code location
  transformations/   # dbt project and the transformation code location
deploy/
  dagster/           # Control-plane configuration
  compose/           # Local, CI and development Compose configuration
examples/
  sample-client/     # Template client repository
scripts/             # Platform dispatcher and shared validation
docs/
  adrs/              # Accepted architecture decisions
  specs/             # Implementation specifications
.agents/             # Shared agent configuration
contract.json        # What users of the toolkit may rely on
```

Each folder with its own rules has an `AGENTS.md`, with a `CLAUDE.md` link to it, for coding
agents. Python packages use `src/` and `tests/`, each with its own dependencies, uv lockfile
and build environment.

## Contributing

Pipelines isn't accepting outside pull requests right now, but
[issues](https://github.com/ask-dipper/pipelines/issues) are welcome. The team works from the
[contributing guide](CONTRIBUTING.md) and these references:

- [Development setup](docs/development.md): Worktrunk worktrees, two local stacks side by
  side, and the agents' MCP configuration
- [Architecture decisions](docs/adrs/README.md) and
  [engineering standards](engineering-standards.md), which set the current direction
- [Delivery policy](docs/delivery-policy.md): outcomes, acceptance, focus and tracking
- [Shared terminology](GLOSSARY.md)

Enable the commit hook once per clone. It blocks secrets, data files and files over 500 KB,
and needs [gitleaks](https://github.com/gitleaks/gitleaks):

```sh
git config core.hooksPath .githooks
```

See [what's changed](CHANGELOG.md).

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
