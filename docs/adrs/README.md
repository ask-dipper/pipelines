# Architecture decision records

ADRs record architectural choices and their rationale. Accepted records define
the direction of the platform; they do not indicate that implementation is
complete. [Engineering standards](../../engineering-standards.md) define the
rules for implementing those choices.

## Records

<!-- `python3 scripts/adr_index.py --write` builds the rows: edit only a status. -->

| Number | Decision | Status |
| --- | --- | --- |
| 0001 | [Run platform components in containers](0001-run-platform-components-in-containers.md) | Accepted |
| 0002 | [Operate services with Docker Compose](0002-operate-services-with-docker-compose.md) | Accepted |
| 0003 | [Isolate Dagster code locations](0003-isolate-dagster-code-locations.md) | Accepted |
| 0004 | [Launch Dagster runs in isolated containers](0004-launch-dagster-runs-in-isolated-containers.md) | Accepted |
| 0005 | [Promote immutable release images](0005-promote-immutable-release-images.md) | Accepted; extended by 0036 |
| 0006 | [Isolate development and production environments](0006-isolate-development-and-production-environments.md) | Local serving equivalence superseded by 0025; targets superseded by 0031, now 0038 |
| 0007 | [Use a monorepo](0007-use-a-monorepo.md) | Accepted |
| 0008 | [Isolate package dependencies](0008-isolate-package-dependencies.md) | Accepted |
| 0009 | [Use Python for data pipelines](0009-use-python-for-data-pipelines.md) | Accepted |
| 0010 | [Use Snowflake as the warehouse](0010-use-snowflake-as-the-warehouse.md) | Superseded by 0031, now 0038 |
| 0011 | [Organize data in medallion layers](0011-organize-data-in-medallion-layers.md) | Accepted |
| 0012 | [Orchestrate assets with Dagster](0012-orchestrate-assets-with-dagster.md) | Accepted |
| 0013 | [Transform data with dbt Core](0013-transform-data-with-dbt-core.md) | Accepted |
| 0014 | [Govern metrics with Cube Core](0014-govern-metrics-with-cube-core.md) | Deprecated by 0039 |
| 0015 | [Support DuckDB and Snowflake](0015-support-duckdb-and-snowflake.md) | Superseded by 0025 |
| 0016 | [Parse data at trust boundaries](0016-parse-data-at-trust-boundaries.md) | Accepted |
| 0017 | [Ingest data with dlt](0017-ingest-data-with-dlt.md) | Accepted; cursor amendment in 0024 superseded by 0058 |
| 0018 | [Manage environment secrets with 1Password](0018-manage-environment-secrets-with-1password.md) | Superseded by 0032 |
| 0019 | [Deploy releases through one source-agnostic workflow](0019-deploy-releases-through-one-source-agnostic-workflow.md) | Deprecated |
| 0020 | [Keep consecutive releases compatible](0020-keep-consecutive-releases-compatible.md) | Deprecated |
| 0021 | [Run data changes as orchestrated pipeline work](0021-run-data-changes-as-orchestrated-pipeline-work.md) | Partially superseded by 0023 for storage maintenance and 0028 for local experiments |
| 0022 | [Publish marts through forward-only transformation layers](0022-publish-marts-through-forward-only-transformation-layers.md) | Accepted; seeds and snapshots clarified by 0062 |
| 0023 | [Maintain Dagster storage in an operator window](0023-maintain-dagster-storage-in-an-operator-window.md) | Deprecated |
| 0024 | [Load Shopify orders with dlt incremental merge](0024-load-shopify-orders-with-dlt-incremental-merge.md) | Superseded by 0058 |
| 0025 | [Use DuckDB for deterministic tests](0025-use-duckdb-for-deterministic-tests.md) | Serving restriction superseded by 0028 |
| 0026 | [Scale dbt checks with the change](0026-scale-dbt-checks-with-the-change.md) | Accepted; amended in place, most recently for staging tests (2026-12-06) |
| 0027 | [Isolate mart publication by consistency group](0027-isolate-mart-publication-by-consistency-group.md) | Superseded by 0037 |
| 0028 | [Develop locally before shared Snowflake release](0028-develop-locally-before-shared-snowflake-release.md) | Accepted; serving target replaced by 0031, now 0038; Cube removed by 0039 |
| 0029 | [Load every source into local DuckDB](0029-load-every-source-into-local-duckdb.md) | Accepted; credentials rule superseded by 0032; remote choices now in 0038 |
| 0030 | [Ship a toolkit with one deployment per client](0030-ship-a-toolkit-with-one-deployment-per-client.md) | Accepted; scope narrowed by 0039 |
| 0031 | [Serve each client from MotherDuck or Snowflake](0031-serve-each-client-from-motherduck-or-snowflake.md) | Superseded by 0038 |
| 0032 | [Read secrets from environment files](0032-read-secrets-from-environment-files.md) | Accepted |
| 0033 | [Check data quality with Elementary](0033-check-data-quality-with-elementary.md) | Accepted; freshness thresholds narrowed by 0039 |
| 0034 | [Serve dashboards with Metabase through Cube](0034-serve-dashboards-with-metabase-through-cube.md) | Deprecated by 0039 |
| 0035 | [Send data to operational tools with dlt](0035-send-data-to-operational-tools-with-dlt.md) | Accepted |
| 0036 | [Upgrade clients one at a time on pinned toolkit versions](0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md) | Accepted; extended by 0066 and 0073; release flow amended by 0082 |
| 0037 | [Build marts in place in the serving warehouse](0037-build-marts-in-place-in-the-serving-warehouse.md) | Accepted; scheduling amended by 0044 and 0064; amended by 0079 |
| 0038 | [Serve each client from DuckLake or Snowflake](0038-serve-each-client-from-ducklake-or-snowflake.md) | Accepted; extended by 0078 |
| 0039 | [Focus the toolkit on source pipelines](0039-focus-the-toolkit-on-source-pipelines.md) | Accepted; narrowed by 0049 |
| 0040 | [Schedule sources by lane](0040-schedule-sources-by-lane.md) | Accepted; extended by 0063 and 0077 |
| 0041 | [Publish source coverage from ingestion](0041-publish-source-coverage-from-ingestion.md) | Accepted; amended by 0061 |
| 0042 | [Ship a contract with each release](0042-ship-a-contract-with-each-release.md) | Accepted; major-version rule amended by 0076 |
| 0043 | [Let an orders lookback compare before it reads](0043-let-an-orders-lookback-compare-before-it-reads.md) | Superseded by 0058 |
| 0044 | [Build a client's dbt project after its loads](0044-build-a-clients-dbt-project-after-its-loads.md) | Accepted; amended by 0064, 0079, 0080, 0086 and 0093 |
| 0045 | [Let dbt jobs read the client project from its repository](0045-let-dbt-jobs-read-the-client-project-from-its-repository.md) | Accepted; default folder changed by 0052 |
| 0046 | [Tag the schedules client.yaml times](0046-tag-the-schedules-client-yaml-times.md) | Accepted; extended by 0063 and 0077 |
| 0047 | [Describe each settings file a person fills in](0047-describe-each-settings-file-a-person-fills-in.md) | Accepted; amended by 0048 |
| 0048 | [Publish the shape of each source's block in client.yaml](0048-publish-the-shape-of-each-source-block.md) | Accepted; extended by 0067 |
| 0049 | [Run a client's own pipes from its repository](0049-run-a-clients-own-pipes-from-its-repository.md) | Accepted; extended by 0050 and 0051; amended by 0061 |
| 0050 | [Load a client's published pipes on a schedule](0050-load-a-clients-published-pipes-on-a-schedule.md) | Accepted |
| 0051 | [Run a pipe's Python in a process of its own](0051-run-a-pipes-python-in-a-process-of-its-own.md) | Accepted; extended by 0092 |
| 0052 | [Keep a client's dbt project in `transform/`](0052-keep-a-clients-dbt-project-in-transform.md) | Accepted |
| 0053 | [Name each load's dataset on its job](0053-name-each-loads-dataset-on-its-job.md) | Accepted |
| 0054 | [Run a check beside a load where the warehouse allows](0054-run-a-check-beside-a-load-where-the-warehouse-allows.md) | Superseded by 0057 |
| 0055 | [Look at a raw dataset through a job](0055-look-at-a-raw-dataset-through-a-job.md) | Accepted; amended in place for the local target (2026-12-06) |
| 0056 | [Say why a pipe's run failed](0056-say-why-a-pipes-run-failed.md) | Accepted |
| 0057 | [Run loads of different sources together where the warehouse allows](0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md) | Accepted; amended by 0059 and 0060 |
| 0058 | [Sources are orchestrator-agnostic: a manifest and a window load](0058-sources-are-orchestrator-agnostic.md) | Accepted; amended by 0081 |
| 0059 | [Run DuckLake loads together](0059-run-ducklake-loads-together.md) | Accepted; amended by 0060 and 0064 |
| 0060 | [Check a draft's rules beside any run](0060-check-a-drafts-rules-beside-any-run.md) | Accepted |
| 0061 | [Delete data through named jobs](0061-delete-data-through-named-jobs.md) | Accepted; amended by 0062 and extended by 0065, 0068, 0071 and 0072; one rule for jobs that write a source's data (2026-12-06) |
| 0062 | [Read seeds and snapshots from every layer](0062-read-seeds-and-snapshots-from-every-layer.md) | Accepted |
| 0063 | [Let a client name the time of day a daily load runs](0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md) | Accepted; extended by 0077 |
| 0064 | [Retry DuckLake commits and build once per history load](0064-retry-ducklake-commits-and-build-once-per-history-load.md) | Accepted |
| 0065 | [Trim source history without turning the source off](0065-trim-history-through-reviewed-named-jobs.md) | Accepted; exclusive resource amended in place (2026-12-06) |
| 0066 | [Add declared raw columns after an upgrade](0066-add-declared-raw-columns-after-an-upgrade.md) | Accepted; job and sensor amended by 0074 |
| 0067 | [Let any source have named connections](0067-let-any-source-have-named-connections.md) | Accepted; naming and uniqueness rules superseded by 0069; amended by 0081 |
| 0068 | [Name a Google Sheets tab by its ID](0068-name-a-google-sheets-tab-by-its-id.md) | Accepted; the list of tabs and the tab drop job superseded by 0071 |
| 0069 | [Give named connections to connectors](0069-give-named-connections-to-connectors.md) | Accepted; amended by 0081 |
| 0070 | [Declare each source once in each package](0070-declare-each-source-once-in-each-package.md) | Accepted |
| 0071 | [List and drop a connection's tables one way](0071-list-and-drop-a-connections-tables-one-way.md) | Accepted; exclusive resource amended in place (2026-12-06) |
| 0072 | [Protect client models when dropping source staging](0072-protect-client-models-when-dropping-source-staging.md) | Accepted |
| 0073 | [Migrate breaking raw schema changes after an upgrade](0073-migrate-breaking-raw-schema-changes-after-an-upgrade.md) | Accepted; job and sensor amended by 0074 |
| 0074 | [Run every after-upgrade step in one job](0074-run-every-after-upgrade-step-in-one-job.md) | Accepted; exclusive resource amended in place (2026-12-06) |
| 0075 | [Rehearse raw upgrades](0075-rehearse-raw-upgrades.md) | Accepted |
| 0076 | [Reserve major versions for shape changes](0076-reserve-major-versions-for-shape-changes.md) | Accepted; fix-only releases amended by 0082 |
| 0077 | [Pair source refreshes with described audit schedules](0077-pair-source-refreshes-with-described-audit-schedules.md) | Accepted; starting state amended by 0088, which run reads a table by 0089 |
| 0078 | [Keep a week of DuckLake history](0078-keep-a-week-of-ducklake-history.md) | Accepted; settle period amended in place (2026-12-06); amended by 0090 |
| 0079 | [Build only what changed since the last build](0079-build-only-what-changed-since-the-last-build.md) | Accepted by the owner on 2026-12-06; amended by 0086 and 0093 |
| 0080 | [Count a run as a load by its tag](0080-count-a-run-as-a-load-by-its-tag.md) | Accepted |
| 0081 | [Give each Google Sheets tab its own job](0081-give-each-google-sheets-tab-its-own-job.md) | Accepted |
| 0082 | [Release every passing push to main](0082-release-every-passing-push-to-main.md) | Accepted by the owner on 2026-12-06; push releases amended by 0083 |
| 0083 | [Ship nightly on each push, and stable each night](0083-ship-nightly-on-each-push-and-stable-each-night.md) | Accepted by the owner on 2026-12-06 |
| 0084 | [Store DuckLake data in a bucket](0084-store-ducklake-data-in-a-bucket.md) | Accepted for Pipelines #293; extended by 0094 |
| 0085 | [Fence DuckLake writes while backing up the warehouse](0085-fence-ducklake-writes-during-backup.md) | Accepted for Pipelines #294 |
| 0086 | [Build only the tables a load affects](0086-build-only-the-tables-a-load-affects.md) | Accepted by the owner on 2026-12-06; amended by 0093 |
| 0087 | [Relocate DuckLake files under a writer hold](0087-relocate-ducklake-files-under-a-writer-hold.md) | Accepted for Pipelines #295 |
| 0088 | [Turn audit schedules on with their refresh](0088-turn-audit-schedules-on-with-their-refresh.md) | Accepted |
| 0089 | [Let a table say which scheduled run reads it](0089-let-a-table-say-which-scheduled-run-reads-it.md) | Accepted |
| 0090 | [Batch DuckLake expiry, vacuum the catalog, and compact sources](0090-batch-ducklake-expiry-vacuum-catalog-and-compact-sources.md) | Accepted |
| 0091 | [Encrypt source settings for ingestion](0091-encrypt-source-settings-for-ingestion.md) | Accepted |
| 0092 | [Restrict system calls in Python pipe processes](0092-restrict-system-calls-in-python-pipe-processes.md) | Accepted |
| 0093 | [Check only affected data after loads](0093-check-only-affected-data-after-loads.md) | Accepted |
| 0094 | [Reuse DuckLake Parquet blocks between dbt runs](0094-reuse-ducklake-parquet-blocks-between-dbt-runs.md) | Accepted; extended by 0095 |
| 0095 | [Share DuckLake blocks between loads and builds](0095-share-ducklake-blocks-between-loads-and-builds.md) | Accepted |
| 0096 | [Add MotherDuck as a serving warehouse](0096-add-motherduck-as-a-serving-warehouse.md) | Proposed for Pipelines #487 |

## Convention

- Allocate the next four-digit sequence number when adding a record. Numbers
  represent creation chronology; never reuse or renumber them.
- Name files `NNNN-present-tense-imperative-title.md`.
- Use the Nygard sections: Status, Context, Decision, and Consequences. Include
  the date and keep one independently changeable decision per record.
- Use `Proposed`, `Accepted`, `Rejected`, `Deprecated`, or `Superseded by`
  followed by a link to the new record as the status.
- Preserve an accepted record's original rationale. To change its decision,
  create a new record, link to the old one, and update the old record's status
  and its status in the table above. Use a dated addendum for clarifications.
- `python3 scripts/adr_index.py --write` builds the table's rows from the
  records, so do not add, order or title a row by hand. It keeps each status
  cell: write there what the record's Status says now, with the records that
  changed it.
- Use the [repository ADR skill](../../.agents/skills/architecture-decision-record-skill/SKILL.md)
  when writing records.
