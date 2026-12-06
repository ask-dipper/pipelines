# Client configuration

The `analytics_client_config` package reads a client's `client.yaml`: which sources load, their
schedules, the warehouse, the reporting time zone, alerts, when the client's dbt project builds,
how long a DuckLake keeps its history, and the client's own pipes. Every toolkit service reads the file through it and stops at startup
if it does not parse ([ADR 0030](../../docs/adrs/0030-ship-a-toolkit-with-one-deployment-per-client.md)).
The [sample client](../../examples/sample-client/README.md) has a complete `client.yaml`.

| Module | What it holds |
| --- | --- |
| `__init__.py` | `ClientConfig`, `Sources`, each source's connector (the outside tool it loads from), and `parse` and `load`, which return the typed config or raise `ConfigError` naming the file and the setting |
| `reader.py` | The reader that walks a mapping and names each setting's path in its errors |
| `lanes.py` | Each source's lane: the fastest cadence its load may run at ([ADR 0040](../../docs/adrs/0040-schedule-sources-by-lane.md)) |
| `blocks.py` | Each source block's shape as JSON Schema, published in `contract.json` ([ADR 0048](../../docs/adrs/0048-publish-the-shape-of-each-source-block.md)) |
| `pipes.py` | The client's own pipes that load on a schedule ([ADR 0050](../../docs/adrs/0050-load-a-clients-published-pipes-on-a-schedule.md)) |
| `pipe_repository.py` | Checks the client repository’s commit history for pipe names, including pipes since removed. `load` retains the repository path and pipes folder for this lookup; `parse` has no repository. |
| `platform.py` | Settings around the sources: failed-run alerts, dbt builds and how many days of history a DuckLake keeps ([ADR 0078](../../docs/adrs/0078-keep-a-week-of-ducklake-history.md)) |
| `tables.py` | The tables a connection lists: BigQuery and Snowflake tables and Google Sheets tabs |
| `migrations.py` | Canonical raw dataset/target names and resolution of the ordered renames in each source's `legacy_raw_schemas`, including `<connection>` templates (`SchemaRename`, `renames_for_source`, `renames_for_config`, `migration_fingerprint`) |
| `legacy_state.py` | Payload-free detection of pending legacy dlt load packages and atomic status-file helpers (`pending_legacy_roots`, `pending_migration_sources`, `write_pending_status`, `read_pending_status`) |
| `run_tags.py` | The run and job tags every code location spells the same way |

For Shopify Orders, inventory history, sessions, and landing pages, `retain_from` is the date set by a
confirmed history trim. `history_start` is the first day the loader can request. It can be later
than `retain_from`, but cannot be earlier. An unset `retain_from` leaves the existing behavior
unchanged.

Check one file:

```sh
uv run --directory packages/client-config analytics-client-config check /path/to/client.yaml
```

Run the package's checks with `./scripts/platform local check client-config`.
