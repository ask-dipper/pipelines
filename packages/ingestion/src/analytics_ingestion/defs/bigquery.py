"""One job per client.yaml BigQuery connection, with an optional schedule.

Each connection registers asset ``raw/bigquery/<name>`` for all its tables,
job ``bigquery_<name>_load`` and, with a ``schedule`` block, the stopped
schedule ``bigquery_<name>_refresh_schedule`` at the ``schedule.refresh``
cadence (``kit.dagster.manual_capture``).
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.bigquery.runtime import dataset_name, load_connection
from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load, Metadata, manual_capture

SOURCE = "bigquery"


def _connection(
    config: ClientConfig, env: Mapping[str, str], name: str
) -> dg.Definitions:
    connection = config.sources.bigquery[name]
    tables = ", ".join(f"{t} ({s.mode})" for t, s in connection.tables.items())

    def run(run_env: Mapping[str, str]) -> Metadata:
        metadata: Metadata = {}
        for report in load_connection(run_env, name):
            metadata[f"{report.table}_rows"] = report.row_count
            metadata[f"{report.table}_load_ids"] = list(report.load_ids)
        return metadata

    return manual_capture(
        config,
        env,
        source=SOURCE,
        connection=name,
        asset=name,
        job=Load(f"bigquery_{name}_load", dataset_name(name)),
        kinds={"dlt", "bigquery"},
        description=(
            f"BigQuery {connection.project}.{connection.dataset} tables loaded "
            f"into raw_{name}: {tables}."
        ),
        run=run,
        schedule=connection.schedule,
    )


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    return dg.Definitions.merge(
        *(_connection(config, env, name) for name in config.sources.bigquery)
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
