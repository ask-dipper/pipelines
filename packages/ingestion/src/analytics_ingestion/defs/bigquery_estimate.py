"""A read-only, named lookup. No load, materialization or build."""

import os
from datetime import datetime

import dagster as dg
from analytics_client_config.run_tags import CHECK_LANE, startable_tags
from dlt.extract.exceptions import ResourceExtractionError
from google.auth.exceptions import GoogleAuthError
from google.cloud.exceptions import GoogleCloudError
from pydantic import Field
from sqlalchemy.exc import SQLAlchemyError

from analytics_ingestion.bigquery.estimate import ACCURACY, FIELDS, preview
from analytics_ingestion.client import client_config

__all__ = ["ACCURACY", "FIELDS", "JOB_NAME", "MAX_SECONDS", "job"]

JOB_NAME = "bigquery_estimate"
MAX_SECONDS = 120


class EstimateConfig(dg.Config):
    connection: str = Field(description="The configured BigQuery connection name.")
    table: str = Field(description="The logical table listed on this connection.")
    start: str = Field(description="Inclusive ISO 8601 instant with an offset.")
    end: str = Field(description="Exclusive ISO 8601 instant with an offset.")


@dg.op(out=dg.Out(dg.Nothing))
def estimate(config: EstimateConfig) -> dg.Output[None]:
    try:
        result = preview(
            client_config(),
            os.environ,
            (config.connection, config.table),
            (datetime.fromisoformat(config.start), datetime.fromisoformat(config.end)),
        )
    except (
        ValueError,
        OSError,
        GoogleCloudError,
        GoogleAuthError,
        SQLAlchemyError,
        ResourceExtractionError,
    ):
        raise dg.Failure(
            "BigQuery estimate unavailable. Check the configured table, interval "
            "and service account permissions. No load was started.",
            allow_retries=False,
        ) from None
    return dg.Output(None, metadata={"estimate": dg.MetadataValue.json(result)})


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[estimate]),
    description="Estimate one configured BigQuery table read and its optional "
    "deletion scan with dry runs. Does not load rows or change schedules.",
    executor_def=dg.in_process_executor,
    tags={
        **startable_tags("lookup"),
        **CHECK_LANE,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS),
    },
)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(jobs=[job])
