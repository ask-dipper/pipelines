"""Look at a raw dataset a load writes (ADR 0055).

A tool that helps a person build on raw data, such as Dipper, starts
``raw_look`` with the ``dataset`` a load's ``analytics/dataset`` tag names.
The run reads the warehouse's own list of that dataset's tables and columns
and, for one named ``table``, up to 5 rows, and reports them as run metadata,
which Dagster's API returns. It loads and changes nothing. Any other dataset
is refused, so the job never reads staging, marts or a scratch dataset.
"""

import os
from dataclasses import asdict

import dagster as dg
from analytics_client_config.run_tags import CHECK_LANE, DATASET, startable_tags
from pydantic import Field

from analytics_ingestion.kit.raw_look import LookFailed, Report, look_at

JOB_NAME = "raw_look"
MAX_SECONDS = 300


class RawLookConfig(dg.Config):
    """Which raw dataset to look at."""

    dataset: str = Field(
        description=(
            "The dataset to look at: one a load's analytics/dataset tag names, "
            "such as raw_klaviyo or raw_shopify_orders."
        )
    )
    table: str = Field(
        default="",
        description=(
            "One table of the dataset, to also read up to 5 of its rows. Leave "
            "it out to list every table with its columns and no rows."
        ),
    )


def loaded_datasets(repository: dg.RepositoryDefinition) -> set[str]:
    """Every dataset a load in ``repository`` names, in lowercase."""
    load = startable_tags("load")
    return {
        job.tags[DATASET].lower()
        for job in repository.get_all_jobs()
        if load.items() <= job.tags.items() and job.tags.get(DATASET)
    }


def refusal(allowed: set[str], dataset: str) -> str | None:
    """Why ``dataset`` may not be looked at, or None when a load writes it."""
    if dataset.lower() in allowed:
        return None
    names = ", ".join(sorted(allowed)) or "none"
    return f"No load here writes {dataset}. Loads write: {names}."


def metadata(report: Report) -> dict[str, dg.MetadataValue]:
    return {
        "dataset": dg.MetadataValue.text(report.dataset),
        "tables": dg.MetadataValue.json([asdict(table) for table in report.tables]),
    }


@dg.op(
    description="Read a raw dataset's tables and columns, and one table's rows.",
    out=dg.Out(dg.Nothing),
)
def look_at_raw_dataset(
    context: dg.OpExecutionContext, config: RawLookConfig
) -> dg.Output[None]:
    refused = refusal(loaded_datasets(context.repository_def), config.dataset)
    if refused is not None:
        raise dg.Failure(refused)
    try:
        report = look_at(os.environ, config.dataset, config.table.strip() or None)
    except (LookFailed, ValueError) as error:
        raise dg.Failure(str(error)) from None
    context.log.info("Looked at %s: %d tables", report.dataset, len(report.tables))
    return dg.Output(None, metadata=metadata(report))


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[look_at_raw_dataset]),
    description=(
        "Look at a raw dataset a load writes: list its tables with each "
        "column and type as the warehouse stores them, or, for one table, "
        "also read up to 5 of its rows. Loads and changes nothing. Rows are "
        "raw source rows and may hold personal data. Refuses a dataset no "
        "load here writes."
    ),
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
