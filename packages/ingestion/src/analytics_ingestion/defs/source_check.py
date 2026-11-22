"""Check a draft of a client's own pipe (ADR 0049).

A tool that writes a client's pipe for a person, such as Dipper, commits the
draft to a branch of the client repository and starts ``source_check`` with
that ``ref`` and the pipe's ``name``. The run loads a sample into the scratch
dataset ``check_<name>`` (``client_pipes.check``) and reports what came as run
metadata, which Dagster's API returns. The run fails when the pipe breaks a
rule or doesn't load, with the reason and never a secret. The job registers
only where ``ANALYTICS_CLIENT_REPO`` names the client repository.
"""

import os
from collections.abc import Mapping
from dataclasses import asdict

import dagster as dg
from analytics_client_config.repository import RepositoryError, client_repository
from pydantic import Field

from analytics_ingestion.client_pipes.check import (
    MAX_ROWS,
    MAX_SECONDS,
    SAMPLE_ROWS,
    CheckFailed,
    Report,
    check_pipe,
)
from analytics_ingestion.client_pipes.pipe import PipeError
from analytics_ingestion.kit.dagster import STARTABLE

JOB_NAME = "source_check"


class SourceCheckConfig(dg.Config):
    """Which draft pipe to check."""

    ref: str = Field(
        description=(
            "The branch, tag or commit ID in the client repository that holds "
            "the draft."
        )
    )
    name: str = Field(
        description=(
            "The pipe's name: its file is pipes/<name>.yaml, with "
            "pipes/<name>.py where a resource names a Python function, and "
            "its settings file <name>.json. Lowercase letters, digits and "
            "underscores."
        )
    )


def metadata(report: Report) -> dict[str, dg.MetadataValue]:
    return {
        "commit": dg.MetadataValue.text(report.commit),
        "dataset": dg.MetadataValue.text(report.dataset),
        "hosts": dg.MetadataValue.json(list(report.hosts)),
        "tables": dg.MetadataValue.json([asdict(table) for table in report.tables]),
    }


@dg.op(
    description="Load a sample of the draft pipe into its scratch dataset.",
    out=dg.Out(dg.Nothing),
)
def check_source_draft(
    context: dg.OpExecutionContext, config: SourceCheckConfig
) -> dg.Output[None]:
    try:
        report = check_pipe(os.environ, config.ref, config.name)
    except (PipeError, RepositoryError, CheckFailed) as error:
        raise dg.Failure(str(error)) from None
    context.log.info("Pipe %s loaded into %s", config.name, report.dataset)
    return dg.Output(None, metadata=metadata(report))


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[check_source_draft]),
    description=(
        "Check a draft of a client's own pipe from a branch or commit of its "
        f"repository: load at most {MAX_ROWS:,} rows from each resource, within "
        f"{MAX_SECONDS // 60} minutes, into the scratch dataset check_<name>, "
        "sending requests only to the hosts the pipe lists. A resource's "
        "Python function runs in a process of its own that holds no key, and "
        "its requests go through the same hosts. Reports each table's rows, "
        f"columns and up to {SAMPLE_ROWS} sample rows. Needs the client "
        "repository mounted and the pipe's settings file."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **STARTABLE,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS + 300),
    },
)


def build_definitions(env: Mapping[str, str]) -> dg.Definitions:
    """The job registers only where the client repository is mounted."""
    if client_repository(env) is None:
        return dg.Definitions()
    return dg.Definitions(jobs=[job])


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(os.environ)
