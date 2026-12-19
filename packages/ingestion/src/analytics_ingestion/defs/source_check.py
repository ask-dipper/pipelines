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
from analytics_client_config.pipe_repository import REPO_VARIABLE, PipeFileError
from analytics_client_config.run_tags import CHECK_LANE, startable_tags
from pydantic import Field

from analytics_ingestion.client_pipes.check import (
    MAX_SECONDS,
    CheckFailed,
    Report,
    check_pipe,
)
from analytics_ingestion.client_pipes.code_rules import PipeError
from analytics_ingestion.kit.dagster import active_runs, run_setting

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
    except CheckFailed as error:
        raise dg.Failure(str(error), metadata=error.reason.metadata()) from None
    except (PipeError, PipeFileError) as error:
        raise dg.Failure(str(error)) from None
    context.log.info("Pipe %s loaded into %s", config.name, report.dataset)
    return dg.Output(None, metadata=metadata(report))


def active_check(instance: dg.DagsterInstance, name: str) -> dg.DagsterRun | None:
    """A check of pipe ``name`` that is queued or running, and so still
    writes its scratch dataset; None when there is none."""
    for run in active_runs(instance, job=JOB_NAME):
        if run_setting(run, check_source_draft.name, "name") == name:
            return run
    return None


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[check_source_draft]),
    description=(
        "Check a draft of a client's own pipe from a branch or commit of its "
        "repository: load at most 1,000 rows from each resource, within 10 "
        "minutes, into the scratch dataset check_<name>, sending requests "
        "only to the hosts the pipe lists. A resource's Python function runs "
        "in a process of its own that holds no key, and its requests go "
        "through the same hosts. Reports each table's rows, columns "
        "and up to 5 sample rows. Needs the client repository mounted and the "
        "pipe's settings file."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **startable_tags("check"),
        **CHECK_LANE,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS + 300),
    },
)


def build_definitions(env: Mapping[str, str]) -> dg.Definitions:
    """The job registers only where the client repository is mounted."""
    if not env.get(REPO_VARIABLE, "").strip():
        return dg.Definitions()
    return dg.Definitions(jobs=[job])


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(os.environ)
