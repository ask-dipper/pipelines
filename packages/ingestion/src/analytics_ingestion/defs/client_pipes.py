"""Scheduled loads of a client's published pipes (ADR 0050).

Each pipe ``pipes`` in client.yaml lists gets one serialized, startable job,
``pipe_<name>_load``, that loads the pipe as the client repository's latest
commit holds it into ``raw_<name>`` (``client_pipes.load``). A listed pipe
with a ``schedule`` also gets ``pipe_<name>_refresh_schedule`` at the cadence
``schedule.refresh`` names, at the time of day ``schedule.at`` names if any,
in the client's reporting time zone, stopped at first and tagged with those
settings so a tool such as Dipper can change them.

The definitions read only client.yaml. The pipe's file and its settings file
are read when a run starts, so a pipe that is missing or breaks a rule fails
its own run with the reason and never stops the other loads. Listing a pipe
where no client repository is mounted stops definitions loading, as a missing
settings file does for a toolkit source.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.lanes import PIPE_LANE, in_lane
from analytics_client_config.pipe_repository import REPO_VARIABLE, PipeFileError

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.client_pipes.code_rules import PipeError
from analytics_ingestion.client_pipes.load import LoadFailed, dataset_name, load_pipe
from analytics_ingestion.kit.dagster import (
    DEFAULT_MAX_RUNTIME,
    ScheduleSpec,
    dataset_tag,
    job_tags,
    load_job,
    refresh_schedule,
    schedule_tags,
)
from analytics_ingestion.kit.raw_assets import pipe_path
from analytics_ingestion.kit.runtime import pipe_resource_tag


def job_name(pipe: str) -> str:
    return f"pipe_{pipe}_load"


def cadence_tags(pipe: str) -> dict[str, str]:
    """The tags of the schedule that ``pipes.<pipe>.schedule`` times."""
    return schedule_tags(f"pipes.{pipe}", in_lane(PIPE_LANE))


def _pipe_definitions(config: ClientConfig, pipe: str) -> dg.Definitions:
    description = (
        f"The client's own pipe {pipe}, as its repository's latest commit holds "
        f"pipes/{pipe}.yaml, loaded into {dataset_name(pipe)}. Requests go only "
        "to the hosts the pipe lists."
    )

    @dg.asset(
        key=dg.AssetKey(pipe_path(pipe)),
        group_name=pipe,
        kinds={"dlt"},
        description=description,
    )
    def materialize() -> dg.MaterializeResult[None]:
        try:
            metadata = load_pipe(os.environ, pipe)
        except LoadFailed as error:
            raise dg.Failure(str(error), metadata=error.reason.metadata()) from None
        except (PipeError, PipeFileError) as error:
            raise dg.Failure(str(error)) from None
        return dg.MaterializeResult(value=None, metadata=metadata)

    job = job_name(pipe)
    resource = pipe_resource_tag(pipe)
    tags = {
        **job_tags(resource, DEFAULT_MAX_RUNTIME),
        **dataset_tag(dataset_name(pipe)),
    }
    load = load_job(job, [materialize], tags)
    schedule = config.pipes[pipe].schedule
    if schedule is None:
        return dg.Definitions(assets=[materialize], jobs=[load])
    timer = refresh_schedule(
        ScheduleSpec(job, cadence_tags(pipe), f"Refresh the published {pipe} pipe."),
        schedule,
        config.reporting_time_zone,
    )
    return dg.Definitions(assets=[materialize], jobs=[load], schedules=[timer])


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    if not config.pipes:
        return dg.Definitions()
    if not env.get(REPO_VARIABLE, "").strip():
        raise ValueError(
            f"client.yaml lists pipes, which need {REPO_VARIABLE} to name the "
            "client repository"
        )
    return dg.Definitions.merge(
        *(_pipe_definitions(config, pipe) for pipe in sorted(config.pipes))
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
