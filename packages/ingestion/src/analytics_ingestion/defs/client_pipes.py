"""Scheduled loads of a client's published pipes (ADR 0050).

Each pipe ``pipes`` in client.yaml lists gets one serialized, startable job,
``pipe_<name>_load``, that loads the pipe as the client repository's latest
commit holds it into ``raw_<name>`` (``client_pipes.load``). A listed pipe
with a ``schedule`` also gets ``pipe_<name>_refresh_schedule`` at the cadence
``schedule.refresh`` names, in the client's reporting time zone, stopped at
first and tagged with that setting so a tool such as Dipper can change it.

The definitions read only client.yaml. The pipe's file and its settings file
are read when a run starts, so a pipe that is missing or breaks a rule fails
its own run with the reason and never stops the other loads. Listing a pipe
where no client repository is mounted stops definitions loading, as a missing
settings file does for a toolkit source.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config import Refresh
from analytics_client_config.lanes import PIPE_LANE, in_lane

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.client_pipes.load import LoadFailed, dataset_name, load_pipe
from analytics_ingestion.client_pipes.pipe import PipeError
from analytics_ingestion.client_pipes.repository import REPO_VARIABLE, PipeFileError
from analytics_ingestion.kit.dagster import (
    CADENCE_SETTING,
    CADENCES_ALLOWED,
    DEFAULT_MAX_RUNTIME,
    STARTABLE,
    job_tags,
    refresh_schedule,
)


def job_name(pipe: str) -> str:
    return f"pipe_{pipe}_load"


def cadence_tags(pipe: str) -> dict[str, str]:
    """The tags of the schedule that ``pipes.<pipe>.schedule.refresh`` times."""
    return {
        CADENCE_SETTING: f"pipes.{pipe}.schedule.refresh",
        CADENCES_ALLOWED: " ".join(in_lane(PIPE_LANE)),
    }


def _pipe_definitions(config: ClientConfig, pipe: str) -> dg.Definitions:
    description = (
        f"The client's own pipe {pipe}, as its repository's latest commit holds "
        f"pipes/{pipe}.yaml, loaded into {dataset_name(pipe)}. Requests go only "
        "to the hosts the pipe lists."
    )

    @dg.asset(
        name=f"pipe_{pipe}_raw",
        key_prefix=["raw", pipe],
        group_name=pipe,
        kinds={"dlt"},
        description=description,
    )
    def materialize() -> dg.MaterializeResult[None]:
        try:
            metadata = load_pipe(os.environ, pipe)
        except (PipeError, PipeFileError, LoadFailed) as error:
            raise dg.Failure(str(error)) from None
        return dg.MaterializeResult(value=None, metadata=metadata)

    job = job_name(pipe)
    # The pinned Dagster factory's return type is partially untyped.
    load = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
        name=job,
        selection=[materialize],
        description=description,
        tags={
            **job_tags(f"pipe-{pipe.replace('_', '-')}", DEFAULT_MAX_RUNTIME),
            **STARTABLE,
        },
    )
    refresh = config.pipes[pipe].refresh
    if refresh is None:
        return dg.Definitions(assets=[materialize], jobs=[load])
    timer = refresh_schedule(
        job,
        tags=cadence_tags(pipe),
        schedule=Refresh(refresh),
        time_zone=config.reporting_time_zone,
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
