"""Read what a Dagster run reported and evaluate schedule ticks."""

from dataclasses import dataclass
from datetime import datetime
from typing import cast

import dagster as dg
from dagster._core.definitions.run_request import InstigatorType
from dagster._core.remote_origin import (
    InProcessCodeLocationOrigin,
    RemoteInstigatorOrigin,
    RemoteRepositoryOrigin,
)
from dagster._core.scheduler.instigation import (
    InstigatorState,
    InstigatorStatus,
    ScheduleInstigatorData,
)
from dagster._core.types.loadable_target_origin import LoadableTargetOrigin


def report(result: dg.ExecuteInProcessResult) -> dict[str, object]:
    """What the one op of a run reported: its output's metadata, by name."""
    [output] = [
        event.step_output_data.metadata
        for event in result.all_events
        if event.is_successful_output
    ]
    return {key: value.value for key, value in output.items()}


def turn_on_refresh(
    instance: dg.DagsterInstance, schedule: dg.ScheduleDefinition
) -> None:
    """Turn on the refresh schedule of ``schedule``'s job, as a person does in
    Dagster: an audit schedule runs only while it is on."""
    name = f"{schedule.job_name.removesuffix('_load')}_refresh_schedule"
    location = InProcessCodeLocationOrigin(LoadableTargetOrigin(module_name="tests"))
    origin = RemoteInstigatorOrigin(RemoteRepositoryOrigin(location, "repo"), name)
    if instance.get_instigator_state(origin.get_id(), origin.get_selector().get_id()):
        return
    _ = instance.add_instigator_state(
        InstigatorState(
            origin,
            InstigatorType.SCHEDULE,
            InstigatorStatus.RUNNING,
            ScheduleInstigatorData("* * * * *"),
        )
    )


@dataclass(frozen=True)
class Tick:
    requests: list[dg.RunRequest]
    skip_message: str | None


def tick(
    schedule: dg.ScheduleDefinition,
    at: datetime,
    *,
    running: str | None = None,
    status: dg.DagsterRunStatus = dg.DagsterRunStatus.STARTED,
) -> Tick:
    """Evaluate ``schedule`` at ``at`` with its job's refresh schedule on, and
    with a ``status`` run of job ``running`` already on the instance when
    given."""
    # Closing the context releases the instance Dagster binds to it.
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance, scheduled_execution_time=at
        ) as context,
    ):
        turn_on_refresh(instance, schedule)
        if running is not None:
            _ = instance.add_run(
                dg.DagsterRun(job_name=running, run_id="busy", status=status)
            )
        # ScheduleExecutionData is not exported, so its fields are untyped here.
        data = schedule.evaluate_tick(context)
        requests = cast(list[dg.RunRequest], data.run_requests or [])
        return Tick(requests, data.skip_message)
