"""Run Dagster jobs and evaluate schedule ticks against fake shops."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import cast

import dagster as dg
from analytics_client_config import parse

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.shopify.client import Transport

# The window a manual load reads, as run configuration.
WINDOW: dict[str, object] = {
    "start": "2026-10-01T00:00:00+00:00",
    "end": "2026-10-01T01:00:00+00:00",
}

_SHOPS: dict[str, Transport] = {}


class Shops:
    """The fake shop each test root reads from; the ``shops`` fixture owns it.

    A Dagster resource is configuration, so the fake resource finds its shop by
    root instead of holding it.
    """

    def __setitem__(self, root: Path, shop: Transport) -> None:
        _SHOPS[str(root)] = shop

    def clear(self) -> None:
        _SHOPS.clear()


def shop_for(root: str) -> Transport:
    return _SHOPS[root]


def listed(source: str) -> ClientConfig:
    """A client configuration that lists ``source`` without options."""
    return parse(
        "version: 1\nclient: fixture\nreporting_time_zone: UTC\n"
        f"warehouse: snowflake\nsources:\n  {source}:\n"
    )


def launch(
    defs: dg.Definitions,
    job: str,
    resources: Mapping[str, object],
    config: Mapping[str, object],
) -> dg.ExecuteInProcessResult:
    """Execute ``job`` in process with ``resources`` and the config of its
    one op; a failure is in the result, not raised."""
    resolved = dg.Definitions(
        assets=defs.assets, jobs=defs.jobs, resources=resources
    ).resolve_job_def(job)
    op = resolved.graph.node_names()[0]
    with dg.instance_for_test() as instance:
        return resolved.execute_in_process(
            instance=instance,
            run_config={"ops": {op: {"config": config}}},
            raise_on_error=False,
        )


def assert_fails_without_retry(result: dg.ExecuteInProcessResult, message: str) -> None:
    assert not result.success
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    assert message in str(failure.step_failure_data.error)
    assert not any(e.event_type_value == "STEP_UP_FOR_RETRY" for e in result.all_events)


def report(result: dg.ExecuteInProcessResult) -> dict[str, object]:
    """What the one op of a run reported: its output's metadata, by name."""
    [output] = [
        event.step_output_data.metadata
        for event in result.all_events
        if event.is_successful_output
    ]
    return {key: value.value for key, value in output.items()}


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
    """Evaluate ``schedule`` at ``at``, with a ``status`` run of job ``running``
    already on the instance when given."""
    # Closing the context releases the instance Dagster binds to it.
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance, scheduled_execution_time=at
        ) as context,
    ):
        if running is not None:
            _ = instance.add_run(
                dg.DagsterRun(job_name=running, run_id="busy", status=status)
            )
        # ScheduleExecutionData is not exported, so its fields are untyped here.
        data = schedule.evaluate_tick(context)
        requests = cast(list[dg.RunRequest], data.run_requests or [])
        return Tick(requests, data.skip_message)


def tick_config(
    schedule: dg.ScheduleDefinition, at: datetime, op: str
) -> dict[str, object]:
    """The run configuration of ``op`` in the one run ``schedule`` requests."""
    [request] = tick(schedule, at).requests
    return cast(dict[str, object], request.run_config["ops"][op]["config"])


type Build = Callable[[ClientConfig], dg.Definitions]
