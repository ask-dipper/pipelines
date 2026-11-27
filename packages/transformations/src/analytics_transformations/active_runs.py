"""The runs still to finish, which a drop must not delete from under
(ADR 0061)."""

import dagster as dg

from analytics_transformations.manifest_values import mapping

ACTIVE = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
    dg.DagsterRunStatus.CANCELING,
]


def active_runs(instance: dg.DagsterInstance, job: str) -> list[dg.DagsterRun]:
    """The runs of ``job`` that are queued, starting, running or canceling."""
    records = instance.get_run_records(
        filters=dg.RunsFilter(job_name=job, statuses=ACTIVE)
    )
    return [record.dagster_run for record in records]


def run_setting(run: dg.DagsterRun, op: str, name: str) -> object:
    """The value a run's configuration gives ``op``'s setting ``name``, or None."""
    try:
        ops = mapping(run.run_config.get("ops"))
        return mapping(mapping(ops.get(op)).get("config")).get(name)
    except ValueError:
        return None
