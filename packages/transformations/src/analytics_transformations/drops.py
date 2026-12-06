"""What the jobs that drop dbt relations share (ADR 0061): the runs still to
finish, which a drop must not delete from under, and what the drop macros
(``dbt/macros/drops.sql``) say they dropped."""

import dagster as dg

from analytics_transformations.manifest_values import mapping

# The line the drop macros print for each schema or relation they drop.
DROPPED = "analytics-dropped "
# The macro that drops every schema of the namespace it runs in.
DROP_NAMESPACE = "analytics_drop_namespace"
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


def dropped(output: str) -> list[str]:
    """What a drop macro says it dropped, in order."""
    found: list[str] = []
    for line in output.splitlines():
        _, marked, name = line.partition(DROPPED)
        if marked and name.strip():
            found.append(name.strip())
    return found
