"""The lane a run queues in, and what a run writes alone (ADR 0057).

Dagster's run coordinator leaves a place for a check of a draft: builds and
the docs job queue in the work lane with loads, and a check has a lane of its
own. Where the instance has room, a build runs beside a load. Two runs that
write the dbt project's models or pages never overlap, so the build and the
docs job share one exclusive resource.
"""

RUN_LANE = "analytics/run-lane"
WORK_LANE = {RUN_LANE: "work"}
CHECK_LANE = {RUN_LANE: "check"}
# Runs that share this tag's value never overlap; the run coordinator limits
# each value to one run.
DBT_PROJECT = {"analytics/exclusive-resource": "dbt_project"}
