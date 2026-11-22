"""The lane a run queues in (ADR 0057).

Dagster's run coordinator leaves a place for a check of a draft: loads,
history and reconciliation queue in the work lane, and a check has a lane of
its own. Where the instance has room, loads of different datasets run
together; each job's exclusive-resource tag keeps one dataset's runs apart.
"""

RUN_LANE = "analytics/run-lane"
WORK_LANE = {RUN_LANE: "work"}
CHECK_LANE = {RUN_LANE: "check"}
