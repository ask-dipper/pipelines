"""The lane a run queues in (ADR 0054).

Dagster's run coordinator runs one run of each lane at a time. Loads, history
and reconciliation share the work lane, so none overlaps another; a check of a
draft has a lane of its own, and runs beside a load where the instance has
room for both.
"""

RUN_LANE = "analytics/run-lane"
WORK_LANE = {RUN_LANE: "work"}
CHECK_LANE = {RUN_LANE: "check"}
