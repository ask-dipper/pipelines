"""Run tags every code location spells the same way.

Dagster's run coordinator and tools such as Dipper read these tags off jobs in
any code location, so each has one spelling here and the packages that build
jobs import it.
"""

# Marks a job that a person or an outside tool may start by hand: one that is
# safe to repeat, with a description and described run settings that Dagster's
# API reports, and that contract.json lists (ADR 0042). Reconciliation, history
# and trial jobs carry no mark.
STARTABLE = {"analytics/startable": "true"}
# The lane a run queues in (ADR 0054). The run coordinator runs one run of each
# lane at a time. Loads, history, reconciliation, dbt builds and the docs job
# share the work lane, so none overlaps another; a check of a draft has a lane
# of its own, and runs beside a load where the instance has room for both.
RUN_LANE = "analytics/run-lane"
WORK_LANE = {RUN_LANE: "work"}
CHECK_LANE = {RUN_LANE: "check"}
