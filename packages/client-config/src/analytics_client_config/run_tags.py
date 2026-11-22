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
# The lane a run queues in (ADR 0057). The run coordinator leaves a place for
# a check of a draft: loads, history, reconciliation, dbt builds and the docs
# job queue in the work lane, and a check has a lane of its own. Where the
# instance has room, work runs that write different things run together.
RUN_LANE = "analytics/run-lane"
WORK_LANE = {RUN_LANE: "work"}
CHECK_LANE = {RUN_LANE: "check"}
# Runs that share this tag's value never overlap; the run coordinator limits
# each value to one run. It keeps one dataset's runs, or the dbt project's,
# apart.
EXCLUSIVE_RESOURCE = "analytics/exclusive-resource"
