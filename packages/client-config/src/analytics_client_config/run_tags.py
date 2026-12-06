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
# A successful run of this job loads raw data and can trigger a dbt build.
LOADS_RAW = {"analytics/loads-raw": "true"}
# The lane a run queues in (ADR 0057, ADR 0060). The run coordinator leaves a
# place for a check of a draft: loads, history, reconciliation, dbt builds and
# the docs job queue in the work lane, and a check has a lane of its own.
# Where the instance has room, work runs that write different things run
# together.
RUN_LANE = "analytics/run-lane"
# Marks a run that opens the warehouse. The instance limits these runs to the
# warehouse's writers: one on a DuckDB target, whose runs share a file. Runs
# in the rules lane open no warehouse, so one runs beside them (ADR 0060).
USES_WAREHOUSE = {"analytics/uses-warehouse": "true"}
WORK_LANE = {RUN_LANE: "work", **USES_WAREHOUSE}
CHECK_LANE = {RUN_LANE: "check", **USES_WAREHOUSE}
# A rules-only check of a draft: dbt parse and the model checks, no warehouse.
RULES_LANE = {RUN_LANE: "rules"}
# Runs that share this tag's value never overlap; the run coordinator limits
# each value to one run. It keeps one dataset's runs, or the dbt project's,
# apart.
EXCLUSIVE_RESOURCE = "analytics/exclusive-resource"
# Builds and deletions must not change ownership of a dbt relation under one another.
DBT_PROJECT = {EXCLUSIVE_RESOURCE: "dbt_project"}
# Runs that share this tag's value draw from the same upstream API budget (for
# example, ShopifyQL reports on one shop) and take turns, one at a time.
API_BUDGET = "analytics/api-budget"
