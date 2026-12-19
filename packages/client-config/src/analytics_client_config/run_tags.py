"""Run tags every code location spells the same way.

Dagster's run coordinator and tools such as Dipper read these tags off jobs in
any code location, so each has one spelling here and the packages that build
jobs import it.
"""

from typing import Literal

# Marks a job that a person or an outside tool may start by hand: one that is
# safe to repeat, with a description and described run settings that Dagster's
# API reports, and that contract.json lists (ADR 0042). Reconciliation, history
# and trial jobs carry no mark.
STARTABLE = {"analytics/startable": "true"}
JOB_ROLE = "analytics/job-role"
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

# Names the dataset a startable load's rows land in, so a tool such as Dipper
# can say where a source's data goes. A name only, never where the warehouse is
# or how to sign in to it.
DATASET = "analytics/dataset"
# Tags on a schedule whose cadence client.yaml sets, so a tool such as Dipper
# can change it: the setting's path, and the cadences the source's lane allows,
# fastest first and separated by spaces.
CADENCE_SETTING = "analytics/cadence-setting"
CADENCES_ALLOWED = "analytics/cadences"
# Role a schedule plays for its job (ADR 0077): live refresh vs queued daily
# or weekly audit.
SCHEDULE_ROLE = "analytics/schedule-role"
ScheduleRole = Literal["refresh", "daily_audit", "weekly_audit"]
REFRESH_ROLE: ScheduleRole = "refresh"
DAILY_AUDIT_ROLE: ScheduleRole = "daily_audit"
WEEKLY_AUDIT_ROLE: ScheduleRole = "weekly_audit"
# The path of the setting that names a daily or weekly run's time of day, on
# both refresh and audit schedules (ADR 0063, ADR 0077).
TIME_SETTING = "analytics/time-setting"
# Base rule and the applied calendar, for schedule discovery and verification.
CALENDAR = "analytics/calendar"
DEPENDENCY_DAY = "analytics/dependency-day"
# The loads the dbt build sensor saw.
AFTER_LOADS = "analytics/after-loads"
# A windowed table's scheduled refresh reads its partitions from this instant
# on (``kit.incremental`` in ingestion).
READ_FROM = "analytics/read_from"
# The migration plan requested by the raw upgrade sensor.
FINGERPRINT_TAG = "analytics/raw-upgrade-fingerprint"


def startable_tags(
    role: Literal["load", "build", "lookup", "check", "maintenance"],
) -> dict[str, str]:
    """A manual launch is permitted; its role says what the job does, not its lane."""
    return {**STARTABLE, JOB_ROLE: role}
