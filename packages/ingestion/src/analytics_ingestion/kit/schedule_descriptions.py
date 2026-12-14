"""Operator descriptions for windowed-source schedules (ADR 0077).

Every number of days and every table a description names comes from the
plan; a declaration only names what its windowed rows are (``Plan.rows``).
"""

from analytics_ingestion.kit.plan import Plan, snapshot_keys, windowed_keys
from analytics_ingestion.kit.windowed import WindowedSource

SNAPSHOTS = "Reload snapshot tables"


def _days(count: int) -> str:
    return f"{count} {'day' if count == 1 else 'days'}"


def _rows(plan: Plan) -> str:
    return plan.rows or "windowed tables"


def _with_snapshots(source: WindowedSource, plan: Plan, reads: str) -> str:
    """``reads``, after reloading the source's snapshot tables if it has any
    the refresh and daily audit reload."""
    if snapshot_keys(source, plan.slots.weekly):
        return f"{SNAPSHOTS} and {reads[0].lower()}{reads[1:]}"
    return reads


def refresh_description(source: WindowedSource, plan: Plan, *, narrow: bool) -> str:
    """Operator description for ``<prefix>_refresh_schedule``."""
    if narrow:
        verb = "Incrementally read" if plan.incremental else "Read"
        return f"{verb} today's {_rows(plan)}, recovering missed days."
    if not windowed_keys(source):
        return f"{SNAPSHOTS}."
    rerun = plan.refresh_rerun_days
    span = {0: "today", 1: "today and yesterday"}.get(
        rerun, f"today and the last {_days(rerun)}"
    )
    return _with_snapshots(source, plan, f"Read {span} of {_rows(plan)}.")


def daily_audit_description(source: WindowedSource, plan: Plan) -> str:
    """Operator description for ``<prefix>_daily_audit_schedule``."""
    daily = plan.schedule.audits.daily if plan.schedule else None
    when = "" if daily and daily.calendar else " once a day"
    if plan.rerun_days == 0:
        reads = f"Audit today's {_rows(plan)}{when}."
    else:
        reads = f"Reread the last {_days(plan.rerun_days)} of {_rows(plan)}{when}."
    return _with_snapshots(source, plan, reads)


def weekly_audit_description(plan: Plan) -> str:
    """Operator description for ``<prefix>_weekly_audit_schedule``."""
    parts: list[str] = []
    slots = plan.slots
    if reloaded := sorted(slots.weekly - slots.weekly_days.keys()):
        parts.append(f"reload {', '.join(reloaded)}")
    parts.extend(
        f"{'read' if table in slots.weekly else 'reread'} the last "
        f"{_days(days)} of {table}"
        for table, days in sorted(slots.weekly_days.items())
    )
    text = " and ".join(parts)
    weekly = plan.schedule.audits.weekly if plan.schedule else None
    when = "" if weekly and weekly.calendar else " every Sunday"
    return f"{text[0].upper()}{text[1:]}{when}."


def table_refresh_description(source: WindowedSource, table: str) -> str:
    """Operator description for a single-table ``<table>_refresh_schedule``."""
    return f"Reload the {table} table for {source.name}."
