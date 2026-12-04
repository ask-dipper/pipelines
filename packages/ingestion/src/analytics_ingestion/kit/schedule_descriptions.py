"""Operator descriptions for windowed-source schedules (ADR 0077)."""

from analytics_ingestion.kit.plan import Plan, snapshot_keys, windowed_keys
from analytics_ingestion.kit.windowed import WindowedSource


def _days(count: int) -> str:
    return f"{count} {'day' if count == 1 else 'days'}"


def _default_narrow_refresh(plan: Plan) -> str:
    verb = "Incrementally read" if plan.incremental else "Read"
    return f"{verb} today's active partitions, recovering missed days."


def _default_refresh(source: WindowedSource, plan: Plan) -> str:
    has_windowed = bool(windowed_keys(source))
    has_snapshots = bool(snapshot_keys(source, plan.weekly))
    if not has_windowed:
        return "Reload snapshot tables."
    span = (
        "today's partitions"
        if plan.rerun_days == 0
        else (f"today and the last {_days(plan.rerun_days)}")
    )
    if has_snapshots:
        return f"Read {span}, and reload snapshot tables."
    return f"Read {span}."


def refresh_description(source: WindowedSource, plan: Plan, *, narrow: bool) -> str:
    """Operator description for ``<prefix>_refresh_schedule``."""
    if narrow:
        return plan.schedule_descriptions.narrow_refresh or _default_narrow_refresh(
            plan
        )
    return plan.schedule_descriptions.refresh or _default_refresh(source, plan)


def daily_audit_description(source: WindowedSource, plan: Plan) -> str:
    """Operator description for ``<prefix>_daily_audit_schedule``."""
    if plan.schedule_descriptions.daily_audit:
        return plan.schedule_descriptions.daily_audit
    has_snapshots = bool(snapshot_keys(source, plan.weekly))
    if plan.rerun_days == 0:
        return (
            "Reload snapshot tables and audit today's partitions once a day."
            if has_snapshots
            else "Audit today's partitions once a day."
        )
    span = _days(plan.rerun_days)
    if has_snapshots:
        return f"Reload snapshot tables and reread the last {span} once a day."
    return f"Reread the last {span} once a day."


def weekly_audit_description(plan: Plan) -> str:
    """Operator description for ``<prefix>_weekly_audit_schedule``."""
    if plan.schedule_descriptions.weekly_audit:
        return plan.schedule_descriptions.weekly_audit
    if plan.weekly and plan.weekly_rereads:
        return "Reload slow snapshot tables and reread long-window tables every Sunday."
    if plan.weekly:
        return "Reload slow snapshot tables every Sunday."
    return "Reread long-window tables every Sunday."


def table_refresh_description(source: WindowedSource, table: str) -> str:
    """Operator description for a single-table ``<table>_refresh_schedule``."""
    return f"Reload the {table} table for {source.name}."
