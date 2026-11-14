"""Dagster pieces the Shopify sources share (ADR 0024): the reject check.

Schedules come from ``kit.dagster.build_schedules``.
"""

from datetime import datetime, timedelta

import dagster as dg

from analytics_ingestion.shopify.load_cycle import CycleReport

REJECT_CHECK = "open_rejects"
REJECT_GRACE = timedelta(hours=24)


def reject_check(
    report: CycleReport, now: datetime, name: str = REJECT_CHECK
) -> dg.AssetCheckResult:
    """Warn while any reject is open; fail once one has been open a day."""
    oldest = report.oldest_open_reject
    if oldest is None:
        return dg.AssetCheckResult(check_name=name, passed=True)
    overdue = now - oldest > REJECT_GRACE
    return dg.AssetCheckResult(
        check_name=name,
        passed=False,
        severity=dg.AssetCheckSeverity.ERROR if overdue else dg.AssetCheckSeverity.WARN,
        metadata={
            "open_rejects": report.open_rejects,
            "oldest_hours": round((now - oldest).total_seconds() / 3600, 1),
        },
    )
