"""Daily ShopifyQL snapshots with bounded catch-up and recoverable dlt loads.

A refresh rereads yesterday and today and at most one older missing closed day.
The seed is schedule.start, interpreted in the shop's time zone. An explicit day
is a manual/history reload and does not change which days refresh considers.
One day is read completely before its shop/day is atomically replaced. Evidence
is committed afterward: interruption between the two makes the day retryable.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from datetime import time as day_time
from zoneinfo import ZoneInfo

import dlt
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.errors import raising_cause
from analytics_ingestion.kit.writes import open_writes
from analytics_ingestion.shopify.client import (
    ExecutionLimits,
    Transport,
)
from analytics_ingestion.shopify.errors import ShopifyIngestionError
from analytics_ingestion.shopify.jsonvalue import gid
from analytics_ingestion.shopify.load_cycle import new_client
from analytics_ingestion.shopify.pipeline import (
    MERGE,
    SCHEMA_CONTRACT,
    Row,
    column_hints,
    pipeline,
)
from analytics_ingestion.shopify.queries import API_VERSION
from analytics_ingestion.shopify.report_model import EVIDENCE_COLUMNS, TABLES
from analytics_ingestion.shopify.reports import (
    ReportKind,
    report_rows,
    report_shop,
    shop_currency,
)
from analytics_ingestion.shopify.settings import Settings

EXTRACTION_REVISION = 1


@dataclass(frozen=True)
class ReportRun:
    """Refresh from a seed, or explicitly reload one shop-local calendar day."""

    run_id: str
    end: datetime
    start: datetime | None = None
    day: date | None = None

    def __post_init__(self) -> None:
        if not self.run_id or self.end.utcoffset() is None:
            raise ValueError("Report run needs an ID and an offset-aware end")
        if (self.start is None) == (self.day is None):
            raise ValueError("Set exactly one report start or day")
        if self.start is not None and (
            self.start.utcoffset() is None or self.start >= self.end
        ):
            raise ValueError("Report start must have an offset and precede end")


@dataclass(frozen=True)
class ReportSummary:
    days: int
    rows: int
    requests: int
    missing_closed_days: int | None = None
    oldest_missing_day: date | None = None

    def metadata(self) -> dict[str, str | int]:
        result: dict[str, str | int] = {
            "days_loaded": self.days,
            "rows_loaded": self.rows,
            "requests": self.requests,
        }
        if self.missing_closed_days is not None:
            result["missing_closed_days"] = self.missing_closed_days
            result["oldest_missing_day"] = (
                self.oldest_missing_day.isoformat()
                if self.oldest_missing_day
                else "none"
            )
        return result


def midnight(day: date, zone: ZoneInfo) -> datetime:
    return datetime.combine(day, day_time(), zone).astimezone(UTC)


def _closed_days(
    pipe: Pipeline, kind: ReportKind, shop_id: str, zone: ZoneInfo
) -> set[date]:
    """Only this report's closed-day evidence can satisfy its catch-up."""
    table_name = f"{kind}_report_days"
    if not pipe.default_schema_name or table_name not in pipe.default_schema.tables:
        return set()
    with pipe.sql_client() as client:
        table = client.make_qualified_table_name(table_name)
        rows: Sequence[Sequence[object]] = (
            client.execute_sql(
                f"SELECT day FROM {table} WHERE shop_id = %s AND shop_time_zone = %s "
                "AND is_closed = true",
                shop_id,
                zone.key,
            )
            or []
        )
    found: set[date] = set()
    for (day,) in rows:
        if not isinstance(day, date) or isinstance(day, datetime):
            raise ValueError("Invalid persisted report day")
        found.add(day)
    return found


def _days(
    pipe: Pipeline, kind: ReportKind, shop_id: str, zone: ZoneInfo, run: ReportRun
) -> tuple[list[date], list[date]]:
    today = run.end.astimezone(zone).date()
    if run.day is not None:
        if run.day > today:
            raise ValueError("Cannot read a future report day")
        return [run.day], []
    assert run.start is not None
    first = run.start.astimezone(zone).date()
    recent = [day for day in (today - timedelta(days=1), today) if day >= first]
    closed = _closed_days(pipe, kind, shop_id, zone)
    missing: list[date] = []
    day = first
    while day < today - timedelta(days=1):
        if day not in closed:
            missing.append(day)
        day += timedelta(days=1)
    return [*recent, *missing[:1]], missing[1:]


def day_resource(
    rows: list[Row], kind: ReportKind, shop_id: str, day: date
) -> DltResource:
    """Explicit replacement also clears empty days; merge keys alone cannot."""
    safe_shop = gid(shop_id, "Shop", "shop_id")
    columns = TABLES[kind]
    data: list[object] = list(rows) or [dlt.mark.materialize_table_schema()]
    return dlt.resource(
        data,
        name=kind,
        write_disposition={
            "disposition": "merge",
            "strategy": "delete-insert",
            "destination_scope": (
                f"shop_id = '{safe_shop}' AND day = '{day.isoformat()}'"
            ),
        },
        columns=column_hints(columns),
        schema_contract=SCHEMA_CONTRACT,
    )


def _evidence(
    kind: ReportKind,
    shop_id: str,
    zone: ZoneInfo,
    day: date,
    run: ReportRun,
    observed: datetime,
    count: int,
) -> DltResource:
    end = midnight(day + timedelta(days=1), zone)
    return dlt.resource(
        [
            {
                "shop_id": shop_id,
                "day": day,
                "run_id": run.run_id,
                "shop_time_zone": zone.key,
                "window_start": midnight(day, zone),
                "window_end": min(end, run.end),
                "observed_at": observed,
                "is_closed": end <= run.end,
                "rows_loaded": count,
                "api_version": API_VERSION,
                "extraction_revision": EXTRACTION_REVISION,
            }
        ],
        name=f"{kind}_report_days",
        write_disposition=MERGE,
        primary_key=("shop_id", "day"),
        columns=column_hints(EVIDENCE_COLUMNS),
        schema_contract=SCHEMA_CONTRACT,
    )


def load_report(
    settings: Settings,
    kind: ReportKind,
    run: ReportRun,
    *,
    transport: Transport | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> ReportSummary:
    """Load at most three days on refresh, or one explicit day, under a writer lock."""
    with raising_cause(ShopifyIngestionError):
        pipe = pipeline(settings, kind)
        writes = open_writes(pipe)
        # A fresh working directory must discover destination-synchronized schema
        # before querying completion evidence. Pending work finishes first.
        pipe.sync_destination()
        client = new_client(
            settings, ExecutionLimits(), transport=transport, sleeper=sleeper
        )
        shop_id, zone = report_shop(client)
        # Costs are amounts in the shop's currency; the other reports count.
        money: Row = {"currency_code": shop_currency(client)} if kind == "costs" else {}
        days, remaining = _days(pipe, kind, shop_id, zone, run)
        count = 0
        for day in days:
            rows = report_rows(client, kind, day, zone)
            observed = datetime.now(UTC)
            loaded = [
                {
                    **row,
                    **money,
                    "shop_id": shop_id,
                    "_run_id": run.run_id,
                    "_observed_at": observed,
                    "_api_version": API_VERSION,
                    "_extraction_revision": EXTRACTION_REVISION,
                }
                for row in rows
            ]
            _ = writes.run(day_resource(loaded, kind, shop_id, day))
            _ = writes.run(
                _evidence(kind, shop_id, zone, day, run, observed, len(rows))
            )
            count += len(rows)
        if run.start is not None:
            # Closed days load oldest first, so everything before the oldest
            # one still missing is loaded. A single day says nothing about
            # the others.
            until = midnight(remaining[0], zone) if remaining else run.end
            coverage.publish(pipe, f"shopify.{kind}", until)
        return ReportSummary(
            len(days),
            count,
            client.budget.requests_used,
            len(remaining) if run.start is not None else None,
            remaining[0] if remaining else None,
        )
