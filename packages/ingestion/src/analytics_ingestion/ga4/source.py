"""GA4 daily reports, rereading recent days, through the Data API.

Contract: one GA4 property, the fixed reports in ``model.REPORTS``, one request
per report and day. Each run rereads the last ``REREAD_DAYS`` days it covered
(``kit.window``), because GA4 processes a day for 24 to 48 hours and changes
key-event attribution for up to 12 days, and reads at most ``MAX_DAYS`` days,
so a long history catches up over several runs. Days are in the property's
time zone, which GA4 reports, and end at yesterday there. A reread day
replaces every row of that report and date (merge, delete-insert on ``date``).
A day that GA4 now returns empty keeps its older rows; its evidence row records
the zero. Nothing else is removed.

Days load in batches of ``BATCH_DAYS``. Each batch is one dlt load that also
saves the last covered date in dlt source state, so the date advances only
with its rows, and a failed batch is retried by the next run. Moving
``history_start`` in client.yaml reloads from the new start.
"""

import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from itertools import batched
from typing import cast
from uuid import uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import dlt
from analytics_client_config import load
from dlt.common.schema.typing import TWriteDispositionConfig
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.client import not_listed
from analytics_ingestion.ga4.client import Api, HttpApi
from analytics_ingestion.ga4.model import (
    DATASET,
    DATE,
    DIMENSIONS_COLUMNS,
    DIMENSIONS_DESCRIPTION,
    DIMENSIONS_TABLE,
    EVIDENCE_COLUMNS,
    EVIDENCE_DESCRIPTION,
    EVIDENCE_TABLE,
    METRICS_COLUMNS,
    METRICS_DESCRIPTION,
    METRICS_TABLE,
    REPORTS,
    Report,
    report_columns,
)
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import mapping, read_settings, target, text
from analytics_ingestion.kit.schema import DECIMAL_SCALE
from analytics_ingestion.kit.window import (
    COVERED,
    DayRequest,
    Days,
    Reread,
    covered_day,
    local_day,
)
from analytics_ingestion.kit.writes import open_writes

SOURCE = "ga4"
REREAD_DAYS = 14
MAX_DAYS = 90
BATCH_DAYS = 7
# The covered day and the days before it make REREAD_DAYS.
REREAD = Reread(lookback=REREAD_DAYS - 1, max_days=MAX_DAYS)
PAGE_SIZE = 100_000
MERGE: TWriteDispositionConfig = {"disposition": "merge", "strategy": "delete-insert"}
_INTEGER = re.compile(r"-?[0-9]+")
_QUANTUM = Decimal(1).scaleb(-DECIMAL_SCALE)

Row = dict[str, object]


def window(history_start: date, covered: date | None, yesterday: date) -> list[date]:
    """Days the next recent run reads, oldest first; empty before
    ``history_start``."""
    return _each(REREAD.days(None, history_start, covered, yesterday))


def _each(days: Days | None) -> list[date]:
    if days is None:
        return []
    return [
        days.start + timedelta(days=n) for n in range((days.end - days.start).days + 1)
    ]


@dataclass(frozen=True)
class Property:
    id: str
    time_zone: str
    currency_code: str


def load_ga4(
    env: Mapping[str, str],
    request: DayRequest | None = None,
    *,
    api: Api | None = None,
    now: datetime | None = None,
) -> Metadata:
    """One run of recent days, or of the ``request``; tests supply ``api``
    and ``now``."""
    ga4 = load(env).sources.ga4
    if ga4 is None:
        raise ValueError(not_listed(SOURCE, env))
    destination = target(env, SOURCE)
    settings = read_settings(env, SOURCE)
    property_id = text(settings, SOURCE, "property_id")
    if not property_id.isdigit():
        raise ValueError(
            f"{SOURCE}.json property_id must be the numeric property ID, "
            "not a measurement ID such as G-XXXX"
        )
    info = mapping(settings, SOURCE, "service_account")
    pipeline = destination.source_pipeline(DATASET, scope=property_id)
    writes = open_writes(pipeline)
    if api is None:
        api = HttpApi.connect(info, property_id)
    prop = _property(api, property_id)
    started = now or datetime.now(UTC)
    today = local_day(started, prop.time_zone)
    covered = _covered(pipeline, ga4.history_start)
    chosen = REREAD.days(request, ga4.history_start, covered, today - timedelta(days=1))
    days = _each(chosen)
    run_id = uuid4().hex
    batches: list[Sequence[date]] = list(batched(days, BATCH_DAYS)) or [()]
    load_ids: list[str] = []
    rows = 0
    for index, batch in enumerate(batches):
        tables, evidence = _read(api, prop, batch, run_id, PAGE_SIZE)
        rows += sum(len(table) for table in tables.values())
        catalog = api.metadata() if index == 0 else None
        # Only a recent run saves how far it got.
        reached = () if request else batch
        source = _batch(tables, evidence, catalog, ga4.history_start, reached)
        load_ids.extend(writes.run(source).loads_ids)
    # Reports end with yesterday, so today's events are never claimed.
    last = covered_day(chosen)
    coverage.publish_days(pipeline, SOURCE, last, prop.time_zone, started=started)
    return {
        "run_id": run_id,
        "property_id": property_id,
        "window_start": days[0].isoformat() if days else "",
        "window_end": days[-1].isoformat() if days else "",
        "day_count": len(days),
        "row_count": rows,
        "load_ids": load_ids,
    }


def _covered(pipeline: Pipeline, history_start: date) -> date | None:
    # dlt's state typing is permissive; parse it at this boundary.
    raw: object = pipeline.state
    sources = _object(_object(raw).get("sources", {}))
    state = _object(sources.get(SOURCE, {}))
    if state.get("history_start") != history_start.isoformat():
        return None
    value = state.get(COVERED)
    if not isinstance(value, str):
        return None
    return date.fromisoformat(value)


def _property(api: Api, property_id: str) -> Property:
    """The property's time zone and currency, from a one-row report."""
    response = api.run_report(
        {
            "dateRanges": [{"startDate": "yesterday", "endDate": "yesterday"}],
            "dimensions": [{"name": "date"}],
            "metrics": [{"name": "eventCount"}],
            "limit": 1,
        }
    )
    metadata = _object(response.get("metadata"))
    zone = metadata.get("timeZone")
    currency = metadata.get("currencyCode")
    if not isinstance(zone, str) or not isinstance(currency, str) or not currency:
        raise ValueError("GA4 runReport returned no property time zone or currency")
    try:
        _ = ZoneInfo(zone)
    except (ZoneInfoNotFoundError, ValueError):
        raise ValueError(f"GA4 property time zone {zone!r} is unknown") from None
    return Property(property_id, zone, currency)


def _read(
    api: Api, prop: Property, days: Sequence[date], run_id: str, page_size: int
) -> tuple[dict[str, list[Row]], list[Row]]:
    tables: dict[str, list[Row]] = {report.table: [] for report in REPORTS}
    evidence: list[Row] = []
    for report in REPORTS:
        for day in days:
            rows, flags = _report_day(api, report, day, page_size)
            tables[report.table].extend(rows)
            evidence.append(
                {
                    "run_id": run_id,
                    "report": report.table,
                    "date": day,
                    "property_id": prop.id,
                    "row_count": len(rows),
                    **flags,
                    "time_zone": prop.time_zone,
                    "currency_code": prop.currency_code,
                    "observed_at": datetime.now(UTC),
                }
            )
    return tables, evidence


def _report_day(
    api: Api, report: Report, day: date, page_size: int
) -> tuple[list[Row], Row]:
    dimensions = [DATE, *report.dimensions]
    names = [dimension.api for dimension in dimensions]
    body: dict[str, object] = {
        "dateRanges": [{"startDate": day.isoformat(), "endDate": day.isoformat()}],
        "dimensions": [{"name": name} for name in names],
        "metrics": [{"name": metric.api} for metric in report.metrics],
        # A stable order keeps offset pages from overlapping.
        "orderBys": [{"dimension": {"dimensionName": name}} for name in names],
        "limit": page_size,
    }
    rows: list[Row] = []
    flags: Row = {
        "subject_to_thresholding": False,
        "data_loss_from_other_row": False,
        "sampled": False,
        "truncation_reasons": None,
    }
    reasons: set[str] = set()
    offset = 0
    while True:
        response = api.run_report(body | {"offset": offset})
        page = _page(response, report)
        for values in page:
            row = _row(report, values)
            if row[DATE.column] != day:
                raise ValueError(f"GA4 {report.table} returned a row outside {day}")
            rows.append(row)
        metadata = _object(response.get("metadata", {}))
        flags["subject_to_thresholding"] = flags["subject_to_thresholding"] or (
            metadata.get("subjectToThresholding") is True
        )
        flags["data_loss_from_other_row"] = flags["data_loss_from_other_row"] or (
            metadata.get("dataLossFromOtherRow") is True
        )
        flags["sampled"] = flags["sampled"] or bool(metadata.get("samplingMetadatas"))
        truncation: object = metadata.get("dataTruncationReasons", [])
        if isinstance(truncation, list):
            reasons.update(str(reason) for reason in cast(list[object], truncation))
        total = response.get("rowCount", 0)
        if type(total) is not int or total < 0:
            raise ValueError(f"GA4 {report.table} returned an invalid rowCount")
        offset += len(page)
        if offset >= total:
            break
        if not page:
            raise ValueError(f"GA4 {report.table} ended before its rowCount")
    if reasons:
        flags["truncation_reasons"] = ",".join(sorted(reasons))
    return rows, flags


def _page(response: Mapping[str, object], report: Report) -> list[list[str]]:
    """Header-checked rows of dimension then metric values, as source text."""
    expected = (
        [DATE.api, *(dimension.api for dimension in report.dimensions)],
        [metric.api for metric in report.metrics],
    )
    actual = (
        _names(response.get("dimensionHeaders")),
        _names(response.get("metricHeaders")),
    )
    rows = response.get("rows", [])
    if not isinstance(rows, list):
        raise ValueError(f"GA4 {report.table} rows are not a list")
    if not rows and "dimensionHeaders" not in response:
        return []
    if actual != expected:
        raise ValueError(f"GA4 {report.table} returned unexpected headers")
    page: list[list[str]] = []
    for item in cast(list[object], rows):
        row = _object(item)
        values = [
            *_values(row.get("dimensionValues")),
            *_values(row.get("metricValues")),
        ]
        if len(values) != len(expected[0]) + len(expected[1]):
            raise ValueError(f"GA4 {report.table} returned a short row")
        page.append(values)
    return page


def _row(report: Report, values: list[str]) -> Row:
    row: Row = {}
    count = 1 + len(report.dimensions)
    day = values[0]
    if not re.fullmatch(r"[0-9]{8}", day):
        raise ValueError(f"GA4 {report.table} returned an invalid date")
    row[DATE.column] = date(int(day[:4]), int(day[4:6]), int(day[6:]))
    for dimension, value in zip(report.dimensions, values[1:count], strict=True):
        row[dimension.column] = value
    for metric, value in zip(report.metrics, values[count:], strict=True):
        row[metric.column] = _number(report, metric.column, metric.data_type, value)
    return row


def _number(report: Report, column: str, data_type: str, value: str) -> int | Decimal:
    if data_type == "bigint":
        if not _INTEGER.fullmatch(value):
            raise ValueError(f"GA4 {report.table}.{column} is not an integer")
        return int(value)
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise ValueError(f"GA4 {report.table}.{column} is not a number") from None
    if not number.is_finite():
        raise ValueError(f"GA4 {report.table}.{column} is not a number")
    return number.quantize(_QUANTUM, rounding=ROUND_HALF_EVEN)


def _names(headers: object) -> list[str]:
    if not isinstance(headers, list):
        return []
    return [str(_object(header).get("name")) for header in cast(list[object], headers)]


def _values(values: object) -> list[str]:
    if not isinstance(values, list):
        raise ValueError("GA4 row values are not a list")
    result: list[str] = []
    for item in cast(list[object], values):
        value = _object(item).get("value")
        if not isinstance(value, str):
            raise ValueError("GA4 row value is not text")
        result.append(value)
    return result


def _object(value: object) -> dict[str, object]:
    found = json_object(value)
    if found is None:
        raise ValueError("GA4 returned a value that is not an object")
    return found


def _catalog(items: object, fields: Mapping[str, str]) -> Iterator[Row]:
    """Catalog entries; ``fields`` maps the column to its API field."""
    if not isinstance(items, list):
        raise ValueError("GA4 metadata list is missing")
    for item in cast(list[object], items):
        entry = _object(item)
        if not isinstance(entry.get("apiName"), str):
            raise ValueError("GA4 metadata entry has no apiName")
        row: Row = {column: entry.get(field) for column, field in fields.items()}
        row["custom_definition"] = entry.get("customDefinition") is True
        yield row


_DIMENSION_FIELDS = {
    "api_name": "apiName",
    "ui_name": "uiName",
    "description": "description",
    "category": "category",
    "deprecated_api_names": "deprecatedApiNames",
}
_METRIC_FIELDS = _DIMENSION_FIELDS | {
    "type": "type",
    "expression": "expression",
    "blocked_reasons": "blockedReasons",
}


@dlt.source(name=SOURCE, max_table_nesting=0)
def _batch(
    tables: Mapping[str, list[Row]],
    evidence: list[Row],
    catalog: Mapping[str, object] | None,
    history_start: date,
    days: Sequence[date],
) -> list[DltResource]:
    resources: list[DltResource] = []
    for report in REPORTS:
        resource = dlt.resource(
            _rows(tables[report.table]),
            name=report.table,
            write_disposition=MERGE,
            merge_key=DATE.column,
            columns=report_columns(report),
        )
        resource.apply_hints(additional_table_hints={"description": report.description})
        resources.append(resource)
    if catalog is not None:
        for table, columns, description, key, fields in (
            (
                DIMENSIONS_TABLE,
                DIMENSIONS_COLUMNS,
                DIMENSIONS_DESCRIPTION,
                "dimensions",
                _DIMENSION_FIELDS,
            ),
            (
                METRICS_TABLE,
                METRICS_COLUMNS,
                METRICS_DESCRIPTION,
                "metrics",
                _METRIC_FIELDS,
            ),
        ):
            resource = dlt.resource(
                list(_catalog(catalog.get(key), fields)),
                name=table,
                write_disposition="replace",
                primary_key="api_name",
                columns=columns,
            )
            resource.apply_hints(additional_table_hints={"description": description})
            resources.append(resource)

    @dlt.resource(
        name=EVIDENCE_TABLE, write_disposition="append", columns=EVIDENCE_COLUMNS
    )
    def report_evidence() -> Iterator[object]:
        yield dlt.mark.materialize_table_schema()
        yield from evidence
        if days:
            state = dlt.current.source_state()
            state["history_start"] = history_start.isoformat()
            state[COVERED] = days[-1].isoformat()

    report_evidence.apply_hints(
        additional_table_hints={"description": EVIDENCE_DESCRIPTION}
    )
    resources.append(report_evidence)
    return resources


def _rows(rows: list[Row]) -> Iterator[object]:
    yield dlt.mark.materialize_table_schema()
    yield from rows
