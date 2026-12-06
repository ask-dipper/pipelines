"""GA4 daily reports for one property, one window of days (ADR 0058).

``windowed(time_zone)`` is the source's public interface: its manifest,
``TABLES``, for ``kit.windowed.load``. It imports no orchestrator.

Contract: the GA4 Data API v1beta, read through dlt's REST client with a
read-only service account. Only ``runReport`` and ``getMetadata`` are called.

* The reports in ``model.REPORTS`` are windowed on ``date``, a day in the
  property's time zone. A window ``[start, end)`` reads every day it touches
  in ``time_zone``, the caller's reporting time zone, which should be the
  property's: one ``runReport`` per report and day, paged by offset. A day
  read again replaces every row of that report and date (merge,
  delete-insert on ``date``); a day GA4 now returns empty keeps its older
  rows. GA4 processes a day for 24 to 48 hours and changes key-event
  attribution for up to 12 days, so a caller rereads the 13 days before
  today (the declaration's ``rerun_days``).
* ``report_evidence`` is windowed on ``date`` too: one row per report and
  day, from a one-row ``runReport`` of the same query, saying how many rows
  GA4 has for the day and whether it withheld, grouped, sampled or truncated
  any, in which time zone and currency. It merges on report and date, so it
  describes the last read.
* ``dimensions`` and ``metrics`` are the property's catalog, snapshot tables
  replaced by every load that includes them.

dlt's session retries rate limits (429) and server errors. Other errors fail
the load with Google's message, never the credential. Rows are checked against
the requested headers, and counts must be integers.
"""

import re
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from functools import partial
from typing import cast
from urllib.parse import urlsplit

import dlt
import requests
from dlt.common.schema.typing import TWriteDispositionConfig
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import OffsetPaginator
from dlt.sources.helpers.rest_client.typing import Hooks

from analytics_ingestion.ga4.model import (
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
from analytics_ingestion.ga4.source_declaration import SETTINGS as GA4
from analytics_ingestion.kit.google import GoogleAuth, service_account_credentials
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import dataset_name, target
from analytics_ingestion.kit.schema import DECIMAL_SCALE
from analytics_ingestion.kit.settings_file import json_value, text_value
from analytics_ingestion.kit.windowed import (
    Table,
    WindowedSource,
    WindowRead,
    read_days,
)

SOURCE = "ga4"
BASE_URL = "https://analyticsdata.googleapis.com/v1beta/"
READONLY_SCOPE = "https://www.googleapis.com/auth/analytics.readonly"
PAGE_SIZE = 100_000
MERGE: TWriteDispositionConfig = {"disposition": "merge", "strategy": "delete-insert"}
_INTEGER = re.compile(r"-?[0-9]+")
_QUANTUM = Decimal(1).scaleb(-DECIMAL_SCALE)

Row = dict[str, object]

# The manifest: what this source can load, for any orchestrator.
TABLES = (
    *(
        Table(
            report.table,
            (DATE.column, *(d.column for d in report.dimensions)),
            DATE.column,
            report.description,
        )
        for report in REPORTS
    ),
    Table(EVIDENCE_TABLE, ("report", DATE.column), DATE.column, EVIDENCE_DESCRIPTION),
    Table(DIMENSIONS_TABLE, ("api_name",), None, DIMENSIONS_DESCRIPTION),
    Table(METRICS_TABLE, ("api_name",), None, METRICS_DESCRIPTION),
)


class Ga4Error(requests.HTTPError):
    """GA4 answered with an error; the message never includes a token.

    It carries the response, so dlt's session retries a 429 or server error."""


def check(response: requests.Response, *_: object, **__: object) -> None:
    """Raise Google's status and message; never the request headers."""
    if response.ok:
        return
    try:
        body = cast(object, response.json())
    except ValueError:
        body = None
    details = json_object((json_object(body) or {}).get("error")) or {}
    path = urlsplit(response.url).path
    raise Ga4Error(
        f"GA4 {path} returned HTTP {response.status_code}: "
        f"{details.get('message', response.reason)}",
        response=response,
    )


def windowed(time_zone: str) -> WindowedSource:
    """GA4 behind the ``kit.windowed`` interface; a window's days are the
    days it touches in ``time_zone``."""

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> WindowRead:
        return read_days(partial(read, env), start, end, time_zone)

    return WindowedSource(SOURCE, TABLES, pipeline, window)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The property's pipeline; its state belongs to the property and
    destination."""
    property_id = text_value(GA4.read(env), "property_id")
    return target(env, SOURCE).source_pipeline(dataset_name(SOURCE), scope=property_id)


def read(env: Mapping[str, str], between: tuple[date, date]) -> DltSource:
    """Each report's and its evidence's days ``between``, both included, and
    the catalog. Settings are checked before any request."""
    settings = GA4.read(env)
    property_id = text_value(settings, "property_id")
    credentials = service_account_credentials(
        json_value(settings, "service_account"),
        READONLY_SCOPE,
        f"{SOURCE}.json service_account",
    )
    client = RESTClient(base_url=BASE_URL, auth=GoogleAuth(credentials))
    run_report = f"properties/{property_id}:runReport"
    hooks: Hooks = {"response": [check]}
    first, last = between
    days = [first + timedelta(days=n) for n in range((last - first).days + 1)]

    def pages(report: Report, day: date) -> Iterator[dict[str, object]]:
        """Each page of one report day, as GA4's response body."""
        paginator = OffsetPaginator(
            limit=PAGE_SIZE,
            offset_body_path="offset",
            limit_body_path="limit",
            total_path="rowCount",
        )
        for page in client.paginate(
            run_report,
            method="POST",
            json=_body(report, day),
            paginator=paginator,
            data_selector="rows",
            hooks=hooks,
        ):
            yield _object(cast(object, page.response.json()))

    def rows(report: Report) -> Iterator[object]:
        yield dlt.mark.materialize_table_schema()
        for day in days:
            for page in pages(report, day):
                yield [_row(report, values, day) for values in _page(page, report)]

    def evidence() -> Iterator[object]:
        yield dlt.mark.materialize_table_schema()
        for report in REPORTS:
            for day in days:
                body = _body(report, day) | {"limit": 1}
                response = client.post(run_report, json=body, hooks=hooks)
                yield _evidence(
                    report, day, property_id, _object(cast(object, response.json()))
                )

    def catalog(key: str, fields: Mapping[str, str]) -> Iterator[Row]:
        found = client.get(f"properties/{property_id}/metadata", hooks=hooks)
        yield from _catalog(_object(cast(object, found.json())).get(key), fields)

    return ga4(
        [
            *(
                dlt.resource(
                    rows(report),
                    name=report.table,
                    primary_key=(DATE.column, *(d.column for d in report.dimensions)),
                    merge_key=DATE.column,
                    write_disposition=MERGE,
                    columns=report_columns(report),
                )
                for report in REPORTS
            ),
            dlt.resource(
                evidence,
                name=EVIDENCE_TABLE,
                primary_key=("report", DATE.column),
                write_disposition="merge",
                columns=EVIDENCE_COLUMNS,
            ),
            dlt.resource(
                catalog("dimensions", _DIMENSION_FIELDS),
                name=DIMENSIONS_TABLE,
                primary_key="api_name",
                write_disposition="replace",
                columns=DIMENSIONS_COLUMNS,
            ),
            dlt.resource(
                catalog("metrics", _METRIC_FIELDS),
                name=METRICS_TABLE,
                primary_key="api_name",
                write_disposition="replace",
                columns=METRICS_COLUMNS,
            ),
        ]
    )


@dlt.source(name=SOURCE, max_table_nesting=0)
def ga4(resources: list[DltResource]) -> list[DltResource]:
    return resources


def _names(report: Report) -> list[str]:
    return [DATE.api, *(dimension.api for dimension in report.dimensions)]


def _body(report: Report, day: date) -> dict[str, object]:
    names = _names(report)
    return {
        "dateRanges": [{"startDate": day.isoformat(), "endDate": day.isoformat()}],
        "dimensions": [{"name": name} for name in names],
        "metrics": [{"name": metric.api} for metric in report.metrics],
        # A stable order keeps offset pages from overlapping.
        "orderBys": [{"dimension": {"dimensionName": name}} for name in names],
    }


def _evidence(
    report: Report, day: date, property_id: str, response: Mapping[str, object]
) -> Row:
    """What GA4 says about one report day: its rows and their caveats."""
    metadata = _object(response.get("metadata", {}))
    total = response.get("rowCount", 0)
    if type(total) is not int or total < 0:
        raise ValueError(f"GA4 {report.table} returned an invalid rowCount")
    truncation: object = metadata.get("dataTruncationReasons", [])
    reasons = (
        sorted(str(reason) for reason in cast(list[object], truncation))
        if isinstance(truncation, list)
        else []
    )
    zone = metadata.get("timeZone")
    currency = metadata.get("currencyCode")
    if not isinstance(zone, str) or not isinstance(currency, str):
        raise ValueError("GA4 runReport returned no property time zone or currency")
    return {
        "report": report.table,
        "date": day,
        "property_id": property_id,
        "row_count": total,
        "subject_to_thresholding": metadata.get("subjectToThresholding") is True,
        "data_loss_from_other_row": metadata.get("dataLossFromOtherRow") is True,
        "sampled": bool(metadata.get("samplingMetadatas")),
        "truncation_reasons": ",".join(reasons) or None,
        "time_zone": zone,
        "currency_code": currency,
        "observed_at": datetime.now(UTC),
    }


def _page(response: Mapping[str, object], report: Report) -> list[list[str]]:
    """Header-checked rows of dimension then metric values, as source text."""
    expected = (_names(report), [metric.api for metric in report.metrics])
    actual = (
        _header_names(response.get("dimensionHeaders")),
        _header_names(response.get("metricHeaders")),
    )
    rows = response.get("rows", [])
    if not isinstance(rows, list):
        raise ValueError(f"GA4 {report.table} rows are not a list")
    if not rows:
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


def _row(report: Report, values: list[str], day: date) -> Row:
    row: Row = {}
    count = 1 + len(report.dimensions)
    if values[0] != day.strftime("%Y%m%d"):
        raise ValueError(f"GA4 {report.table} returned a row outside {day}")
    row[DATE.column] = day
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


def _header_names(headers: object) -> list[str]:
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
