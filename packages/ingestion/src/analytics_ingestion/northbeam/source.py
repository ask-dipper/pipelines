"""Northbeam's attributed ad performance for one window of days (ADR 0058).

``windowed(time_zone)`` is the source's public interface: its manifest,
``TABLES``, for ``kit.windowed.load``. It imports no orchestrator and keeps
no cursor.

Contract: Northbeam's Data Export API (``api.northbeam.io/v1/exports``),
read with an API key and the account's client id. Only the exports, their
results, breakdowns and attribution models are read.

* ``sales`` is Northbeam's sales attribution export at ad level, one row per
  day, campaign, ad set, ad, traffic kind, platform, accounting mode,
  attribution model and attribution window, windowed on ``date``. A window
  ``[start, end)`` reads every day it touches in ``time_zone``, the
  caller's reporting time zone, which should be the Northbeam account's: one
  export per window, ``period_ending_at`` the last second of the last day,
  because Northbeam includes the day ``period_ending_at`` falls on. Every
  enabled attribution model is read, with both accounting modes and the
  ``ATTRIBUTION_WINDOWS``; Northbeam returns only the windows turned on in
  the account, without an error for the others. A day read again replaces
  every row of that day (merge, delete-insert on ``date``), so a number
  Northbeam restates, or a row it no longer reports, such as a deleted
  ad's, is replaced too; a day Northbeam now returns empty keeps its older
  rows. Accrual revenue keeps arriving for as long as the window, so a
  caller rereads recent days often and the finite windows weekly. Lifetime
  rows can still change beyond that horizon. The export names each
  model; the source adds the model's id, ``attribution_model_id``, from
  Northbeam's list of the models it asked for. Cash rows carry revenue in
  ``rev`` and accrual rows in ``revAttributed``, so both are read. An
  export's rows are unique on the key, so the merge skips deduplicating
  them, which a long window of wide rows may not fit in memory for.

An export runs on Northbeam's side: the source creates it, polls its result
every ``POLL_SECONDS`` for up to ``EXPORT_TIMEOUT_SECONDS``, then streams
each CSV file it links to, without the API key. Values stay text as
Northbeam writes them (``2004.4100000000003``, empty for none) and staging
gives each its type. The header must hold exactly the ``CSV_FIELDS``
columns, in any order, which the metric labels the export asks for name, so
a changed export fails the load.
"""

import csv
import time
from collections.abc import Iterator, Mapping
from datetime import date, datetime
from functools import partial
from typing import cast
from urllib.parse import urlsplit

import dlt
import requests
from dlt.common.data_types import TDataType
from dlt.common.schema.typing import TWriteDispositionConfig
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.auth import APIKeyAuth
from dlt.sources.helpers.rest_client.client import RESTClient

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.schema import DECLARED_ONLY, Fields, columns
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import (
    Table,
    WindowedSource,
    WindowRead,
    read_days,
)
from analytics_ingestion.northbeam.source_declaration import SETTINGS

SOURCE = "northbeam"
BASE_URL = "https://api.northbeam.io/v1/exports/"
SALES = "sales"
ACCOUNTING_MODES = ("cash", "accrual")
# Cash and unlimited accrual both use lifetime in the warehouse.
ATTRIBUTION_WINDOWS = ("1", "7", "30", "infinity")
CONTRACT_BREAKDOWNS = (
    "Category (Northbeam)",
    "Platform (Northbeam)",
    "Revenue Source (Northbeam)",
    "Targeting (Northbeam)",
)

POLL_SECONDS = 5.0
EXPORT_TIMEOUT_SECONDS = 1800.0

_TEXT: TDataType = "text"

DIMENSION_FIELDS: Fields = {
    "date": ("date", "Day in the Northbeam account's time zone; the window."),
    "campaign_name": (_TEXT, "Campaign name, or the UTM campaign of other traffic."),
    "campaign_id": (_TEXT, "Platform campaign identity; empty when there is none."),
    "adset_name": (_TEXT, "Ad set name, or the UTM term of other traffic."),
    "adset_id": (_TEXT, "Platform ad set identity; empty when there is none."),
    "ad_name": (_TEXT, "Ad name, or the UTM content of other traffic."),
    "ad_id": (_TEXT, "Platform ad identity; empty when there is none."),
    "kind": (_TEXT, "How Northbeam matched the traffic, such as utm or referer."),
    "platform": (
        _TEXT,
        "Ad platform code, such as fb, or UTM medium and source as JSON text.",
    ),
    "breakdown_category_northbeam": (_TEXT, "Northbeam Category breakdown."),
    "breakdown_platform_northbeam": (_TEXT, "Northbeam Platform breakdown."),
    "breakdown_revenue_source_northbeam": (
        _TEXT,
        "Northbeam Revenue Source breakdown.",
    ),
    "breakdown_targeting_northbeam": (_TEXT, "Northbeam Targeting breakdown."),
    "status": (_TEXT, "The ad's status on its platform, such as Active."),
    "accounting_mode": (_TEXT, "Cash snapshot or Accrual performance."),
    "attribution_model": (_TEXT, "Attribution model name, such as Last touch."),
    "attribution_window": (
        _TEXT,
        "Accrual days, or lifetime for cash and unlimited accrual.",
    ),
}
# The CSV column each metric is labelled with, its Northbeam metric id and
# its meaning. Spend, impressions and visits repeat on every model, mode
# and window of a row's ad and day.
METRICS: Mapping[str, tuple[str, str]] = {
    "spend": ("spend", "Spend, in the account's currency."),
    "impressions": ("impressions", "Impressions."),
    "visits": ("visits", "Site visits."),
    "new_visits": ("newVisits", "Visits by first-time visitors."),
    "transactions": ("txns", "Attributed orders; fractional under shared credit."),
    "transactions_first_time": ("txnsFt", "Attributed first orders of customers."),
    "transactions_returning": (
        "txnsRtn",
        "Attributed repeat orders, including fractional credit.",
    ),
    "revenue_returning": (
        "revRtn",
        "Repeat order revenue on cash rows, in account currency.",
    ),
    "revenue_attributed_returning": (
        "revAttributedRtn",
        "Repeat order revenue on accrual rows, in account currency.",
    ),
    "revenue": ("rev", "Revenue of cash rows; empty on accrual rows."),
    "revenue_first_time": ("revFt", "Revenue of first orders, on cash rows."),
    "revenue_attributed": (
        "revAttributed",
        "Revenue of accrual rows; empty on cash rows.",
    ),
    "revenue_attributed_first_time": (
        "revAttributedFt",
        "Revenue of first orders, on accrual rows.",
    ),
}
# Column order varies between exports.
CSV_FIELDS: Fields = {
    **DIMENSION_FIELDS,
    **{name: (_TEXT, about) for name, (_, about) in METRICS.items()},
}
SALES_FIELDS: Fields = {
    **CSV_FIELDS,
    "attribution_model_id": (_TEXT, "Attribution model identity, such as last_touch."),
}
SALES_KEY = (
    "date",
    "campaign_id",
    "adset_id",
    "ad_id",
    "kind",
    "platform",
    "accounting_mode",
    "attribution_model_id",
    "attribution_window",
)
MERGE: TWriteDispositionConfig = {
    "disposition": "merge",
    "strategy": "delete-insert",
    "deduplicated": True,
}

# The manifest: what this source can load, for any orchestrator.
TABLES = (
    Table(
        SALES,
        SALES_KEY,
        "date",
        "Northbeam attributed ad performance per day, model, mode and window; "
        "a day read again replaces all of its rows.",
    ),
)

Row = dict[str, object]


def windowed(time_zone: str) -> WindowedSource:
    """Northbeam behind the ``kit.windowed`` interface; a window's days are
    the days it touches in ``time_zone``."""

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> WindowRead:
        return read_days(partial(read, env), start, end, time_zone)

    return WindowedSource(SOURCE, TABLES, window)


def read(env: Mapping[str, str], between: tuple[date, date]) -> DltSource:
    """The sales rows of the days ``between``, both included. Settings are
    checked before any request."""
    settings = SETTINGS.read(env)
    api = RESTClient(
        base_url=BASE_URL,
        auth=APIKeyAuth(
            name="Authorization",
            api_key=text_value(settings, "api_key"),
            location="header",
        ),
        headers={
            "Data-Client-ID": text_value(settings, "client_id"),
            "Accept": "application/json",
        },
    )

    def sales() -> Iterator[object]:
        yield dlt.mark.materialize_table_schema()
        models = _models(api)
        body = export_body(between, list(models.values()))
        body["breakdowns"] = _breakdowns(api)
        for link in _export(api, body):
            yield from _rows(link, between, models)

    return northbeam(
        [
            dlt.resource(
                sales,
                name=SALES,
                primary_key=SALES_KEY,
                merge_key="date",
                write_disposition=MERGE,
                columns=columns(SALES_FIELDS, SALES_KEY),
                schema_contract=DECLARED_ONLY,
            ),
        ]
    )


@dlt.source(name=SOURCE, max_table_nesting=0)
def northbeam(resources: list[DltResource]) -> list[DltResource]:
    return resources


def export_body(between: tuple[date, date], models: list[str]) -> dict[str, object]:
    """The sales attribution export of the days ``between``, both included."""
    first, last = between
    return {
        "level": "ad",
        "time_granularity": "DAILY",
        "period_type": "FIXED",
        "period_options": {
            "period_starting_at": f"{first.isoformat()}T00:00:00Z",
            # Northbeam includes the day this falls on.
            "period_ending_at": f"{last.isoformat()}T23:59:59Z",
        },
        "options": {
            # One row per day; BREAKDOWN would sum the days together.
            "export_aggregation": "DATE",
            "remove_zero_spend": False,
            "aggregate_data": False,
            "include_ids": True,
            "include_kind_and_platform": True,
        },
        "attribution_options": {
            "attribution_models": models,
            "accounting_modes": list(ACCOUNTING_MODES),
            "attribution_windows": list(ATTRIBUTION_WINDOWS),
        },
        "metrics": [
            {"id": metric, "label": label} for label, (metric, _) in METRICS.items()
        ],
    }


def _export(api: RESTClient, body: dict[str, object]) -> list[str]:
    """Create an export, wait for it, and return the links to its files."""
    created = _answer(api.post("data-export", json=body), "export")
    export_id = (created or {}).get("id")
    if not isinstance(export_id, str) or not export_id:
        raise ValueError("Northbeam created an export without an id")
    deadline = time.monotonic() + EXPORT_TIMEOUT_SECONDS
    while True:
        found = _answer(api.get(f"data-export/result/{export_id}"), "export result")
        status = (found or {}).get("status")
        if status == "SUCCESS":
            return _links((found or {}).get("result"))
        if status != "PENDING":
            raise RuntimeError(f"Northbeam export {export_id} ended {status}")
        if time.monotonic() > deadline:
            raise TimeoutError(
                f"Northbeam export {export_id} was not ready after "
                f"{EXPORT_TIMEOUT_SECONDS:.0f} seconds"
            )
        time.sleep(POLL_SECONDS)


def _answer(response: requests.Response, what: str) -> dict[str, object] | None:
    """The JSON object Northbeam answered with; Northbeam's own reason when
    it refused, such as a 422 naming the windows it accepts."""
    if not response.ok:
        raise RuntimeError(
            f"Northbeam refused the {what} with HTTP {response.status_code}: "
            f"{response.text[:1000]}"
        )
    return json_object(cast(object, response.json()))


def _links(result: object) -> list[str]:
    if not isinstance(result, list) or not result:
        raise ValueError("Northbeam's finished export links to no file")
    links = cast(list[object], result)
    if not all(isinstance(link, str) and link for link in links):
        raise ValueError("Northbeam's finished export has a link that is not a URL")
    return cast(list[str], links)


def _models(api: RESTClient) -> dict[str, str]:
    """The account's attribution models: each name to its id."""
    found = _answer(api.get("attribution-models"), "attribution model list")
    listed = (found or {}).get("attribution_models")
    if not isinstance(listed, list) or not listed:
        raise ValueError("Northbeam listed no attribution models")
    models: dict[str, str] = {}
    for item in cast(list[object], listed):
        model = json_object(item) or {}
        model_id, name = model.get("id"), model.get("name")
        if not isinstance(model_id, str) or not model_id or not isinstance(name, str):
            raise ValueError(
                "Northbeam listed an attribution model without id and name"
            )
        models[name] = model_id
    return models


def _breakdowns(api: RESTClient) -> list[dict[str, object]]:
    """Live breakdown specs with values for every required contract breakdown."""
    response = api.get("breakdowns")
    if not response.ok:
        raise RuntimeError(
            f"Northbeam refused the breakdown list with HTTP {response.status_code}"
        )
    raw = cast(object, response.json())
    listed = (json_object(raw) or {}).get("breakdowns", raw)
    if not isinstance(listed, list):
        raise ValueError("Northbeam breakdown list response was not a list")
    by_key: dict[str, list[object]] = {}
    for item in cast(list[object], listed):
        entry = json_object(item) or {}
        key = entry.get("key")
        values = entry.get("values")
        if isinstance(key, str) and isinstance(values, list):
            by_key[key] = cast(list[object], values)
    missing = [key for key in CONTRACT_BREAKDOWNS if key not in by_key]
    if missing:
        raise ValueError(f"Northbeam account missing contract breakdowns: {missing}")
    return [{"key": key, "values": by_key[key]} for key in CONTRACT_BREAKDOWNS]


def _rows(
    link: str, between: tuple[date, date], models: Mapping[str, str]
) -> Iterator[Row]:
    """The rows of one export file, read as it downloads, each with its
    model's id. Errors name the file's path, never its signed query."""
    url = urlsplit(link)
    where = f"{url.scheme}://{url.netloc}{url.path}"
    first, last = between
    try:
        with Client().session.get(link, stream=True) as response:
            response.encoding = "utf-8"
            lines = response.iter_lines(decode_unicode=True)
            reader = csv.reader(cast(Iterator[str], lines))
            header = next(reader, list[str]())
            if len(header) != len(CSV_FIELDS) or set(header) != set(CSV_FIELDS):
                raise ValueError(
                    f"Northbeam export {where} has columns {header}, "
                    f"expected {list(CSV_FIELDS)}"
                )
            for values in reader:
                row: Row = dict(zip(header, values, strict=True))
                day = date.fromisoformat(str(row["date"]))
                if not first <= day <= last:
                    raise ValueError(
                        f"Northbeam export {where} has {day}, outside {first} to {last}"
                    )
                model = models.get(str(row["attribution_model"]))
                if model is None:
                    raise ValueError(
                        f"Northbeam export {where} names attribution model "
                        f"{row['attribution_model']!r}, which it does not list"
                    )
                row["date"] = day
                row["attribution_model_id"] = model
                if row["attribution_window"] == "infinity":
                    row["attribution_window"] = "lifetime"
                yield row
    except requests.HTTPError as error:
        status = None if error.response is None else error.response.status_code
        raise RuntimeError(
            f"Northbeam export file {where} returned HTTP {status}"
        ) from None
