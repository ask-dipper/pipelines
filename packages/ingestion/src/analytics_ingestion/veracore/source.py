"""VeraCore orders, warehouse orders, packages and stock for one window
(ADR 0058).

``source(name, time_zone)`` is the source's public interface for one client.yaml
connection, ``veracore.<name>`` (ADR 0067): one VeraCore system, read with
the web service user in ``veracore_<name>.json`` and loaded into
``raw_veracore_<name>``. Its manifest is ``TABLES`` and ``REPORTS``; callers
use ``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` signs in once with the web service user (``POST api/Login``) and is
then a dlt ``rest_api`` config for VeraCore's Public.Api lists, with one
resource more for each Dynamic Reporting table (``reports``):

* Warehouse orders by creation time, packages by the time they were
  recorded as shipped and fully canceled orders by cancellation time, each
  with VeraCore's start and end dates set to the window, ``[start, end)`` in
  UTC whole seconds, as VeraCore reads them. Orders merge on their key.
  The orders lists do not page, and VeraCore refuses a range holding 5,000
  or more orders, so a refused range is asked again as its two halves, down
  to a second. Execution timeouts also split, with a limit per table read.
  Packages have none, so a reread window replaces every package stamped
  with a time it lists (dlt's delete-insert on that time). Reading a window
  twice is harmless.
* Orders (``orders``) by the time they were assigned to a processing
  stream, halved the same way, after one request for every unprocessed
  order, which has no such time.
* Offers and per-warehouse inventory have no time to filter by, so they are
  snapshots, read in full and replaced.

dlt pages, retries and writes nested lists as nested tables. Only the
columns ``tables`` declares load; names, street addresses and anything else
are dropped before dlt sees them. A response with an ``Error`` fails the read
rather than loading nothing.
"""

import re
from collections.abc import Mapping
from datetime import date, datetime, timedelta
from typing import cast
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import dlt
from dlt.extract.source import DltSource
from dlt.sources.helpers.rest_client.paginators import (
    BasePaginator,
    PageNumberPaginator,
    SinglePagePaginator,
)
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from requests import HTTPError, Request, Response

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.schema import DECLARED_ONLY, columns
from analytics_ingestion.kit.settings_file import SettingsFile, text_value
from analytics_ingestion.veracore import reports
from analytics_ingestion.veracore.api import (
    base_url,
    error,
    refuse_errors,
    session,
    sign_in,
)
from analytics_ingestion.veracore.report_tables import REPORTS
from analytics_ingestion.veracore.source_declaration import SETTINGS
from analytics_ingestion.veracore.table import Table
from analytics_ingestion.veracore.tables import TABLES

SOURCE = "veracore"
PAGE_SIZE = 1000
# VeraCore's 400 answer to a range holding 5,000 or more orders.
CAP = "5000+ orders"
EXECUTION_TIMEOUT = "Execution Timeout Expired"
MAX_TIMEOUT_SPLITS = 7


def stamp(moment: datetime) -> str:
    """``moment`` as VeraCore's date filters take it: UTC, whole seconds,
    with no offset."""
    return windowed.utc_text(moment, "")


def source(name: str, time_zone: str) -> windowed.WindowedSource:
    """Connection ``name``'s VeraCore system, as client.yaml lists it.
    ``time_zone`` is the one a daily copy of stock balances takes its day in."""
    settings = SETTINGS.connection(name)
    zone = ZoneInfo(time_zone)

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        return read(env, settings, (start, end), windowed.capture_day(zone))

    manifest = tuple(table.manifest for table in (*TABLES.values(), *REPORTS.values()))
    return windowed.WindowedSource(f"{SOURCE}.{name}", manifest, window)


def read(
    env: Mapping[str, str],
    file: SettingsFile,
    window: tuple[datetime, datetime],
    day: date,
) -> DltSource:
    """Every table: the windowed ones over ``[start, end)``, the snapshots
    in full, a daily copy stamped ``day``. Settings fail before any
    request."""
    start, end = window
    settings = file.read(env)
    asked = reports.Asked(settings, window, day)
    api = reports.Api(base_url(text_value(settings, "host")), sign_in(env, file))
    config: RESTAPIConfig = {
        "client": {
            "base_url": api.base_url,
            "auth": {"type": "bearer", "token": api.token},
            "session": session().session,
        },
        "resources": [
            *(resource(table, start, end, file.name) for table in TABLES.values()),
            *(reports.resource(report, api, asked) for report in REPORTS.values()),
        ],
    }
    # Times stay VeraCore's text; staging reads them, with or without offset.
    schema = dlt.Schema(SOURCE)
    schema.remove_type_detection("iso_timestamp")
    return rest_api_source(config, name=SOURCE, schema=schema)


ORDER_REFUSAL = re.compile(
    r"unable to retrieve any orders for the provided parameters\W+status\W+(\w+)", re.I
)


def _order_range(response: Response) -> timedelta | None:
    # Inspect this request, not the original window: the paginator may have
    # split it or be asking for the unbounded waiting list.
    query = parse_qs(urlsplit(response.request.url or "").query)
    if query.get("request.status") != ["All"]:
        return None
    start, end = (
        datetime.fromisoformat(query[f"request.streamAssignedUTC{bound}Date"][0])
        for bound in ("Start", "End")
    )
    return end - start


def _order_refusal(response: Response) -> dict[str, object] | None:
    span = _order_range(response)
    if span is None:
        return None
    if response.status_code == 500 and span > timedelta(hours=1):
        # The query limit can return HTML. Give the paginator the same empty
        # refusal as a timeout, never partial orders from a failed call.
        return {"Error": EXECUTION_TIMEOUT}
    if response.status_code == 404 and span >= timedelta(days=1):
        try:
            body = json_object(cast(object, response.json())) or {}
        except ValueError:
            return None
        refusal = ORDER_REFUSAL.match(
            str(body.get("Error") or body.get("error")).strip()
        )
        if refusal and refusal[1].lower() == "all" and body.get("Orders") == []:
            return {"Orders": []}
    return None


def _list_body(table: Table, connection: str, response: Response) -> dict[str, object]:
    body = None
    if table.name == "orders" and response.status_code in (404, 500):
        body = _order_refusal(response)
    if body is not None:
        response.status_code = 200
    elif response.status_code not in (200, 400):
        # Preserve transport retries without disclosing URLs or provider text.
        raise HTTPError(
            f"{connection} {table.path}: HTTP {response.status_code}",
            response=response,
        )
    else:
        body = json_object(cast(object, response.json())) or {}

    # dlt and the paginator must both see the validated, normalized page.
    # Reuse it instead of decoding thousands of nested orders repeatedly.
    def page(**_kwargs: object) -> object:
        return body

    response.json = page
    return body


def _check_list(table: Table, connection: str, response: Response) -> Response:
    body = _list_body(table, connection, response)
    rows = body.get(table.selector)
    failure = body.get("Error") or body.get("error")
    if failure:
        if (
            table.bounds
            and not table.paged
            and (CAP in str(failure) or EXECUTION_TIMEOUT in str(failure))
        ):
            if rows:
                raise ValueError("VeraCore returned rows alongside a range refusal")
            # dlt would raise on 400 before the paginator can split it.
            response.status_code = 200
            return response
        return refuse_errors(response)
    message = str(body.get("Message") or body.get("message")).strip()
    if response.status_code != 200 or (
        table.name == "orders" and ORDER_REFUSAL.match(message)
    ):
        raise ValueError(f"{connection} {table.path} refused the requested list")
    # GetPackages can explicitly return null on its final page.
    if rows is None and table.paged and table.selector in body:
        body[table.selector] = []
    elif not isinstance(rows, list) or any(
        not json_object(row) for row in cast(list[object], rows)
    ):
        raise ValueError(
            f"{connection} {table.path} returned missing or malformed {table.selector}"
        )
    return response


def resource(
    table: Table, start: datetime, end: datetime, connection: str
) -> EndpointResource:
    def check(response: Response, *_args: object, **__: object) -> Response:
        return _check_list(table, connection, response)

    params: dict[str, object] = {}
    if table.bounds is not None and table.paged:
        low, high = table.bounds
        params[low] = stamp(start)
        params[high] = stamp(end)
    if table.paged:
        params["request.pageSize"] = PAGE_SIZE
    if table.status is not None:
        params[table.status[0]] = table.status[1]
    found: EndpointResource = {
        "name": table.name,
        "write_disposition": "replace" if table.window_field is None else "merge",
        "columns": table.columns(),
        "schema_contract": DECLARED_ONLY,
        "endpoint": {
            "path": table.path,
            "data_selector": table.selector,
            "paginator": paginator(table, start, end),
            "params": params,
            "response_actions": [check],
        },
        "nested_hints": {
            child: {"columns": columns(fields)}
            for child, fields in table.nested.items()
        },
        "processing_steps": [{"map": table.row}],
    }
    if table.key is not None:
        found["primary_key"] = table.key
    elif table.window_field is not None:
        found["write_disposition"] = {
            "disposition": "merge",
            "strategy": "delete-insert",
        }
        found["merge_key"] = table.window_field
    if table.flat:
        found["max_table_nesting"] = 0
    return found


def paginator(table: Table, start: datetime, end: datetime) -> BasePaginator:
    if table.paged:
        return PageNumberPaginator(
            base_page=1, page_param="request.page", total_path=None
        )
    if table.bounds is not None:
        return HalvingPaginator(table, start, end)
    return SinglePagePaginator()


class HalvingPaginator(BasePaginator):
    """Retry capped or timed-out ranges in halves, earlier half first. A
    table with a ``status`` is first asked once without bounds, for the rows
    of its other status."""

    def __init__(self, table: Table, start: datetime, end: datetime) -> None:
        super().__init__()
        assert table.bounds is not None
        self.bounds = table.bounds
        self.status = table.status
        self.window = (start, end)
        self.waiting: dict[str, object] = {}
        self.timeout_splits = 0
        # Ranges still to ask, the next one last; None is the unbounded ask.
        self.ranges: list[tuple[datetime, datetime] | None] = []

    def init_request(self, request: Request) -> None:
        self.timeout_splits = 0
        self.waiting.clear()
        self.ranges = [self.window] if self.status is None else [self.window, None]
        self._has_next_page = True
        self._ask(request)

    def update_state(
        self, response: Response, data: list[object] | None = None
    ) -> None:
        asked = self.ranges.pop()
        if failure := error(response):
            if EXECUTION_TIMEOUT in str(failure):
                if self.timeout_splits >= MAX_TIMEOUT_SPLITS:
                    _ = refuse_errors(response)
                self.timeout_splits += 1
            self.ranges += halves(asked, response)
        elif self.status is not None and data is not None:
            self._prefer_assigned(data, unbounded=asked is None)
        self._has_next_page = bool(self.ranges)

    def _prefer_assigned(self, data: list[object], *, unbounded: bool) -> None:
        """dlt yields this page after update_state. Hold only the waiting list
        until the last successful range, so an order assigned during the read
        always keeps its newer details and products, regardless of merge order."""
        for row in data:
            identity = (json_object(row) or {}).get("ID")
            if not isinstance(identity, (str, int)) or not str(identity).strip():
                raise ValueError("VeraCore api/Orders returned a record without id")
            if unbounded:
                self.waiting[str(identity)] = row
            else:
                _ = self.waiting.pop(str(identity), None)
        if unbounded:
            data.clear()
        elif not self.ranges:
            data.extend(self.waiting.values())
            self.waiting.clear()

    def update_request(self, request: Request) -> None:
        if self.ranges:
            self._ask(request)

    def _ask(self, request: Request) -> None:
        # dlt's rest_api sends the endpoint's params as a dict.
        params = cast(dict[str, str], request.params or {})
        low, high = self.bounds
        asked = self.ranges[-1]
        if asked is None:
            assert self.status is not None
            params[self.status[0]] = self.status[2]
            _ = params.pop(low, None), params.pop(high, None)
        else:
            params[low], params[high] = map(stamp, asked)
            if self.status is not None:
                params[self.status[0]] = self.status[1]
        request.params = params


def halves(
    asked: tuple[datetime, datetime] | None, response: Response
) -> list[tuple[datetime, datetime] | None]:
    """A refused range as its two halves, the later first. Bounds are whole
    seconds, so a second cannot be split, and neither can an unbounded ask."""
    if asked is None:
        _ = refuse_errors(response)
        return []
    low, high = asked
    middle = low + timedelta(seconds=(high - low).total_seconds() // 2)
    if middle == low:
        _ = refuse_errors(response)
    return [(middle, high), (low, middle)]
