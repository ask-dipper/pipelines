"""VeraCore warehouse orders, packages and stock for one window (ADR 0058).

``source(name)`` is the source's public interface for one client.yaml
connection, ``veracore.<name>`` (ADR 0067): one VeraCore system, read with
the web service user in ``veracore_<name>.json`` and loaded into
``raw_veracore_<name>``. Its manifest is ``TABLES``; callers use ``kit.windowed.load``.
It imports no orchestrator and keeps no cursor.

``read`` signs in once with the web service user (``POST api/Login``) and is
then a dlt ``rest_api`` config for VeraCore's Public.Api lists:

* Warehouse orders by creation time, packages by the time they were
  recorded as shipped and fully canceled orders by cancellation time, each
  with VeraCore's start and end dates set to the window, ``[start, end)`` in
  UTC whole seconds, as VeraCore reads them. Orders merge on their key.
  The orders lists do not page, and VeraCore refuses a range holding 5,000
  or more orders, so a refused range is asked again as its two halves, down
  to a second, VeraCore's smallest range.
  Packages have none, so a reread window replaces every package stamped
  with a time it lists (dlt's delete-insert on that time). Reading a window
  twice is harmless.
* Offers and per-warehouse inventory have no time to filter by, so they are
  snapshots, read in full and replaced.

dlt pages, retries and writes nested lists as nested tables. Only the
columns ``tables`` declares load; names, street addresses and anything else
are dropped before dlt sees them. A response with an ``Error`` fails the read
rather than loading nothing.
"""

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import cast

import dlt
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.paginators import (
    BasePaginator,
    PageNumberPaginator,
    SinglePagePaginator,
)
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from requests import Request, Response

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import dataset_name, target, target_name
from analytics_ingestion.kit.schema import DECLARED_ONLY, columns
from analytics_ingestion.kit.settings_file import SettingsFile, text_value
from analytics_ingestion.veracore.source_declaration import SETTINGS
from analytics_ingestion.veracore.tables import TABLES, Table

SOURCE = "veracore"
PAGE_SIZE = 1000
# VeraCore's 400 answer to a range holding 5,000 or more orders.
CAP = "5000+ orders"
REQUEST_TIMEOUT_SECONDS = 180


def base_url(host: str) -> str:
    return f"https://{host}/VeraCore/Public.Api/"


def stamp(moment: datetime) -> str:
    """``moment`` as VeraCore's date filters take it: UTC, whole seconds."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S")


def source(name: str) -> windowed.WindowedSource:
    """Connection ``name``'s VeraCore system, as client.yaml lists it."""
    settings = SETTINGS.connection(name)

    def pipeline(env: Mapping[str, str]) -> Pipeline:
        """The system's pipeline; its state belongs to the system and destination."""
        values = settings.read(env)
        scope = f"{text_value(values, 'host')}/{text_value(values, 'system_id')}"
        return target(env, target_name(f"{SOURCE}.{name}")).source_pipeline(
            dataset_name(f"{SOURCE}.{name}"), scope=scope
        )

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        return read(env, settings, (start, end))

    manifest = tuple(table.manifest for table in TABLES.values())
    return windowed.WindowedSource(f"{SOURCE}.{name}", manifest, pipeline, window)


def session() -> Client:
    return Client(request_timeout=REQUEST_TIMEOUT_SECONDS, raise_for_status=False)


def sign_in(env: Mapping[str, str], file: SettingsFile) -> str:
    """A bearer token for the web service user. Errors never repeat a secret."""
    settings = file.read(env)
    response = session().session.post(
        base_url(text_value(settings, "host")) + "api/Login",
        json={
            "userName": text_value(settings, "username"),
            "password": text_value(settings, "password"),
            "systemId": text_value(settings, "system_id"),
        },
    )
    if not response.ok:
        raise ValueError(f"VeraCore sign-in failed: HTTP {response.status_code}")
    body = json_object(cast(object, response.json()))
    token = None if body is None else body.get("Token")
    if not isinstance(token, str) or not token:
        error = None if body is None else body.get("Error")
        raise ValueError(f"VeraCore sign-in failed: {error or 'no token returned'}")
    return token


def read(
    env: Mapping[str, str], file: SettingsFile, window: tuple[datetime, datetime]
) -> DltSource:
    """Every table: the windowed ones over ``[start, end)``, offers and
    inventory in full. Settings fail before any request."""
    start, end = window
    host = text_value(file.read(env), "host")
    config: RESTAPIConfig = {
        "client": {
            "base_url": base_url(host),
            "auth": {"type": "bearer", "token": sign_in(env, file)},
            "session": session().session,
        },
        "resources": [resource(table, start, end) for table in TABLES.values()],
    }
    # Times stay VeraCore's text; staging reads them, with or without offset.
    schema = dlt.Schema(SOURCE)
    schema.remove_type_detection("iso_timestamp")
    return rest_api_source(config, name=SOURCE, schema=schema)


def resource(table: Table, start: datetime, end: datetime) -> EndpointResource:
    params: dict[str, object] = {}
    if table.bounds is not None and table.paged:
        low, high = table.bounds
        params[low] = stamp(start)
        params[high] = stamp(end)
    if table.paged:
        params["request.pageSize"] = PAGE_SIZE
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
            "response_actions": [
                halved_on_cap if table.bounds and not table.paged else refuse_errors
            ],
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
        return HalvingPaginator(table.bounds, start, end)
    return SinglePagePaginator()


class HalvingPaginator(BasePaginator):
    """Asks for ``[start, end)`` whole; each range VeraCore refuses as holding
    5,000 or more orders is asked again as two halves, the earlier first."""

    def __init__(self, bounds: tuple[str, str], start: datetime, end: datetime) -> None:
        super().__init__()
        self.bounds = bounds
        self.start = start
        self.end = end
        # Ranges still to ask, the next one last.
        self.ranges: list[tuple[datetime, datetime]] = []

    def init_request(self, request: Request) -> None:
        self.ranges = [(self.start, self.end)]
        self._has_next_page = True
        self._ask(request)

    def update_state(
        self, response: Response, data: list[object] | None = None
    ) -> None:
        del data  # A refused range answers no rows.
        low, high = self.ranges.pop()
        if capped(response):
            # Bounds are whole seconds, so a second cannot be split.
            middle = low + timedelta(seconds=(high - low).total_seconds() // 2)
            if middle == low:
                refuse_errors(response)
            self.ranges += [(middle, high), (low, middle)]
        self._has_next_page = bool(self.ranges)

    def update_request(self, request: Request) -> None:
        if self.ranges:
            self._ask(request)

    def _ask(self, request: Request) -> None:
        # dlt's rest_api sends the endpoint's params as a dict.
        params = cast(dict[str, str], request.params or {})
        low, high = self.bounds
        params[low], params[high] = map(stamp, self.ranges[-1])
        request.params = params


def error(response: Response) -> object:
    body = json_object(cast(object, response.json()))
    return None if body is None else body.get("Error") or body.get("error")


def capped(response: Response) -> bool:
    return CAP in str(error(response) or "")


def refuse_errors(response: Response, *_: object, **__: object) -> Response:
    """Fail on an answer whose ``Error`` is set, which VeraCore sends with 200."""
    if found := error(response):
        raise ValueError(f"VeraCore {response.request.path_url} failed: {found}")
    return response


def halved_on_cap(response: Response, *_: object, **__: object) -> Response:
    """Like ``refuse_errors``, but leave a refused range to ``HalvingPaginator``.

    VeraCore refuses it with a 400, which dlt would raise after this hook, so
    the refusal is passed on as a 200 that answers no rows."""
    if not capped(response):
        return refuse_errors(response)
    response.status_code = 200
    return response
