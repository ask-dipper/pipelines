"""Gorgias for one window of update or creation times (ADR 0058).

``GORGIAS`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` is the whole source: a dlt ``rest_api`` config for Gorgias's
lists, each paged by ``meta.next_cursor``. Gorgias filters only its events
by time, so events ask for the window. Tickets, messages, customers and
satisfaction surveys have no time filter, so each is listed newest first by
the time it is windowed on, starting at the window's end, and dlt's
incremental keeps the rows in ``[start, end)`` and stops at the first row
older than the window. A survey's later send and answer arrive as events. Users,
teams and tags are snapshots, read in full and replaced. dlt pages, retries
(Gorgias answers 429 with ``Retry-After`` past its rate limit) and merges
rows on Gorgias's ids, so reading a window twice is harmless.

Every row carries ``_synced_at``, when the read that last returned it began.
Gorgias writes times in UTC without an offset, and is asked for them so.
"""

import base64
import json
import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from threading import Lock
from time import monotonic, sleep

from dlt.extract.source import DltSource
from dlt.sources.helpers.requests import Client
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from requests import Response
from requests.adapters import HTTPAdapter

from analytics_ingestion.gorgias.source_declaration import SETTINGS
from analytics_ingestion.gorgias.tables import FILTERED, SPECS, SYNCED_AT
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.rest import Row, TableSpec, resource
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import WindowedSource, utc_text

SOURCE = "gorgias"
# The most Gorgias answers a request.
PAGE_SIZE = 100
# The manifest: what this source can load, for any orchestrator.
TABLES = tuple(spec.manifest for spec in SPECS)


def _paced[**P](send: Callable[P, Response]) -> Callable[P, Response]:
    """Pace every HTTP attempt on this load, including dlt's own retries.

    API keys share 40 calls per 20 seconds on standard accounts. Leave room
    for other users and pause sooner when the account reports a busy bucket.
    https://developers.gorgias.com/reference/limitations
    """

    lock = Lock()
    next_call = 0.0

    def attempt(*args: P.args, **kwargs: P.kwargs) -> Response:
        nonlocal next_call
        with lock:
            wait = next_call - monotonic()
            if wait > 0:
                sleep(wait)
            next_call = monotonic() + 20 / 32
            response = send(*args, **kwargs)
            usage = response.headers.get("X-Gorgias-Account-Api-Call-Limit", "")
            match = re.fullmatch(r"(\d{1,6})/(\d{1,6})", usage.strip())
            if response.status_code == 429 or (
                match and int(match[2]) > 0 and int(match[1]) * 4 >= int(match[2]) * 3
            ):
                # Give back a quarter of a standard window. dlt handles
                # Retry-After separately. Count that wait toward this pause.
                next_call = monotonic() + 5
            return response

    return attempt


def before(value: datetime) -> str:
    """A cursor that starts a newest-first list just before ``value``.

    Gorgias pages by keyset: its cursor is base64 JSON ``["next", <sort
    value>, <id>]`` and lists the rows that sort before that point. Id 0 puts
    the start just before every row at ``value``, which belong to the next
    window, so an old window reads its own pages, not every newer one.
    """
    at = value.astimezone(UTC).replace(tzinfo=None).isoformat(timespec="microseconds")
    return base64.b64encode(json.dumps(["next", at, 0]).encode()).decode()


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Every table: the windowed ones over ``[start, end)``, the snapshots in
    full. Settings fail before any request."""
    settings = SETTINGS.read(env)
    session = Client(raise_for_status=False).session
    adapter = HTTPAdapter()
    adapter.send = _paced(adapter.send)
    session.mount("https://", adapter)
    synced_at = datetime.now(UTC)
    config: RESTAPIConfig = {
        "client": {
            "base_url": f"https://{text_value(settings, 'domain')}/api/",
            "auth": {
                "type": "http_basic",
                "username": text_value(settings, "email"),
                "password": text_value(settings, "api_key"),
            },
            "paginator": {
                "type": "cursor",
                "cursor_path": "meta.next_cursor",
                "cursor_param": "cursor",
            },
            "session": session,
        },
        "resources": [_resource(spec, start, end, synced_at) for spec in SPECS],
    }
    return rest_api_source(config, name=SOURCE, max_table_nesting=0)


def _resource(
    spec: TableSpec, start: datetime, end: datetime, synced_at: datetime
) -> EndpointResource:
    params: dict[str, object] = {"limit": PAGE_SIZE}
    shape = _synced(spec, synced_at)
    if spec.window is None:
        return resource(spec, params, shape)
    if spec.name in FILTERED:
        params[f"{spec.window}[gte]"] = utc_text(start, "")
        params[f"{spec.window}[lt]"] = utc_text(end, "")
        params["order_by"] = f"{spec.window}:asc"
        return resource(spec, params, shape)
    params["order_by"] = f"{spec.window}:desc"
    params["cursor"] = before(end)
    return resource(
        spec,
        params,
        shape,
        {
            "cursor_path": spec.window,
            "initial_value": utc_text(start, ""),
            "end_value": utc_text(end, ""),
            "row_order": "desc",
        },
    )


def _synced(spec: TableSpec, synced_at: datetime) -> Callable[[object], Row]:
    """A dlt map step: one record's declared columns, read at ``synced_at``."""
    return lambda item: spec.row({**(json_object(item) or {}), SYNCED_AT: synced_at})


GORGIAS = WindowedSource(SOURCE, TABLES, read)
