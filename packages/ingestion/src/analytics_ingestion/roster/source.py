"""Roster for one window of update or creation times (ADR 0058).

``ROSTER`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` is the whole source: a dlt ``rest_api`` config for Roster's v2
lists. Attributions and referral rewards are read by ``updatedAt``, clicks
by ``createdAt`` and the events that record a deleted attribution or reward
by ``createdAt``, each with Roster's ``<field>Min`` and ``<field>Max`` set to
the window; contacts have no time to filter by, so they are a snapshot, read
in full and replaced. dlt pages, retries and merges rows on
Roster's ids, so reading a window twice is harmless. Roster's bounds are
inclusive, so a row stamped exactly at the window's end is read by both
windows it touches; merge keeps one.

Every row carries ``_synced_at``, when the read that last returned it began.
"""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import cast

from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.paginators import (
    BasePaginator,
    PageNumberPaginator,
)
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from requests import Request, Response

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import dataset_name, target
from analytics_ingestion.kit.schema import DECLARED_ONLY
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.roster.source_declaration import SETTINGS
from analytics_ingestion.roster.tables import TABLES, Table

SOURCE = "roster"
BASE_URL = "https://api.getroster.com"
# Roster's gateway answers 504 at 120 seconds, so waiting longer cannot help.
REQUEST_TIMEOUT_SECONDS = 125
# A timed-out page times out again, so one more attempt is enough; the
# consumer retries the whole window.
REQUEST_ATTEMPTS = 2


def iso(value: datetime) -> str:
    """``value`` as Roster writes times: UTC, to the millisecond."""
    utc = value.astimezone(UTC).isoformat(timespec="milliseconds")
    return utc.replace("+00:00", "Z")


def pipeline(env: Mapping[str, str]) -> Pipeline:
    return target(env, SOURCE).source_pipeline(dataset_name(SOURCE))


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Every table: the windowed ones over ``[start, end)``, contacts in full.
    Settings fail before any request."""
    token = text_value(SETTINGS.read(env), "api_token")
    synced_at = datetime.now(UTC)
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "auth": {"type": "bearer", "token": token},
            "session": Client(
                request_timeout=REQUEST_TIMEOUT_SECONDS,
                request_max_attempts=REQUEST_ATTEMPTS,
                raise_for_status=False,
            ).session,
        },
        "resources": [
            resource(table, start, end, synced_at) for table in TABLES.values()
        ],
    }
    return rest_api_source(config, name=SOURCE, max_table_nesting=0)


def resource(
    table: Table, start: datetime, end: datetime, synced_at: datetime
) -> EndpointResource:
    params: dict[str, object] = {"pageSize": table.page_size, **dict(table.params)}
    if table.filter is not None:
        params[f"{table.filter}Min"] = iso(start)
        params[f"{table.filter}Max"] = iso(end)
    return {
        "name": table.name,
        "primary_key": table.key_column,
        "write_disposition": "replace" if table.filter is None else "merge",
        "columns": table.columns(),
        "schema_contract": DECLARED_ONLY,
        "endpoint": {
            "path": table.path,
            "data_selector": table.selector,
            "paginator": paginator(table),
            "params": params,
        },
        "processing_steps": [{"map": _shape(table, synced_at)}],
    }


def paginator(table: Table) -> BasePaginator:
    if table.walks_back and table.filter is not None:
        return WalkBack(table.name, table.filter, table.page_size)
    return PageNumberPaginator(
        base_page=1, page_param="pageIndex", total_path=table.total_path
    )


class WalkBack(BasePaginator):
    """Pages a list Roster answers newest first, a page at most, whatever the
    page index: each request ends where the last one's oldest row is. Both
    bounds are inclusive, so that row is read again and merge keeps one. A
    full page all at one millisecond cannot be paged past, so it fails the
    read in place of leaving the rest of the window unread."""

    def __init__(self, table: str, field: str, page_size: int) -> None:
        super().__init__()
        self.table = table
        self.field = field
        self.page_size = page_size
        self.before: str | None = None

    def update_state(
        self, response: Response, data: list[object] | None = None
    ) -> None:
        del response  # Roster's answer says nothing more than its rows.
        times = [
            str(found[self.field])
            for found in map(json_object, data or [])
            if found is not None and self.field in found
        ]
        oldest = min(times, default=None)
        if len(times) < self.page_size or oldest is None:
            self._has_next_page = False
        elif oldest == self.before:
            raise ValueError(
                f"Roster {self.table} holds more rows at {oldest} than a page "
                f"of {self.page_size}, and the feed cannot page inside one time"
            )
        self.before = oldest

    def update_request(self, request: Request) -> None:
        # dlt's rest_api sends the endpoint's params as a dict.
        params = cast(dict[str, str | None], request.params or {})
        params[f"{self.field}Max"] = self.before
        request.params = params


def _shape(table: Table, synced_at: datetime) -> Callable[[object], dict[str, object]]:
    """A dlt map step: one argument, since dlt passes ``meta`` to two."""
    return lambda item: table.row(item, synced_at)


ROSTER = windowed.WindowedSource(
    SOURCE,
    tuple(table.manifest for table in TABLES.values()),
    pipeline,
    read,
)
