"""Roster for one window of update or creation times (ADR 0058).

``ROSTER`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` is the whole source: a dlt ``rest_api`` config for Roster's v2
lists. Attributions and referral rewards are read by ``updatedAt`` and
clicks by ``createdAt``, each with Roster's ``<field>Min`` and ``<field>Max``
set to the window; contacts have no time to filter by, so they are a
snapshot, read in full and replaced. dlt pages, retries and merges rows on
Roster's ids, so reading a window twice is harmless. Roster's bounds are
inclusive, so a row stamped exactly at the window's end is read by both
windows it touches; merge keeps one.

Every row carries ``_synced_at``, when the read that last returned it began.
"""

from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime

import dlt
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.roster.tables import CONTRACT, TABLES, Table
from analytics_ingestion.settings_forms import ROSTER as SETTINGS

SOURCE = "roster"
DATASET = "raw_roster"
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
    return target(env, SOURCE).source_pipeline(DATASET)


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
    return roster(rest_api_resources(config))


def resource(
    table: Table, start: datetime, end: datetime, synced_at: datetime
) -> EndpointResource:
    params: dict[str, object] = {"pageSize": table.page_size}
    if table.filter is not None:
        params[f"{table.filter}Min"] = iso(start)
        params[f"{table.filter}Max"] = iso(end)
    return {
        "name": table.name,
        "primary_key": table.key_column,
        "write_disposition": "replace" if table.filter is None else "merge",
        "columns": table.columns(),
        "schema_contract": CONTRACT,
        "endpoint": {
            "path": table.path,
            "data_selector": table.selector,
            "paginator": PageNumberPaginator(
                base_page=1, page_param="pageIndex", total_path=table.total_path
            ),
            "params": params,
        },
        "processing_steps": [{"map": _shape(table, synced_at)}],
    }


def _shape(table: Table, synced_at: datetime) -> Callable[[object], dict[str, object]]:
    """A dlt map step: one argument, since dlt passes ``meta`` to two."""
    return lambda item: table.row(item, synced_at)


@dlt.source(name=SOURCE, max_table_nesting=0)
def roster(resources: list[DltResource]) -> Iterator[DltResource]:
    for table, found in zip(TABLES.values(), resources, strict=True):
        yield found.apply_hints(
            additional_table_hints={"description": table.description}
        )


ROSTER = windowed.WindowedSource(
    SOURCE,
    tuple(table.manifest for table in TABLES.values()),
    pipeline,
    read,
)
