"""Live local Google Sheets captures of the tabs client.yaml lists.

The service account key is ``service_account`` in the settings file
``google_sheets.json`` (``settings_forms.GOOGLE_SHEETS``).

Only the local target reads live sheets (ADR 0029); remote loads and schedules
need their own approval, and CI uses fixtures. Each configured tab loads
``<table>_rows`` and ``<table>_captures`` in the ``raw_google_sheets`` dataset
through its own dlt pipeline, so one tab's pending package never blocks another.
"""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from functools import partial
from time import monotonic

from analytics_ingestion.google_sheets.client import READONLY_SCOPE, Read, google_reader
from analytics_ingestion.google_sheets.source import capture_sheet
from analytics_ingestion.google_sheets.spec import SOURCE, configured_sheets
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.google import service_account_credentials
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.settings_file import json_value
from analytics_ingestion.settings_forms import GOOGLE_SHEETS

DATASET = "raw_google_sheets"
WALL_SECONDS = 120

# Opens a reader for one spreadsheet ID; tests supply fixtures.
Reader = Callable[[str], Read]


def bounded(
    read: Read,
    *,
    seconds: float = WALL_SECONDS,
    clock: Callable[[], float] = monotonic,
) -> Read:
    """Fail the capture once its reads pass the wall limit, from the first read.

    Each response also has its own 40-second budget in ``google_reader``.
    """
    started: list[float] = []

    def call(params: dict[str, object]) -> object:
        if not started:
            started.append(clock())
        message = f"Google Sheets capture exceeded its {seconds:g}-second wall limit"
        if clock() - started[0] > seconds:
            raise ValueError(message)
        result = read(params)
        if clock() - started[0] > seconds:
            raise ValueError(message)
        return result

    return call


def load_google_sheets(
    env: Mapping[str, str], *, reader: Reader | None = None
) -> dict[str, str]:
    """Manual orchestrated run: capture every configured tab, in settings order.

    Returns each table's capture ID. Tests supply ``reader`` in place of live sheets.
    """
    destination = target(env, SOURCE, local_only=True)
    specs = configured_sheets(env)
    info = json_value(GOOGLE_SHEETS.read(env), "service_account")
    if reader is None:
        reader = partial(
            google_reader,
            service_account_credentials(
                info, READONLY_SCOPE, f"{SOURCE}.json service_account"
            ),
        )
    started = datetime.now(UTC)
    captures: dict[str, str] = {}
    pipeline = None
    for spec in specs:
        pipeline = destination.source_pipeline(DATASET, scope=spec.table)
        captures[spec.table] = capture_sheet(
            pipeline, bounded(reader(spec.spreadsheet_id)), spec
        )
    if pipeline is not None:
        # Every tab was read in full after the run started.
        coverage.publish(pipeline, SOURCE, started)
    return captures
