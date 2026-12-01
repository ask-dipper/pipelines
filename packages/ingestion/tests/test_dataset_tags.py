"""Each load a person may start names the dataset its rows land in, so a tool
such as Dipper can say where a source's data goes without knowing the
toolkit's sources. The tag holds a name and nothing that signs in."""

import re
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config.run_tags import STARTABLE

from analytics_ingestion.defs.google_sheets_tabs import JOB_NAME as SHEET_TABS
from analytics_ingestion.defs.raw_look import JOB_NAME as RAW_LOOK
from analytics_ingestion.defs.source_drop import JOB_NAME as SOURCE_DROP
from analytics_ingestion.defs.source_history_trim import JOB_NAME as SOURCE_HISTORY_TRIM
from analytics_ingestion.defs.source_table_drop import JOB_NAME as SOURCE_TABLE_DROP
from analytics_ingestion.kit.dagster import DATASET
from tests.test_contract import CONNECTIONS
from tests.test_source_contract import load

NOT_LOADS = (RAW_LOOK, SOURCE_TABLE_DROP, SHEET_TABS, SOURCE_DROP, SOURCE_HISTORY_TRIM)
NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def datasets(loaded: dg.Definitions) -> dict[str, str | None]:
    """The dataset tag of each startable load, by job name. ``raw_look`` is
    startable and reads a dataset it is given, ``google_sheets_tabs`` reads a
    spreadsheet it is given, and ``source_drop`` deletes the source it is
    given, so none names one."""
    found: dict[str, str | None] = {}
    for job in loaded.jobs or []:
        tags = dict(job.tags or {})
        startable = all(tags.get(key) == value for key, value in STARTABLE.items())
        if startable and job.name not in NOT_LOADS:
            found[job.name] = tags.get(DATASET)
    return found


def test_every_startable_load_names_its_dataset(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    found = datasets(load(monkeypatch, tmp_path))

    assert len(found) > 10
    assert {job for job, name in found.items() if name is None} == set()
    assert all(NAME.fullmatch(name or "") for name in found.values())


def test_a_load_names_the_dataset_its_source_writes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    found = datasets(load(monkeypatch, tmp_path))

    expected = {
        "klaviyo_load": "raw_klaviyo",
        "meta_ads_load": "raw_meta_ads",
        **{
            f"{source}_{name}_load": f"raw_{name}"
            for source, name in CONNECTIONS.items()
        },
        "shopify_orders_load": "shopify_orders_raw",
        "shopify_sessions_load": "shopify_sessions_raw",
        "loop_returns_load": "loop_return_headers_raw",
    }
    assert {job: found.get(job) for job in expected} == expected


def test_a_shopify_load_names_the_dataset_its_variable_sets(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("SHOPIFY_ORDERS_DATASET", "ORDERS_ELSEWHERE")

    found = datasets(load(monkeypatch, tmp_path))

    assert found["shopify_orders_load"] == "orders_elsewhere"
