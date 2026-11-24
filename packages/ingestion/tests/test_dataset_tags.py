"""Each load a person may start names the dataset its rows land in, so a tool
such as Dipper can say where a source's data goes without knowing the
toolkit's sources. The tag holds a name and nothing that signs in."""

import re
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config.run_tags import STARTABLE

from analytics_ingestion.defs.raw_look import JOB_NAME as RAW_LOOK
from analytics_ingestion.kit.dagster import DATASET
from tests.test_contract import CONNECTION
from tests.test_source_contract import load

NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def datasets(loaded: dg.Definitions) -> dict[str, str | None]:
    """The dataset tag of each startable load, by job name. ``raw_look`` is
    startable and reads a dataset it is given, so it names none."""
    found: dict[str, str | None] = {}
    for job in loaded.jobs or []:
        tags = dict(job.tags or {})
        startable = all(tags.get(key) == value for key, value in STARTABLE.items())
        if startable and job.name != RAW_LOOK:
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
        "klaviyo_activity_load": "raw_klaviyo",
        "klaviyo_membership_load": "raw_klaviyo",
        "klaviyo_load": "raw_klaviyo",
        "meta_ads_load": "raw_meta_ads",
        "google_sheets_capture": "raw_google_sheets",
        f"bigquery_{CONNECTION}_load": f"raw_{CONNECTION}",
        "shopify_orders_dlt_load": "SHOPIFY_ORDERS_RAW",
        "shopify_sessions_dlt_load": "SHOPIFY_SESSIONS_RAW",
        "loop_returns_dlt_snapshot": "loop_return_headers_raw",
    }
    assert {job: found.get(job) for job in expected} == expected


def test_a_shopify_load_names_the_dataset_its_variable_sets(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("SHOPIFY_ORDERS_DATASET", "ORDERS_ELSEWHERE")

    found = datasets(load(monkeypatch, tmp_path))

    assert found["shopify_orders_dlt_load"] == "ORDERS_ELSEWHERE"
    assert found["shopify_customers_dlt_load"] == "SHOPIFY_CUSTOMERS_RAW"
