"""Each load a person may start names the dataset its rows land in, so a tool
such as Dipper can say where a source's data goes without knowing the
toolkit's sources. The tag holds a name and nothing that signs in."""

import re
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import raw_dataset_name
from analytics_client_config.run_tags import DATASET, STARTABLE

from analytics_ingestion.defs.google_sheets_tabs import JOB_NAME as SHEET_TABS
from analytics_ingestion.defs.raw_look import JOB_NAME as RAW_LOOK
from analytics_ingestion.defs.source_drop import JOB_NAME as SOURCE_DROP
from analytics_ingestion.defs.source_history_trim import JOB_NAME as SOURCE_HISTORY_TRIM
from analytics_ingestion.defs.source_table_drop import JOB_NAME as SOURCE_TABLE_DROP
from tests.test_contract import CONNECTIONS
from tests.test_source_contract import load

NOT_LOADS = (
    "bigquery_estimate",
    RAW_LOOK,
    SOURCE_TABLE_DROP,
    SHEET_TABS,
    SOURCE_DROP,
    SOURCE_HISTORY_TRIM,
)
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

    sheets_conn = CONNECTIONS["google_sheets"]
    bq_conn = CONNECTIONS["bigquery"]
    per_table = {
        f"google_sheets_{sheets_conn}_products_load": f"google_sheets_{sheets_conn}",
        f"bigquery_{bq_conn}_items_load": f"bigquery_{bq_conn}",
        f"bigquery_{bq_conn}_inventory_by_item_load": f"bigquery_{bq_conn}",
    }
    for job_name, ds in found.items():
        source = per_table.get(job_name, job_name.removesuffix("_load"))
        assert ds == raw_dataset_name(source), (
            f"{job_name}: expected {raw_dataset_name(source)}, got {ds}"
        )

    expected = {
        "klaviyo_load": "raw_klaviyo",
        "meta_ads_objects_load": "raw_meta_ads_objects",
        "meta_ads_insights_load": "raw_meta_ads_insights",
        "meta_ads_breakdowns_load": "raw_meta_ads_breakdowns",
        "meta_ads_hourly_load": "raw_meta_ads_hourly",
        f"google_sheets_{sheets_conn}_products_load": (
            f"raw_google_sheets_{sheets_conn}"
        ),
        f"bigquery_{bq_conn}_items_load": f"raw_bigquery_{bq_conn}",
        f"bigquery_{bq_conn}_inventory_by_item_load": f"raw_bigquery_{bq_conn}",
        f"snowflake_{CONNECTIONS['snowflake']}_load": (
            f"raw_snowflake_{CONNECTIONS['snowflake']}"
        ),
        f"veracore_{CONNECTIONS['veracore']}_load": (
            f"raw_veracore_{CONNECTIONS['veracore']}"
        ),
        "shopify_orders_load": "raw_shopify_orders",
        "shopify_sessions_load": "raw_shopify_sessions",
        "loop_returns_load": "raw_loop_returns",
    }
    assert {job: found.get(job) for job in expected} == expected
