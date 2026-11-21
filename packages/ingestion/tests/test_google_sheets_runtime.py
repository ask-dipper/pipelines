"""Live local Google Sheets captures (ADR 0029), with offline fixtures."""

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest
import yaml

from analytics_ingestion.defs.google_sheets import build_definitions
from analytics_ingestion.google_sheets.client import READONLY_SCOPE, Read
from analytics_ingestion.google_sheets.runtime import (
    bounded,
    load_google_sheets,
)
from analytics_ingestion.kit.dagster import cron
from analytics_ingestion.kit.google import service_account_credentials
from tests.client_files import client
from tests.duckdb_reads import coverage, raw_rows
from tests.test_google_sheets import FIELDS, SHEET_ID, SPREADSHEET_ID, Sheet

SHEET: dict[str, object] = {
    "table": "products",
    "spreadsheet_id": SPREADSHEET_ID,
    "sheet_id": SHEET_ID,
    "columns": dict(FIELDS),
    "text_columns": ["sku"],
}
SETTINGS: dict[str, object] = {"service_account": {"type": "service_account"}}


def listed(*sheets: dict[str, object], schedule: str = "") -> str:
    """client.yaml's sources, listing google_sheets with these tabs."""
    block: dict[str, object] = {"sheets": list(sheets or [SHEET])}
    if schedule:
        block["schedule"] = {"refresh": schedule}
    return yaml.safe_dump({"sources": {"google_sheets": block}})


def fixture_reader(sheet: Sheet) -> Callable[[str], Read]:
    def reader(spreadsheet_id: str) -> Read:
        assert spreadsheet_id == SPREADSHEET_ID
        return sheet

    return reader


def environment(root: Path, *sheets: dict[str, object]) -> dict[str, str]:
    """A local environment whose client.yaml lists these tabs, by default
    ``SHEET``, beside any file a test selects for its definitions."""
    folder = root / "secrets"
    folder.mkdir(exist_ok=True)
    (folder / "google_sheets.json").write_text(json.dumps(SETTINGS))
    config = root / "sheets.yaml"
    _ = config.write_text(
        "version: 1\nclient: fixture\nreporting_time_zone: UTC\n"
        "warehouse: snowflake\n" + listed(*sheets)
    )
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_CLIENT_CONFIG": str(config),
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(folder),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
    }


@pytest.mark.parametrize("target", ["", "ci", "development", "production"])
def test_live_capture_is_local_only(tmp_path: Path, target: str) -> None:
    """Remote loads need separate authority; CI uses fixtures only."""
    env = environment(tmp_path) | {"ANALYTICS_ENVIRONMENT": target}
    with pytest.raises(ValueError, match="local"):
        _ = load_google_sheets(env, reader=fixture_reader(Sheet(["A"])))


def test_settings_need_a_service_account(tmp_path: Path) -> None:
    env = environment(tmp_path)
    (tmp_path / "secrets" / "google_sheets.json").write_text(json.dumps({}))
    with pytest.raises(ValueError, match="service_account"):
        _ = load_google_sheets(env, reader=fixture_reader(Sheet(["A"])))


def test_local_capture_writes_the_raw_file_local_dbt_attaches(
    tmp_path: Path,
) -> None:
    sheet = Sheet(["A", None, "B"])

    captures = load_google_sheets(environment(tmp_path), reader=fixture_reader(sheet))
    capture_id = captures["products"]

    raw = tmp_path / "state" / "google_sheets" / "local" / "google_sheets.duckdb"
    assert raw_rows(
        raw,
        "select _capture_id, sku, _sheet_row "
        "from raw_google_sheets.products_rows order by _sheet_row",
    ) == [(capture_id, "A", 2), (capture_id, "B", 4)]
    assert raw_rows(
        raw, "select capture_id, row_count from raw_google_sheets.products_captures"
    ) == [(capture_id, 2)]


def test_reads_stop_at_the_wall_limit() -> None:
    now = [0.0]
    calls: list[dict[str, object]] = []

    def read(params: dict[str, object]) -> object:
        calls.append(params)
        now[0] += 50
        return {}

    limited = bounded(read, seconds=120, clock=lambda: now[0])
    _ = limited({"first": 1})
    _ = limited({"second": 2})
    with pytest.raises(ValueError, match="120-second"):
        _ = limited({"third": 3})
    assert len(calls) == 3
    with pytest.raises(ValueError, match="120-second"):
        _ = limited({"fourth": 4})
    assert len(calls) == 3


def test_invalid_credential_does_not_leak() -> None:
    with pytest.raises(ValueError, match="credential is invalid") as error:
        _ = service_account_credentials(
            {"private_key": "private fixture"}, READONLY_SCOPE, "google_sheets.json"
        )
    assert "private fixture" not in str(error.value)


def test_activation_requires_a_readable_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = client(monkeypatch, tmp_path, listed())
    env = environment(tmp_path)
    definitions = build_definitions(config, env)
    job = definitions.resolve_job_def("google_sheets_capture")
    assert job.tags["analytics/exclusive-resource"] == "google-sheets"
    assert job.tags["dagster/retry_on_asset_or_op_failure"] == "false"
    assert job.tags["dagster/max_runtime"] == "600"
    assert definitions.schedules is None
    (tmp_path / "secrets" / "google_sheets.json").unlink()
    with pytest.raises(ValueError, match="google_sheets.json"):
        _ = build_definitions(config, env)


def test_a_schedule_block_adds_a_stopped_schedule_at_its_cadence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = client(monkeypatch, tmp_path, listed(schedule="every_15_minutes"))
    (timer,) = build_definitions(config, environment(tmp_path)).schedules or []
    assert isinstance(timer, dg.ScheduleDefinition)
    assert timer.name == "google_sheets_capture_refresh_schedule"
    assert timer.cron_schedule == cron("every_15_minutes", timer.name)
    assert timer.default_status == dg.DefaultScheduleStatus.STOPPED


def test_remote_activation_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = client(monkeypatch, tmp_path, listed())
    env = environment(tmp_path) | {"ANALYTICS_ENVIRONMENT": "development"}
    with pytest.raises(ValueError, match="local target"):
        _ = build_definitions(config, env)


def test_each_configured_tab_loads_its_own_tables(tmp_path: Path) -> None:
    env = environment(tmp_path, SHEET, SHEET | {"table": "price_list"})
    sheets = {"products": Sheet(["A"]), "price_list": Sheet(["B", "C"])}
    order = iter(sheets.values())

    captures = load_google_sheets(env, reader=lambda _: next(order))

    assert list(captures) == ["products", "price_list"]
    raw = tmp_path / "state" / "google_sheets" / "local" / "google_sheets.duckdb"
    for table, expected in (("products", ["A"]), ("price_list", ["B", "C"])):
        assert [
            row[0]
            for row in raw_rows(
                raw,
                f"select sku from raw_google_sheets.{table}_rows order by _sheet_row",
            )
        ] == expected


def test_an_unlisted_source_fails_before_source_access(tmp_path: Path) -> None:
    env = environment(tmp_path)
    Path(env["ANALYTICS_CLIENT_CONFIG"]).write_text(
        "version: 1\nclient: fixture\nreporting_time_zone: UTC\nwarehouse: snowflake\n"
    )
    sheet = Sheet(["A"])
    with pytest.raises(ValueError, match="sources.google_sheets is not listed"):
        _ = load_google_sheets(env, reader=fixture_reader(sheet))
    assert sheet.calls == []


def test_captures_are_complete_until_the_run_started(tmp_path: Path) -> None:
    before = datetime.now(UTC)

    _ = load_google_sheets(environment(tmp_path), reader=fixture_reader(Sheet(["A"])))

    raw = tmp_path / "state" / "google_sheets" / "local" / "google_sheets.duckdb"
    [(source, until)] = coverage(raw).items()
    assert source == "google_sheets"
    assert before <= until <= datetime.now(UTC)
