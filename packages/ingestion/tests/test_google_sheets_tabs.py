"""The job that lists a spreadsheet's tabs, against the offline Sheets fake."""

import json
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config.run_tags import CHECK_LANE, STARTABLE

from analytics_ingestion.definitions import defs
from analytics_ingestion.defs.google_sheets_tabs import JOB_NAME, job
from tests.client_files import write_client
from tests.conftest import ThrottledAdapter
from tests.google_sheets_fakes import FakeSheets, FakeTab, environment, token_of


def run(spreadsheet_id: str, connection: str = "c") -> dg.ExecuteInProcessResult:
    settings = {"connection": connection, "spreadsheet_id": spreadsheet_id}
    config = {"ops": {"list_tabs": {"config": settings}}}
    return job.execute_in_process(run_config=config, raise_on_error=False)


def failure(result: dg.ExecuteInProcessResult) -> str:
    [event] = [event for event in result.all_events if event.is_step_failure]
    error = event.step_failure_data.error
    assert error is not None
    return error.message


def test_the_job_reports_each_tab_by_id_and_title(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeSheets(
        {
            ("sheet-1", 0): FakeTab("Product catalog", [["SKU"], ["A-1"]]),
            ("sheet-1", 1789): FakeTab("Bob's {prices}", []),
            ("sheet-2", 5): FakeTab("Other", []),
        }
    ).install(throttled_adapter, monkeypatch)
    for name, value in environment(tmp_path).items():
        monkeypatch.setenv(name, value)

    result = run("sheet-1")

    assert result.success
    [output] = [event for event in result.all_events if event.is_successful_output]
    metadata = output.step_output_data.metadata
    assert metadata["connection"].value == "c"
    assert metadata["spreadsheet_id"].value == "sheet-1"
    assert metadata["tabs"].value == [
        {"tab_id": 0, "title": "Product catalog"},
        {"tab_id": 1789, "title": "Bob's {prices}"},
    ]
    # It lists tabs and reads no cells.
    assert (fake.listed, fake.asked) == (["sheet-1"], [])
    assert json.dumps(metadata["tabs"].value)
    # Each connection's spreadsheets are read with its own key.
    assert fake.headers == {f"Bearer {token_of('google_sheets_c')}"}
    assert run("sheet-2", "d").success
    assert f"Bearer {token_of('google_sheets_d')}" in fake.headers


def test_a_spreadsheet_google_will_not_show_fails_naming_it(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeSheets({}).install(throttled_adapter, monkeypatch)
    for name, value in environment(tmp_path).items():
        monkeypatch.setenv(name, value)

    result = run("sheet-9")

    assert not result.success
    assert "can't read spreadsheet sheet-9: share it" in failure(result)


def test_a_missing_key_fails_saying_where_it_goes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ANALYTICS_ENVIRONMENT", "local")
    monkeypatch.setenv("ANALYTICS_SOURCE_SECRETS_ROOT", str(tmp_path))

    result = run("sheet-1")

    assert not result.success
    message = failure(result)
    assert "Google Sheets has no working service-account key" in message
    assert "google_sheets_c.json must be a readable settings file" in message


def test_a_spreadsheet_id_that_is_not_one_is_refused() -> None:
    result = run("sheet 1/../x")

    assert not result.success
    assert "is not a spreadsheet ID" in failure(result)


@pytest.mark.parametrize("connection", ["", "C", "a.b", "../x", "a b"])
def test_a_connection_name_that_is_not_one_is_refused(connection: str) -> None:
    result = run("sheet-1", connection)

    assert not result.success
    assert "is not a connection name" in failure(result)


def test_the_job_is_startable_beside_loads_and_defined_without_the_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert STARTABLE.items() <= job.tags.items()
    assert CHECK_LANE.items() <= job.tags.items()
    _ = write_client(monkeypatch, tmp_path)

    assert JOB_NAME in {found.name for found in defs().jobs or []}
