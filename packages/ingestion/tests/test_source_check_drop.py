from collections.abc import Callable
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from analytics_client_config.run_tags import CHECK_LANE, STARTABLE
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.client_pipes.check import check_pipe
from analytics_ingestion.defs import source_check
from analytics_ingestion.defs.source_check_drop import (
    JOB_NAME,
    METADATA,
    build_definitions,
    job,
)
from analytics_ingestion.kit.drop import drop_dataset
from tests.duckdb_reads import raw_rows
from tests.pipe_fakes import PIPE as HELPDESK
from tests.pipe_fakes import TOKEN, FakeApi, client_repo, commit
from tests.source_environment import write_settings
from tests.test_kit_coverage import duckdb as duckdb_pipeline
from tests.test_kit_coverage import ducklake, loaded

FILE = Path("state") / "helpdesk" / "local" / "helpdesk.duckdb"


def _settings(name: str) -> dict[str, object]:
    return {"ops": {"drop_source_check": {"config": {"name": name}}}}


def _checked(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Check pipe helpdesk, so its scratch dataset is in its DuckDB file,
    beside a raw dataset of the pipe's own, and select that environment."""
    _ = FakeApi(rows=3).install(monkeypatch)
    repo = client_repo(root)
    ref = commit(repo, {"pipes/helpdesk.yaml": HELPDESK})
    env = {
        **write_settings(root, {"helpdesk": {"api_token": TOKEN}}),
        "ANALYTICS_CLIENT_REPO": str(repo),
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    _ = check_pipe(env, ref, "helpdesk")
    with duckdb.connect(str(root / FILE)) as db:
        _ = db.execute("create schema raw_helpdesk")
        _ = db.execute("create table raw_helpdesk.tickets as select 1 as id")


def _schemas(root: Path) -> set[str]:
    rows = raw_rows(root / FILE, "select schema_name from information_schema.schemata")
    return {str(name) for (name,) in rows}


def _report(result: dg.ExecuteInProcessResult) -> dict[str, object]:
    [output] = [
        event.step_output_data.metadata
        for event in result.all_events
        if event.is_successful_output
    ]
    return {key: value.value for key, value in output.items()}


def _dropped(result: dg.ExecuteInProcessResult) -> object:
    return _report(result)["dropped"]


def test_the_job_drops_the_scratch_dataset_and_nothing_else(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _checked(tmp_path, monkeypatch)
    assert "check_helpdesk" in _schemas(tmp_path)

    result = job.execute_in_process(run_config=_settings("helpdesk"))

    assert _dropped(result) is True
    assert set(_report(result)) == set(METADATA)
    assert "check_helpdesk" not in _schemas(tmp_path)
    assert "raw_helpdesk" in _schemas(tmp_path)


def test_a_second_drop_finds_nothing_and_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _checked(tmp_path, monkeypatch)
    _ = job.execute_in_process(run_config=_settings("helpdesk"))

    again = job.execute_in_process(run_config=_settings("helpdesk"))

    assert again.success
    assert _dropped(again) is False


def test_a_drop_of_a_pipe_never_checked_creates_no_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for key, value in write_settings(tmp_path).items():
        monkeypatch.setenv(key, value)

    result = job.execute_in_process(run_config=_settings("helpdesk"))

    assert _dropped(result) is False
    assert not (tmp_path / FILE).exists()


def test_the_drop_waits_for_a_check_of_the_same_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _checked(tmp_path, monkeypatch)
    with dg.instance_for_test() as instance:
        for run_id, name in (("other", "orders"), ("same", "helpdesk")):
            config = {"ref": "draft", "name": name}
            _ = instance.add_run(
                dg.DagsterRun(
                    job_name=source_check.JOB_NAME,
                    run_id=run_id,
                    run_config={"ops": {"check_source_draft": {"config": config}}},
                    status=dg.DagsterRunStatus.STARTED,
                )
            )

        with pytest.raises(dg.Failure, match=r"source_check of helpdesk .*run same"):
            _ = job.execute_in_process(
                run_config=_settings("helpdesk"), instance=instance
            )

    assert "check_helpdesk" in _schemas(tmp_path)


def test_the_drop_refuses_a_name_that_is_not_a_pipe_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _checked(tmp_path, monkeypatch)

    with pytest.raises(dg.Failure, match="is not a pipe name"):
        _ = job.execute_in_process(run_config=_settings("helpdesk; drop"))


def test_the_job_is_a_startable_check_that_registers_with_the_repository() -> None:
    assert job.name == JOB_NAME
    assert STARTABLE.items() <= job.tags.items()
    assert CHECK_LANE.items() <= job.tags.items()
    assert job.tags["dagster/max_retries"] == "0"
    assert not build_definitions({}).jobs
    found = build_definitions({"ANALYTICS_CLIENT_REPO": "/srv/client"})
    assert [j.name for j in found.jobs or []] == [JOB_NAME]


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_a_dataset_is_dropped_on_each_warehouse(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = loaded(warehouse(tmp_path))

    assert drop_dataset(pipeline.destination, "raw")
    with pipeline.sql_client() as client:
        assert not client.has_dataset()
    assert not drop_dataset(pipeline.destination, "raw")
