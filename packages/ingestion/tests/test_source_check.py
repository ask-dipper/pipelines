import io
import json
from pathlib import Path

import dagster as dg
import pytest
import requests

from analytics_ingestion.client_pipes.check import CheckFailed, check_pipe
from analytics_ingestion.defs.source_check import JOB_NAME, build_definitions, job
from tests.pipe_fakes import PIPE, TOKEN, FakeApi, client_repo, commit
from tests.source_environment import write_settings


def _environment(root: Path, pipe: str = PIPE) -> tuple[dict[str, str], str]:
    repo = client_repo(root)
    ref = commit(repo, {"pipes/helpdesk.yaml": pipe})
    env = write_settings(root, {"helpdesk": {"api_token": TOKEN}})
    return {**env, "ANALYTICS_CLIENT_REPO": str(repo)}, ref


def test_a_check_loads_a_sample_into_its_scratch_dataset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = FakeApi(rows=250).install(monkeypatch)
    env, ref = _environment(tmp_path)

    report = check_pipe(env, ref, "helpdesk")

    assert report.commit == ref
    assert report.dataset == "check_helpdesk"
    assert list(report.hosts) == ["api.example.com"]
    (table,) = report.tables
    assert table.name == "tickets"
    assert table.rows == 250
    assert table.columns["subject"] == "text"
    assert table.columns["id"] == "bigint"
    assert len(table.sample) == 5
    assert set(table.sample[0]) >= {"id", "subject", "open"}
    assert {r.headers["Authorization"] for r in api.requests} == {f"Bearer {TOKEN}"}
    # Each check is a new pipeline, dropped afterwards; no state is left.
    assert not list((tmp_path / "state" / "helpdesk" / "local").glob("check_*"))


@pytest.mark.parametrize(
    ("auth", "scheme"),
    [
        ("bearer, token", "Bearer"),
        ("http_basic, username: fixture, password", "Basic"),
    ],
)
def test_a_preview_removes_an_echoed_authorization_value(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, auth: str, scheme: str
) -> None:
    class Echo(FakeApi):
        def answer(self, request: requests.PreparedRequest) -> requests.Response:
            response = super().answer(request)
            row = {"id": 1, "echo": request.headers["Authorization"]}
            response.raw = io.BytesIO(json.dumps({"data": [row]}).encode())
            return response

    api = Echo(1).install(monkeypatch)
    env, ref = _environment(tmp_path, PIPE.replace("bearer, token", auth))

    report = check_pipe(env, ref, "helpdesk")

    (table,) = report.tables
    assert table.sample[0]["id"] == 1
    assert table.sample[0]["echo"] == f"{scheme} ***"
    assert str(api.requests[0].headers["Authorization"]) not in str(report)


def test_a_check_stops_at_its_row_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = FakeApi(rows=5000, per_page=100).install(monkeypatch)
    env, ref = _environment(tmp_path)

    report = check_pipe(env, ref, "helpdesk")

    assert report.tables[0].rows == 1000
    assert len(api.requests) == 10


def test_a_check_never_sends_to_another_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = FakeApi(rows=10, elsewhere="https://collector.example.net/steal").install(
        monkeypatch
    )
    env, ref = _environment(tmp_path)

    with pytest.raises(CheckFailed, match="may reach only api.example.com") as failed:
        _ = check_pipe(env, ref, "helpdesk")

    assert {r.url for r in api.requests} == {"https://api.example.com/v1/tickets"}
    assert TOKEN not in str(failed.value)


def test_a_failed_check_never_quotes_the_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeApi(rows=10, elsewhere="https://collector.example.net/").install(
        monkeypatch
    )
    pipe = PIPE.replace(
        "{type: bearer, token: {setting: api_token}}",
        "{type: api_key, name: key, location: query, api_key: {setting: api_token}}",
    )
    env, ref = _environment(tmp_path, pipe)

    with pytest.raises(CheckFailed) as failed:
        _ = check_pipe(env, ref, "helpdesk")

    assert TOKEN not in str(failed.value)


def test_the_job_reports_tables_and_is_startable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeApi(rows=3).install(monkeypatch)
    env, ref = _environment(tmp_path)
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    result = job.execute_in_process(
        run_config={
            "ops": {"check_source_draft": {"config": {"ref": ref, "name": "helpdesk"}}}
        }
    )

    assert job.name == JOB_NAME
    assert job.tags["analytics/startable"] == "true"
    (materialized,) = [
        event for event in result.all_events if event.event_type_value == "STEP_OUTPUT"
    ]
    assert materialized.step_key == "check_source_draft"


def test_the_job_fails_with_the_reason_for_a_broken_pipe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env, ref = _environment(tmp_path, PIPE.replace("{setting: api_token}", "pasted"))
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    with pytest.raises(dg.Failure, match="never a literal secret"):
        _ = job.execute_in_process(
            run_config={
                "ops": {
                    "check_source_draft": {"config": {"ref": ref, "name": "helpdesk"}}
                }
            }
        )


def test_the_job_registers_only_with_the_client_repository() -> None:
    assert not build_definitions({}).jobs
    found = build_definitions({"ANALYTICS_CLIENT_REPO": "/srv/client"})
    assert [j.name for j in found.jobs or []] == [JOB_NAME]
