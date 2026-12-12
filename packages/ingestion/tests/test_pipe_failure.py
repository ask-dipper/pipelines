"""A pipe's failed run says why: the step, the resource, and what the API
answered, as the failure's message and metadata, never with a secret."""

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.client_pipes.check import CheckFailed, check_pipe
from analytics_ingestion.client_pipes.load import LoadFailed, load_pipe
from analytics_ingestion.defs.source_check import job
from tests.pipe_fakes import PIPE, TOKEN, BrokenApi, FakeApi, client_repo, commit
from tests.source_environment import write_settings

BODY = '{"code": 500,\n "type": "unknown", "message": "something bad happened"}'
KEY_IN_QUERY = PIPE.replace(
    "{type: bearer, token: {setting: api_token}}",
    "{type: api_key, name: key, location: query, api_key: {setting: api_token}}",
)


def _environment(root: Path, pipe: str = PIPE) -> tuple[dict[str, str], str]:
    repo = client_repo(root)
    ref = commit(repo, {"pipes/helpdesk.yaml": pipe})
    env = write_settings(root, {"helpdesk": {"api_token": TOKEN}})
    return {**env, "ANALYTICS_CLIENT_REPO": str(repo)}, ref


@pytest.fixture(autouse=True)
def _one_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    # dlt asks a failing API again, waiting longer each time.
    monkeypatch.setenv("RUNTIME__REQUEST_MAX_ATTEMPTS", "1")


def test_a_failed_load_says_what_the_api_answered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = BrokenApi(500, BODY).install(monkeypatch)
    env, _ref = _environment(tmp_path)

    with pytest.raises(LoadFailed) as failed:
        _ = load_pipe(env, "helpdesk")

    assert str(failed.value) == (
        "The extract step failed on resource tickets. "
        "GET https://api.example.com/v1/tickets answered HTTP 500 Internal "
        'Server Error. The response said: {"code": 500, "type": "unknown", '
        '"message": "something bad happened"}'
    )
    metadata = failed.value.reason.metadata()
    assert metadata["step"] == "extract"
    assert metadata["resource"] == "tickets"
    assert metadata["status"] == 500
    assert metadata["url"] == "https://api.example.com/v1/tickets"
    assert "something bad happened" in str(metadata["response"])
    assert "500 Server Error" in str(metadata["error"])


def test_a_failed_check_never_quotes_the_key_an_api_echoes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = BrokenApi(403, f"key {TOKEN} is not allowed " + "x" * 2000).install(monkeypatch)
    env, ref = _environment(tmp_path, KEY_IN_QUERY)

    with pytest.raises(CheckFailed) as failed:
        _ = check_pipe(env, ref, "helpdesk")

    reason = failed.value.reason
    assert reason.status == 403
    assert reason.url == "https://api.example.com/v1/tickets?key=***"
    assert reason.response is not None
    assert reason.response.startswith("key *** is not allowed")
    assert len(reason.response) <= 501
    assert TOKEN not in str(failed.value)
    assert TOKEN not in str(reason.metadata())


def test_secrets_are_removed_before_cutting_the_address_and_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = BrokenApi(403, "x" * 489 + TOKEN).install(monkeypatch)
    prefix = "https://api.example.com/v1/"
    path = "a" * (289 - len(prefix + "?key="))
    pipe = KEY_IN_QUERY.replace("path: tickets", f"path: {path}")
    env, ref = _environment(tmp_path, pipe)

    with pytest.raises(CheckFailed) as failed:
        _ = check_pipe(env, ref, "helpdesk")

    reason = failed.value.reason
    assert reason.url == f"{prefix}{path}?key=***"
    assert reason.response == "x" * 489 + "***"
    assert TOKEN[:8] not in reason.message
    assert TOKEN[:8] not in str(reason.metadata())


def test_a_request_that_never_left_says_why(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeApi(rows=10, elsewhere="https://collector.example.net/steal").install(
        monkeypatch
    )
    env, _ref = _environment(tmp_path)

    with pytest.raises(LoadFailed, match="may reach only api.example.com") as failed:
        _ = load_pipe(env, "helpdesk")

    metadata = failed.value.reason.metadata()
    assert metadata["step"] == "extract"
    assert "status" not in metadata
    assert "response" not in metadata


def test_the_job_reports_the_failure_as_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = BrokenApi(500, BODY).install(monkeypatch)
    env, ref = _environment(tmp_path)
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    result = job.execute_in_process(
        run_config={
            "ops": {"check_source_draft": {"config": {"ref": ref, "name": "helpdesk"}}}
        },
        raise_on_error=False,
    )

    (failure,) = result.filter_events(
        lambda event: event.event_type == dg.DagsterEventType.STEP_FAILURE
    )
    data = failure.step_failure_data.user_failure_data
    assert data is not None
    assert data.description is not None
    assert "answered HTTP 500" in data.description
    assert data.metadata["status"].value == 500
    assert data.metadata["resource"].value == "tickets"
