"""A client's published pipes load on their own (ADR 0050): each pipe that
client.yaml lists gets a job and, with a cadence, a schedule, and a run loads
the pipe as the client repository's latest commit holds it."""

from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config.pipe_repository import PipeFileError
from analytics_client_config.run_tags import (
    CADENCE_SETTING,
    CADENCES_ALLOWED,
    JOB_ROLE,
    STARTABLE,
    TIME_SETTING,
)
from dulwich import porcelain

from analytics_ingestion.client_pipes.load import LoadFailed, load_pipe
from analytics_ingestion.client_pipes.pipe import parse_pipe
from analytics_ingestion.client_pipes.source import pipe_source
from analytics_ingestion.defs.client_pipes import build_definitions
from analytics_ingestion.kit.runtime import target
from tests.client_files import client
from tests.duckdb_reads import raw_count
from tests.pipe_fakes import PIPE, TOKEN, FakeApi, client_repo, commit
from tests.source_environment import write_settings

LISTED = "pipes:\n  helpdesk:\n    schedule: {refresh: daily}\n  wiki:\n"
MERGED = PIPE.replace(
    "{primary_key: id}", "{primary_key: id, write_disposition: merge}"
)


def _environment(root: Path, pipe: str = PIPE) -> tuple[dict[str, str], Path]:
    repo = client_repo(root)
    _ = commit(repo, {"pipes/helpdesk.yaml": pipe})
    env = write_settings(root, {"helpdesk": {"api_token": TOKEN}})
    return {**env, "ANALYTICS_CLIENT_REPO": str(repo)}, repo


def _database(root: Path) -> Path:
    return root / "state" / "helpdesk" / "local" / "helpdesk.duckdb"


def test_a_load_reads_the_published_pipe_into_its_raw_dataset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = FakeApi(rows=250).install(monkeypatch)
    env, repo = _environment(tmp_path)

    metadata = load_pipe(env, "helpdesk")

    assert metadata == {
        "commit": porcelain.rev_parse(str(repo), "HEAD").decode(),
        "dataset": "raw_helpdesk",
        "hosts": ["api.example.com"],
        "tables": ["tickets"],
        "rows": 250,
    }
    assert raw_count(_database(tmp_path), "raw_helpdesk.tickets") == 250
    assert {r.headers["Authorization"] for r in api.requests} == {f"Bearer {TOKEN}"}


def test_a_load_keeps_its_rows_and_state_from_run_to_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeApi(rows=250).install(monkeypatch)
    env, _repo = _environment(tmp_path, MERGED)

    _ = load_pipe(env, "helpdesk")
    _ = FakeApi(rows=300).install(monkeypatch)
    _ = load_pipe(env, "helpdesk")

    assert raw_count(_database(tmp_path), "raw_helpdesk.tickets") == 300
    state = [p for p in (tmp_path / "state/helpdesk/local").iterdir() if p.is_dir()]
    assert len(state) == 1


INCREMENTAL = PIPE.replace(
    "data_selector: data",
    "data_selector: data, incremental: {cursor_path: id, initial_value: 0}",
)
UNKEYED = INCREMENTAL.replace("resource_defaults: {primary_key: id}", "")


def _before_json_change(env: dict[str, str], text: str) -> None:
    pipe = parse_pipe("helpdesk", text)
    where = target(env, pipe.name)
    dataset = "raw_helpdesk"
    pipeline = where.pipeline(where.pipeline_name(dataset, "api.example.com"), dataset)
    _ = pipeline.run(pipe_source(pipe, {"api_token": TOKEN}))


def test_an_old_row_hash_needs_a_safe_first_load_after_changing_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeApi(rows=3).install(monkeypatch)
    env, repo = _environment(tmp_path, UNKEYED)
    # Seed a persisted cursor with row hashes, as a load before the new reader did.
    _before_json_change(env, UNKEYED)

    _ = FakeApi(rows=4).install(monkeypatch)
    with pytest.raises(LoadFailed, match="primary key"):
        _ = load_pipe(env, "helpdesk")
    assert raw_count(_database(tmp_path), "raw_helpdesk.tickets") == 3

    # Starting to hash just the key while still appending cannot match the old row hash.
    _ = commit(repo, {"pipes/helpdesk.yaml": INCREMENTAL})
    with pytest.raises(LoadFailed, match="primary key"):
        _ = load_pipe(env, "helpdesk")
    assert raw_count(_database(tmp_path), "raw_helpdesk.tickets") == 3

    fixed = INCREMENTAL.replace(
        "primary_key: id", "primary_key: id, write_disposition: merge"
    )
    _ = commit(repo, {"pipes/helpdesk.yaml": fixed})
    _ = load_pipe(env, "helpdesk")
    assert raw_count(_database(tmp_path), "raw_helpdesk.tickets") == 4


def test_an_unchanged_integer_key_resumes_the_old_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeApi(rows=3).install(monkeypatch)
    env, _repo = _environment(tmp_path, INCREMENTAL)
    _before_json_change(env, INCREMENTAL)

    _ = FakeApi(rows=4).install(monkeypatch)
    _ = load_pipe(env, "helpdesk")
    assert raw_count(_database(tmp_path), "raw_helpdesk.tickets") == 4


def test_a_new_pipe_can_append_at_a_cursor_without_a_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeApi(rows=3).install(monkeypatch)
    env, _repo = _environment(tmp_path, UNKEYED)

    _ = load_pipe(env, "helpdesk")
    _ = FakeApi(rows=4).install(monkeypatch)
    _ = load_pipe(env, "helpdesk")

    assert raw_count(_database(tmp_path), "raw_helpdesk.tickets") == 4


def test_each_run_reads_the_version_published_then(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeApi(rows=3).install(monkeypatch)
    env, repo = _environment(tmp_path)
    _ = load_pipe(env, "helpdesk")

    added = (
        PIPE + "  - name: issues\n    endpoint: {path: issues, data_selector: data}\n"
    )
    published = commit(repo, {"pipes/helpdesk.yaml": added})
    metadata = load_pipe(env, "helpdesk")

    assert metadata["commit"] == published
    assert metadata["tables"] == ["issues", "tickets"]


def test_a_draft_on_another_branch_is_never_loaded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = FakeApi(rows=3).install(monkeypatch)
    repo = client_repo(tmp_path)
    _ = commit(repo, {"client.yaml": "version: 1\n"})
    porcelain.branch_create(str(repo), "dipper/source-check/helpdesk")
    porcelain.checkout(str(repo), "dipper/source-check/helpdesk")
    _ = commit(repo, {"pipes/helpdesk.yaml": PIPE})
    porcelain.checkout(str(repo), "master")
    env = {
        **write_settings(tmp_path, {"helpdesk": {"api_token": TOKEN}}),
        "ANALYTICS_CLIENT_REPO": str(repo),
    }

    with pytest.raises(PipeFileError, match="no pipes/helpdesk.yaml"):
        _ = load_pipe(env, "helpdesk")

    assert api.requests == []


def test_a_load_never_sends_to_another_host_or_quotes_the_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = FakeApi(rows=10, elsewhere="https://collector.example.net/steal").install(
        monkeypatch
    )
    env, _repo = _environment(tmp_path)

    with pytest.raises(LoadFailed, match="may reach only api.example.com") as failed:
        _ = load_pipe(env, "helpdesk")

    assert {r.url for r in api.requests} == {"https://api.example.com/v1/tickets"}
    assert TOKEN not in str(failed.value)


def test_a_pipe_that_signs_in_with_nothing_needs_no_settings_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = FakeApi(rows=3).install(monkeypatch)
    open_pipe = PIPE.replace(
        "  auth: {type: bearer, token: {setting: api_token}}\n", ""
    )
    env, _repo = _environment(tmp_path, open_pipe)
    (tmp_path / "secrets" / "helpdesk.json").unlink()

    assert load_pipe(env, "helpdesk")["rows"] == 3
    assert "Authorization" not in api.requests[0].headers


def _definitions(
    monkeypatch: pytest.MonkeyPatch, root: Path, body: str = LISTED
) -> dg.Definitions:
    config = client(monkeypatch, root, body, zone="America/Denver")
    return build_definitions(config, {"ANALYTICS_CLIENT_REPO": "/srv/client"})


def test_each_listed_pipe_gets_a_startable_job_that_never_overlaps_itself(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loaded = _definitions(monkeypatch, tmp_path)

    jobs = {job.name: job.tags or {} for job in loaded.jobs or []}
    assert set(jobs) == {"pipe_helpdesk_load", "pipe_wiki_load"}
    for tags in jobs.values():
        assert STARTABLE.items() <= tags.items()
        assert tags.get(JOB_ROLE) == "load"
    assert jobs["pipe_helpdesk_load"]["analytics/exclusive-resource"] == "pipe-helpdesk"
    assert jobs["pipe_wiki_load"]["analytics/exclusive-resource"] == "pipe-wiki"


def test_a_pipe_with_a_cadence_gets_a_stopped_schedule_tagged_with_its_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loaded = _definitions(monkeypatch, tmp_path)

    (schedule,) = loaded.schedules or []
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert schedule.name == "pipe_helpdesk_refresh_schedule"
    assert schedule.job_name == "pipe_helpdesk_load"
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    assert schedule.execution_timezone == "America/Denver"
    assert str(schedule.cron_schedule).endswith(" 6 * * *")
    assert (schedule.description or "").strip()
    assert schedule.tags == {
        "analytics/calendar": "{}",
        "analytics/schedule-role": "refresh",
        CADENCE_SETTING: "pipes.helpdesk.schedule.refresh",
        CADENCES_ALLOWED: "hourly daily weekly",
        TIME_SETTING: "pipes.helpdesk.schedule.at",
    }


def test_a_pipe_runs_at_the_time_of_day_client_yaml_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    timed = LISTED.replace("{refresh: daily}", "{refresh: daily, at: '00:30'}")
    loaded = _definitions(monkeypatch, tmp_path, timed)

    (schedule,) = loaded.schedules or []
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert schedule.cron_schedule == "30 0 * * *"


def test_no_pipes_register_nothing_and_listed_pipes_need_the_repository(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert not _definitions(monkeypatch, tmp_path, "").jobs
    config = client(monkeypatch, tmp_path, LISTED)

    with pytest.raises(ValueError, match="pipes, which need ANALYTICS_CLIENT_REPO"):
        _ = build_definitions(config, {})


def _job(
    monkeypatch: pytest.MonkeyPatch, root: Path, env: dict[str, str]
) -> dg.JobDefinition:
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    config = client(monkeypatch, root, LISTED)
    return build_definitions(config, env).resolve_job_def("pipe_helpdesk_load")


def test_the_job_loads_the_pipe_and_reports_what_came(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeApi(rows=3).install(monkeypatch)
    env, _repo = _environment(tmp_path)

    result = _job(monkeypatch, tmp_path, env).execute_in_process()

    (materialized,) = result.asset_materializations_for_node(
        "raw__helpdesk__pipe_helpdesk_raw"
    )
    assert materialized.asset_key == dg.AssetKey(
        ["raw", "helpdesk", "pipe_helpdesk_raw"]
    )
    assert materialized.metadata["rows"].value == 3
    assert materialized.metadata["dataset"].value == "raw_helpdesk"


def test_the_job_fails_with_the_reason_for_a_broken_pipe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env, _repo = _environment(tmp_path, PIPE.replace("{setting: api_token}", "pasted"))

    with pytest.raises(dg.Failure, match="never a literal secret"):
        _ = _job(monkeypatch, tmp_path, env).execute_in_process()
