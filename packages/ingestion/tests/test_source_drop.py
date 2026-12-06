import dataclasses
import json
import os
from collections.abc import Callable, Mapping, Sequence
from datetime import timedelta
from pathlib import Path

import dagster as dg
import dlt
import duckdb
import pytest
from analytics_client_config import SOURCE_NAMES, renames_for_source
from analytics_client_config import load as load_config
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE
from dlt.pipeline.pipeline import Pipeline
from dulwich import porcelain

from analytics_ingestion.defs import source_check, staging_ownership
from analytics_ingestion.defs.source_drop import JOB_NAME, METADATA, job, wipe
from analytics_ingestion.defs.staging_ownership import Claim
from analytics_ingestion.kit.coverage import publish
from analytics_ingestion.kit.dagster import DATASET
from analytics_ingestion.kit.drop import DropFailed, drop_coverage, drop_staging
from analytics_ingestion.kit.migrations import MigrationConflictError
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.writes import open_writes
from analytics_ingestion.source_data import migrate_source, owned
from tests.dagster_runs import report
from tests.pipe_fakes import PIPE, client_repo, commit
from tests.source_environment import SOURCES, write_environment
from tests.test_contract import CONNECTIONS
from tests.test_kit_coverage import NOON, coverage, ducklake, loaded
from tests.test_kit_coverage import duckdb as duckdb_pipeline
from tests.test_source_contract import load

pytestmark = pytest.mark.usefixtures("release_contract", "staging_owners")

KLAVIYO = "sources:\n  klaviyo:\n    history_start: 2026-01-01\n"


def _settings(source: str) -> dict[str, object]:
    return {"ops": {"drop_source": {"config": {"source": source}}}}


def _environment(
    root: Path, monkeypatch: pytest.MonkeyPatch, body: str = ""
) -> dict[str, str]:
    env = write_environment(monkeypatch, root, body)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return env


def _loaded(env: Mapping[str, str], name: str, *datasets: str) -> Path:
    """Load a row into each dataset of target ``name``, as its source's load
    would, publish coverage of ``name``, and return the target's folder."""
    where = target(env, name)
    for dataset in datasets:
        pipeline = where.pipeline(where.source, dataset)
        _ = open_writes(pipeline).run(dlt.resource([{"id": 1}], name="rows"))
        publish(pipeline, name, NOON)
    return where.root


def _materialized(instance: dg.DagsterInstance, *keys: str) -> None:
    for key in keys:
        instance.report_runless_asset_event(
            dg.AssetMaterialization(dg.AssetKey(key.split("/")))
        )


def test_a_drop_deletes_the_source_and_forgets_its_assets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch)
    root = _loaded(env, "klaviyo", "raw_klaviyo")
    kept = _loaded(env, "fairing", "raw_fairing")
    with dg.instance_for_test() as instance:
        _materialized(instance, "raw/klaviyo/events", "raw/fairing/responses")

        result = job.execute_in_process(
            run_config=_settings("klaviyo"), instance=instance
        )

        assert report(result) == {
            "source": "klaviyo",
            "datasets": ["raw_klaviyo"],
            "staging": [],
            "coverage": 1,
            "state": True,
            "assets": ["raw/klaviyo/events"],
        }
        assert instance.get_asset_keys() == [
            dg.AssetKey(["raw", "fairing", "responses"])
        ]
    assert not root.exists()
    assert (kept / "fairing.duckdb").is_file()


def test_a_drop_clears_a_source_loaded_under_both_raw_schema_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A client that loaded on a release that renamed the schema without a
    # migration has both, and raw_upgrade refuses it. The drop is the way out.
    env = _environment(tmp_path, monkeypatch)
    root = _loaded(env, "shopify_orders", "shopify_orders_raw", "raw_shopify_orders")
    with pytest.raises(MigrationConflictError):
        _ = migrate_source(env, "shopify_orders")
    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            run_config=_settings("shopify_orders"), instance=instance
        )

    assert report(result)["datasets"] == ["raw_shopify_orders"]
    # The local target is one file, so both copies went with it.
    assert not root.exists()
    assert migrate_source(env, "shopify_orders") == []


def test_a_wipe_leaves_a_source_whose_name_differs_at_an_underscore(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    what = owned(_environment(tmp_path, monkeypatch), "klaviyo")
    assert what is not None
    what = dataclasses.replace(what, assets=("raw", "meta_ads"))
    with dg.instance_for_test() as instance:
        _materialized(instance, "raw/meta_ads/insights", "raw/metaxads/insights")

        assert wipe(instance, what) == ["raw/meta_ads/insights"]
        assert instance.get_asset_keys() == [
            dg.AssetKey(["raw", "metaxads", "insights"])
        ]


def test_an_exact_client_alias_refuses_before_any_data_is_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, staging_owners: list[Claim]
) -> None:
    env = _environment(tmp_path, monkeypatch)
    root = _loaded(env, "klaviyo", "raw_klaviyo")
    with duckdb.connect(env["DUCKDB_PATH"]) as db:
        _ = db.execute("create schema local_staging")
        _ = db.execute(
            "create table local_staging.stg_klaviyo__events as select 42 as id"
        )

    staging_owners.append(
        Claim(
            database="warehouse",
            alias="stg_klaviyo__events",
            unique_id="model.client.my_events",
        )
    )
    with dg.instance_for_test() as instance:
        _materialized(instance, "raw/klaviyo/events")
        result = job.execute_in_process(
            run_config=_settings("klaviyo"), instance=instance, raise_on_error=False
        )
        failure = result.failure_data_for_node("drop_source")
        assert failure and failure.user_failure_data
        assert "my_events" in str(failure.user_failure_data.description)
        assert instance.get_asset_keys() == [dg.AssetKey(["raw", "klaviyo", "events"])]
    with duckdb.connect(env["DUCKDB_PATH"], read_only=True) as db:
        assert db.execute(
            "select * from local_staging.stg_klaviyo__events"
        ).fetchall() == [(42,)]
    assert root.is_dir()
    with duckdb.connect(str(root / "klaviyo.duckdb"), read_only=True) as raw:
        assert raw.execute("select id from raw_klaviyo.rows").fetchall() == [(1,)]
        assert raw.execute(
            "select source from pipelines.coverage_records"
        ).fetchall() == [("klaviyo",)]

    # HEAD relinquishing the alias doesn't transfer the old build's table.
    staging_owners.clear()
    result = job.execute_in_process(
        run_config=_settings("klaviyo"), raise_on_error=False
    )
    failure = result.failure_data_for_node("drop_source")
    assert failure and failure.user_failure_data
    assert "Cannot verify toolkit ownership" in str(
        failure.user_failure_data.description
    )
    assert root.is_dir()
    with duckdb.connect(env["DUCKDB_PATH"]) as db:
        assert db.execute(
            "select id from local_staging.stg_klaviyo__events"
        ).fetchall() == [(42,)]
        _ = db.execute("drop table local_staging.stg_klaviyo__events")
        _ = db.execute("create view local_staging.stg_klaviyo__events as select 1")
        _ = db.execute(
            "comment on view local_staging.stg_klaviyo__events is "
            "'model.analytics_toolkit.stg_klaviyo__events'"
        )
    assert report(job.execute_in_process(run_config=_settings("klaviyo")))[
        "staging"
    ] == ["stg_klaviyo__events"]
    assert not root.exists()


def test_a_commit_during_the_project_check_refuses_the_drop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch)
    repo = client_repo(tmp_path)
    _ = commit(repo, {"transform/model.sql": "select 1"})
    monkeypatch.setenv("ANALYTICS_CLIENT_REPO", str(repo))
    root = _loaded(env, "klaviyo", "raw_klaviyo")
    revision, settings = staging_ownership.project_state(os.environ)

    def changed(_: object) -> staging_ownership.Ownership:
        _ = commit(repo, {"transform/model.sql": "select 2"})
        return staging_ownership.Ownership(
            commit=revision,
            settings=settings,
            catalog="warehouse",
            staging_schema="local_staging",
            models=[],
        )

    monkeypatch.setattr(staging_ownership, "fresh_ownership", changed)
    with pytest.raises(dg.Failure, match="changed during the check; retry"):
        _ = job.execute_in_process(run_config=_settings("klaviyo"))
    assert (root / "klaviyo.duckdb").is_file()


def test_a_second_drop_finds_nothing_and_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch)
    _ = _loaded(env, "klaviyo", "raw_klaviyo")
    _ = job.execute_in_process(run_config=_settings("klaviyo"))

    again = job.execute_in_process(run_config=_settings("klaviyo"))

    said = report(again)
    assert set(said) == set(METADATA)
    assert said["datasets"] == []
    assert said["coverage"] == 0
    assert said["state"] is False
    assert not target(env, "klaviyo").duckdb_path.exists()
    assert not Path(env["DUCKDB_PATH"]).exists()


def _published_then_removed(root: Path, folder: str = "pipes") -> Path:
    """A client repository whose latest commit removed pipe helpdesk."""
    repo = client_repo(root)
    _ = commit(repo, {f"{folder}/helpdesk.yaml": PIPE})
    porcelain.remove(str(repo), paths=[str(repo / folder / "helpdesk.yaml")])
    _ = porcelain.commit(
        str(repo), message=b"unpublish", author=b"Test <t@example.com>", sign=False
    )
    return repo


def test_config_and_drop_recognize_the_same_removed_pipe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _published_then_removed(tmp_path, "custom/pipes")
    body = "sources:\n  veracore:\n    helpdesk:\n      history_start: 2026-01-01\n"
    env = {
        **_environment(tmp_path, monkeypatch, body),
        "ANALYTICS_CLIENT_REPO": str(repo),
        "ANALYTICS_CLIENT_PIPES_FOLDER": "custom/pipes",
    }
    config = load_config(env)
    assert renames_for_source("veracore.helpdesk", config) == ()
    assert config.was_published_pipe("helpdesk")
    assert owned(env, "helpdesk") is not None
    assert not config.was_published_pipe("never_published")
    assert owned(env, "never_published") is None


def test_a_pipe_removed_from_the_repository_is_still_dropped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ANALYTICS_CLIENT_REPO", str(_published_then_removed(tmp_path)))
    env = _environment(tmp_path, monkeypatch)
    root = _loaded(env, "helpdesk", "raw_helpdesk", "check_helpdesk")

    result = job.execute_in_process(run_config=_settings("helpdesk"))

    said = report(result)
    assert said["datasets"] == ["raw_helpdesk", "check_helpdesk"]
    assert said["state"] is True
    assert not root.exists()


@pytest.mark.parametrize(
    ("source", "reason"),
    [
        ("nope", "no source the toolkit knows"),
        ("orders", "no source the toolkit knows"),
        ("bigquery", "no source the toolkit knows"),
        ("snowflake", "no source the toolkit knows"),
        ("raw_klaviyo; drop", "is not a source name"),
        ("Klaviyo", "is not a source name"),
    ],
)
def test_a_drop_refuses_a_name_the_toolkit_never_knew(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str, reason: str
) -> None:
    monkeypatch.setenv("ANALYTICS_CLIENT_REPO", str(_published_then_removed(tmp_path)))
    _ = _environment(tmp_path, monkeypatch)

    with pytest.raises(dg.Failure, match=reason):
        _ = job.execute_in_process(run_config=_settings(source))


def test_a_drop_refuses_a_source_client_yaml_turns_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch, KLAVIYO)
    root = _loaded(env, "klaviyo", "raw_klaviyo")

    result = job.execute_in_process(
        run_config=_settings("klaviyo"), raise_on_error=False
    )

    failure = result.failure_data_for_node("drop_source")
    assert failure is not None and failure.user_failure_data is not None
    assert failure.user_failure_data.description == (
        "client.yaml turns klaviyo on; turn it off, then drop it."
    )
    assert root.is_dir()


@pytest.mark.parametrize("source", CONNECTIONS)
def test_a_drop_refuses_a_pipe_whose_place_an_enabled_source_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    name = CONNECTIONS[source]
    pipe_name = f"{source}_{name}"
    repo = client_repo(tmp_path)
    _ = commit(repo, {f"pipes/{pipe_name}.yaml": PIPE})
    monkeypatch.setenv("ANALYTICS_CLIENT_REPO", str(repo))
    body = "sources: " + json.dumps({source: SOURCES[source]}) + "\n"
    _ = _environment(tmp_path, monkeypatch, body)

    with pytest.raises(dg.Failure, match=rf"{source}\.{name}, which client.yaml"):
        _ = job.execute_in_process(run_config=_settings(pipe_name))


def _running(instance: dg.DagsterInstance, run: dg.DagsterRun) -> None:
    _ = instance.add_run(run.with_status(dg.DagsterRunStatus.STARTED))


def test_a_drop_waits_for_a_run_of_the_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch)
    root = _loaded(env, "klaviyo", "raw_klaviyo")
    with dg.instance_for_test() as instance:
        for run_id, resource in (("other", "fairing"), ("same", "klaviyo")):
            tags = {EXCLUSIVE_RESOURCE: resource}
            _running(instance, dg.DagsterRun("klaviyo_load", run_id, tags=tags))

        with pytest.raises(dg.Failure, match=r"run of klaviyo .*run same"):
            _ = job.execute_in_process(
                run_config=_settings("klaviyo"), instance=instance
            )

    assert root.is_dir()


def test_a_pipe_drop_waits_for_a_check_of_the_pipe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ANALYTICS_CLIENT_REPO", str(_published_then_removed(tmp_path)))
    _ = _environment(tmp_path, monkeypatch)
    config = {"ops": {"check_source_draft": {"config": {"name": "helpdesk"}}}}
    with dg.instance_for_test() as instance:
        run = dg.DagsterRun(source_check.JOB_NAME, "check", run_config=config)
        _running(instance, run)

        with pytest.raises(dg.Failure, match=r"run of helpdesk .*run check"):
            _ = job.execute_in_process(
                run_config=_settings("helpdesk"), instance=instance
            )


def test_the_job_is_startable_work_that_never_retries() -> None:
    assert job.name == JOB_NAME
    assert STARTABLE.items() <= job.tags.items()
    assert WORK_LANE.items() <= job.tags.items()
    assert job.tags["dagster/max_retries"] == "0"
    assert job.tags[EXCLUSIVE_RESOURCE] == "dbt_project"


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_dropped_coverage_goes_back_to_unknown_until_a_new_load(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = loaded(warehouse(tmp_path))
    publish(pipeline, "klaviyo", NOON)
    publish(pipeline, "klaviyo", NOON + timedelta(days=1))
    publish(pipeline, "fairing", NOON)

    assert drop_coverage(pipeline.destination, "klaviyo") == 2
    assert coverage(pipeline) == {"fairing": NOON}
    assert drop_coverage(pipeline.destination, "klaviyo") == 0

    publish(pipeline, "klaviyo", NOON - timedelta(days=3))
    assert coverage(pipeline)["klaviyo"] == NOON - timedelta(days=3)


def test_no_coverage_yet_is_nothing_to_drop(tmp_path: Path) -> None:
    pipeline = loaded(duckdb_pipeline(tmp_path))

    assert drop_coverage(pipeline.destination, "klaviyo") == 0


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_only_the_source_s_own_staging_models_are_dropped(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = loaded(warehouse(tmp_path))
    names = ("stg_klaviyo__events", "stg_klaviyo__a__b", "stg_klaviyo_flows__x")
    with pipeline.sql_client() as client:
        _ = client.execute_sql("create schema development_staging")
        for name in names:
            _ = client.execute_sql(
                f"create view development_staging.{name} as select 1 as id"
            )
        _ = client.execute_sql(
            "comment on view development_staging.stg_klaviyo__events is "
            "'model.analytics_toolkit.stg_klaviyo__events'"
        )
        _ = client.execute_sql(
            "create view development_staging.stg_klaviyo__profiles as select 1"
        )

    with pytest.raises(DropFailed, match="Cannot verify toolkit ownership.*profiles"):
        drop_staging(pipeline.destination, "development_staging", "klaviyo")

    with pipeline.sql_client() as client:
        _ = client.execute_sql(
            "comment on view development_staging.stg_klaviyo__profiles is "
            "'model.analytics_toolkit.stg_klaviyo__profiles'"
        )

    dropped = drop_staging(pipeline.destination, "development_staging", "klaviyo")

    assert dropped == ["stg_klaviyo__events", "stg_klaviyo__profiles"]
    with pipeline.sql_client() as client:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(
            "select table_name from information_schema.tables "
            "where table_schema = 'development_staging' order by 1"
        )
    assert [str(name) for (name,) in rows or []] == [
        "stg_klaviyo__a__b",
        "stg_klaviyo_flows__x",
    ]
    assert drop_staging(pipeline.destination, "development_staging", "klaviyo") == []


def test_what_a_source_owns_is_what_its_loads_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """source_drop works out a source's dataset, resource and assets without
    its jobs; they must be what the jobs say while the source is on."""
    loaded_defs = load(monkeypatch, tmp_path)
    env = dict(os.environ)
    connections = [f"{source}.{name}" for source, name in CONNECTIONS.items()]
    sources = [*SOURCE_NAMES, *connections]
    owns = [what for name in sources if (what := owned(env, name)) is not None]

    by_resource = {what.resource: what for what in owns}
    loads = [dict(j.tags or {}) for j in loaded_defs.jobs or []]
    loads = [tags for tags in loads if DATASET in tags]
    assert len(loads) > 20
    for tags in loads:
        assert tags[DATASET] in by_resource[tags[EXCLUSIVE_RESOURCE]].datasets
    for asset in loaded_defs.assets or []:
        assert isinstance(asset, dg.AssetsDefinition)
        for key in asset.keys:
            if key.path[0] == "raw":
                prefixes = {what.assets for what in owns}
                assert any(tuple(key.path[: len(p)]) == p for p in prefixes), key
