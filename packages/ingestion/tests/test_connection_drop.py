"""Dropping one named connection of a source (ADR 0067): its raw dataset,
state and coverage go, and a source whose staging every connection shares
keeps that staging until its last connection goes."""

from dataclasses import dataclass, field, replace
from pathlib import Path

import dagster as dg
import dlt
import duckdb
import pytest

from analytics_ingestion import source_data
from analytics_ingestion.defs.source_drop import job, wipe
from analytics_ingestion.kit.coverage import publish
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.writes import open_writes
from analytics_ingestion.source_data import Owned, drop_source, owned, pipe_owned
from tests.dagster_runs import report
from tests.source_environment import write_environment
from tests.test_kit_coverage import NOON

pytestmark = pytest.mark.usefixtures("release_contract", "staging_owners")

VERACORE_B = "sources:\n  veracore:\n    b:\n      history_start: 2026-01-01\n"


def _environment(
    root: Path, monkeypatch: pytest.MonkeyPatch, body: str = ""
) -> dict[str, str]:
    env = write_environment(monkeypatch, root, body)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return env


def _loaded(env: dict[str, str], source: str, name: str) -> Path:
    """Load a row into ``raw_<name>`` and publish coverage of connection
    ``<source>.<name>``, as its load would; the connection's state folder."""
    where = target(env, f"{source}_{name}")
    pipeline = where.pipeline(where.source, f"raw_{source}_{name}")
    _ = open_writes(pipeline).run(dlt.resource([{"id": 1}], name="rows"))
    publish(pipeline, f"{source}.{name}", NOON)
    return where.root


def _drop(source: str) -> dict[str, object]:
    settings = {"ops": {"drop_source": {"config": {"source": source}}}}
    return report(job.execute_in_process(run_config=settings))


def test_a_veracore_connection_drops_alone_while_another_is_listed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch, VERACORE_B)
    dropped = _loaded(env, "veracore", "a")
    kept = _loaded(env, "veracore", "b")

    what = owned(env, "veracore.a")
    assert what is not None
    assert (what.target, what.datasets, what.staging) == (
        "veracore_a",
        ("raw_veracore_a",),
        None,
    )
    assert (what.resource, what.assets) == ("veracore-a", ("raw", "veracore", "a"))
    assert _drop("veracore.a") == {
        "source": "veracore.a",
        "datasets": ["raw_veracore_a"],
        "staging": [],
        "coverage": 1,
        "state": True,
        "assets": [],
    }
    assert not dropped.exists()
    assert (kept / "veracore_b.duckdb").is_file()


def test_local_shared_staging_goes_only_with_the_last_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch, VERACORE_B)
    warehouse = env["DUCKDB_PATH"]
    with duckdb.connect(warehouse) as db:
        _ = db.execute("create schema local_staging")
        for name in (
            "stg_veracore__canceled_orders",  # Published toolkit model.
            "stg_veracore__wholesale",  # Client model with the same prefix.
            "stg_klaviyo__events",
        ):
            _ = db.execute(f"create view local_staging.{name} as select 1 as id")

        _ = db.execute(
            "comment on view local_staging.stg_veracore__canceled_orders is "
            "'model.analytics_toolkit.stg_veracore__canceled_orders'"
        )

    assert _drop("veracore.a")["staging"] == []
    with duckdb.connect(warehouse) as db:
        assert db.execute(
            "select * from local_staging.stg_veracore__canceled_orders"
        ).fetchall() == [(1,)]

    _ = _environment(tmp_path, monkeypatch)
    assert _drop("veracore.b")["staging"] == ["stg_veracore__canceled_orders"]
    with duckdb.connect(warehouse) as db:
        assert db.execute(
            "select table_name from information_schema.tables "
            "where table_schema = 'local_staging' order by table_name"
        ).fetchall() == [("stg_klaviyo__events",), ("stg_veracore__wholesale",)]
        assert db.execute(
            "select * from local_staging.stg_klaviyo__events"
        ).fetchall() == [(1,)]
    assert _drop("veracore.b")["staging"] == []


def test_the_last_veracore_connection_takes_the_shared_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch)

    what = owned(env, "veracore.a")

    assert what is not None
    assert what.staging == "veracore"
    assert _warehouse_drop(env, what, monkeypatch, tmp_path) == [
        ("development_staging", "veracore")
    ]


def test_a_google_sheets_connection_drops_like_a_bigquery_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch)
    root = _loaded(env, "google_sheets", "c")

    what = owned(env, "google_sheets.c")
    assert what is not None
    assert (what.target, what.datasets, what.staging) == (
        "google_sheets_c",
        ("raw_google_sheets_c",),
        None,
    )
    said = _drop("google_sheets.c")
    assert (said["datasets"], said["coverage"], said["state"]) == (
        ["raw_google_sheets_c"],
        1,
        True,
    )
    assert not root.exists()


def test_a_connection_named_like_a_source_still_drops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _environment(tmp_path, monkeypatch)

    what = owned(env, "bigquery.klaviyo")

    assert what is not None
    assert (what.target, what.datasets, what.staging) == (
        "bigquery_klaviyo",
        ("raw_bigquery_klaviyo",),
        None,
    )


@dataclass
class _Warehouse:
    """A remote target whose drops are only recorded."""

    root: Path
    environment: str = "development"
    warehouse: str = "snowflake"
    staging: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])

    def destination(self) -> str:
        return "warehouse"

    def existing(self) -> str:
        return self.destination()


def _warehouse_drop(
    env: dict[str, str],
    what: Owned,
    monkeypatch: pytest.MonkeyPatch,
    root: Path,
) -> list[tuple[str, str]]:
    """The staging ``drop_source`` drops for ``what`` on a remote target."""
    where = _Warehouse(root / "state" / what.target)

    def staging(_destination: object, schema: str, name: str) -> list[str]:
        where.staging.append((schema, name))
        return []

    def remote(*_: object) -> _Warehouse:
        return where

    def nothing(*_: object) -> int:
        return 0

    monkeypatch.setattr(source_data, "target", remote)
    monkeypatch.setattr(source_data, "drop_dataset", nothing)
    monkeypatch.setattr(source_data, "drop_coverage", nothing)
    monkeypatch.setattr(source_data, "drop_staging", staging)
    _ = drop_source(env, what)
    return where.staging


def test_a_pipe_wipe_leaves_a_connection_under_its_name() -> None:
    """A pipe named like a source shares the raw/<name> prefix of the
    source's connections, so a pipe wipes only its own asset."""
    pipe = ["raw", "extensiv", "pipe_extensiv_raw"]
    east = [*pipe, "orders"]  # A connection named like the pipe's asset.
    with dg.instance_for_test() as instance:
        for key in (pipe, east):
            instance.report_runless_asset_event(dg.AssetMaterialization(key))

        assert wipe(instance, pipe_owned("extensiv")) == ["/".join(pipe)]
        assert instance.get_asset_keys() == [dg.AssetKey(east)]


def test_a_connection_wipe_leaves_a_pipe_asset_named_like_it() -> None:
    pipe = ["raw", "extensiv", "pipe_extensiv_raw"]
    east = [*pipe, "orders"]
    named = replace(pipe_owned("extensiv"), assets=tuple(pipe), pipe=False)
    with dg.instance_for_test() as instance:
        for key in (pipe, east):
            instance.report_runless_asset_event(dg.AssetMaterialization(key))

        assert wipe(instance, named) == ["/".join(east)]
        assert instance.get_asset_keys() == [dg.AssetKey(pipe)]
