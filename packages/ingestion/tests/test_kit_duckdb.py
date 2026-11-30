"""DuckDB settings that keep a large load inside the run container's memory."""

import os
from pathlib import Path
from typing import cast

import dlt
import pytest
from dlt.destinations.impl.duckdb.configuration import DuckDbCredentials
from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials

from analytics_ingestion.kit.runtime import cpus, target
from tests.test_kit import ducklake, secrets


@pytest.mark.parametrize(
    ("quota", "expected"),
    [("200000 100000\n", 2), ("50000 100000\n", 1), ("max 100000\n", None)],
)
def test_cpus_follow_the_container_quota(
    tmp_path: Path, quota: str, expected: int | None
) -> None:
    """DuckDB counts the host's CPUs, so a container limited to two would
    run ten threads, each holding its own buffers."""
    cpu_max = tmp_path / "cpu.max"
    _ = cpu_max.write_text(quota)
    assert cpus(cpu_max) == (expected or os.cpu_count())
    assert cpus(tmp_path / "missing") == os.cpu_count()


def test_duckdb_loads_spill_and_use_only_the_container_cpus(tmp_path: Path) -> None:
    """A large merge stays inside the run's memory: one thread per CPU, no
    insertion order to hold, and a temporary directory in the load's state."""
    local = target(secrets(tmp_path, "fixture", {}), "fixture")
    pipeline = local.pipeline("fixture", "raw_fixture")
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "select current_setting('threads'),"
            " current_setting('preserve_insertion_order'),"
            " current_setting('temp_directory')"
        )
    assert rows == [(cpus(), False, str(local.root / "duckdb.tmp"))]


# What the dbt profile's DuckLake target sets too, in
# packages/transformations/tests/test_profiles.py.
RETRIES = {
    "ducklake_max_retry_count": 100,
    "ducklake_retry_wait_ms": 100,
    "ducklake_retry_backoff": 1.05,
}


def _ducklake_settings(root: Path) -> tuple[Path, dict[str, object]]:
    """The load's state directory and the DuckDB settings of its lake."""
    remote = target(ducklake(root), "fixture")
    destination = remote.pipeline("fixture", "raw_fixture").destination
    credentials = cast(object, destination.config_params["credentials"])
    assert isinstance(credentials, DuckLakeCredentials)
    return remote.root, dict(credentials.global_config or {})


def test_ducklake_loads_get_the_same_settings(tmp_path: Path) -> None:
    """A DuckLake connection is in memory, so it has no spill directory of
    its own. It retries a commit that lost the race for the next snapshot
    to another writer of the lake."""
    root, settings = _ducklake_settings(tmp_path)
    assert settings == {
        "threads": cpus(),
        "preserve_insertion_order": False,
        "temp_directory": str(root / "duckdb.tmp"),
        **RETRIES,
    }


def test_a_ducklake_connection_takes_the_retry_settings(tmp_path: Path) -> None:
    """DuckDB loads the ducklake extension for the settings before dlt
    attaches the lake, so the connection reports them. The lake here has a
    file catalog, so the test needs no Postgres."""
    credentials = DuckLakeCredentials(
        ducklake_name="lake",
        catalog=f"duckdb:///{tmp_path / 'catalog.duckdb'}",
        storage=(tmp_path / "lake").as_uri(),
    )
    credentials.global_config = _ducklake_settings(tmp_path)[1]
    pipeline = dlt.pipeline(
        "retries",
        pipelines_dir=str(tmp_path / "pipelines"),
        destination=dlt.destinations.ducklake(credentials=credentials),
        dataset_name="raw",
    )
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "select current_setting('ducklake_max_retry_count'),"
            " current_setting('ducklake_retry_wait_ms'),"
            " current_setting('ducklake_retry_backoff')"
        )
    assert rows == [(100, 100, 1.05)]


def test_a_local_target_sets_no_ducklake_settings(tmp_path: Path) -> None:
    local = target(secrets(tmp_path, "fixture", {}), "fixture")
    destination = local.pipeline("fixture", "raw_fixture").destination
    credentials = cast(object, destination.config_params["credentials"])
    assert isinstance(credentials, DuckDbCredentials)
    assert not any(
        key.startswith("ducklake_") for key in credentials.global_config or {}
    )
