"""DuckDB settings that keep a large load inside the run container's memory."""

import os
from pathlib import Path
from typing import cast

import pytest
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


def test_ducklake_loads_get_the_same_settings(tmp_path: Path) -> None:
    """A DuckLake connection is in memory, so it has no spill directory of
    its own."""
    remote = target(ducklake(tmp_path), "fixture")
    destination = remote.pipeline("fixture", "raw_fixture").destination
    credentials = cast(object, destination.config_params["credentials"])
    assert isinstance(credentials, DuckLakeCredentials)
    assert credentials.global_config == {
        "threads": cpus(),
        "preserve_insertion_order": False,
        "temp_directory": str(remote.root / "duckdb.tmp"),
    }
