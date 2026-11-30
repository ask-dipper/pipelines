"""The dbt profile's DuckLake target retries a lost commit as the loaders do."""

from pathlib import Path
from typing import cast

import duckdb
import yaml

PROFILES = Path(__file__).parents[1] / "dbt" / "profiles.yml"
# What the loaders set too, in packages/ingestion/tests/test_kit_duckdb.py.
RETRIES = {
    "ducklake_max_retry_count": 100,
    "ducklake_retry_wait_ms": 100,
    "ducklake_retry_backoff": 1.05,
}


def _ducklake_settings() -> dict[str, object]:
    profiles = cast(dict[str, object], yaml.safe_load(PROFILES.read_text()))
    analytics = cast(dict[str, object], profiles["analytics"])
    outputs = cast(dict[str, dict[str, object]], analytics["outputs"])
    return cast(dict[str, object], outputs["ducklake"]["settings"])


def test_the_ducklake_target_sets_the_loaders_retries() -> None:
    assert _ducklake_settings() == RETRIES


def test_a_ducklake_cursor_takes_the_retry_settings(tmp_path: Path) -> None:
    """dbt-duckdb sets each setting as text on every cursor after it attaches
    the lake. The lake here has a file catalog, so the test needs no Postgres."""
    with duckdb.connect() as connection:
        _ = connection.execute("load ducklake")
        catalog = tmp_path / "catalog.ducklake"
        _ = connection.execute(
            f"attach 'ducklake:{catalog}' as lake (data_path '{tmp_path / 'lake'}')"
        )
        cursor = connection.cursor()
        for key, value in _ducklake_settings().items():
            _ = cursor.execute(f"set {key} = '{value}'")
        found = cursor.execute(
            "select current_setting('ducklake_max_retry_count'),"
            " current_setting('ducklake_retry_wait_ms'),"
            " current_setting('ducklake_retry_backoff')"
        ).fetchall()
    assert found == [(100, 100, 1.05)]
