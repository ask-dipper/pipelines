"""A client repository mounted beside the stack, and the environment of a dbt
run against it, for the dbt build and check job tests."""

import os
import shutil
from pathlib import Path

from dulwich import porcelain

from tests.client_files import CHECK_CLIENT

DBT = Path(__file__).parents[1] / "dbt"
AUTHOR = b"Test <t@example.com>"


def dbt_env(tmp_path: Path) -> dict[str, str]:
    """Run dbt on the image's project against a DuckDB file in ``tmp_path``."""
    return {
        # A dbt build resets the process's time zone from the environment it
        # was given, and tests run in the zone conftest.py sets.
        "TZ": os.environ["TZ"],
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_CLIENT_CONFIG": str(CHECK_CLIENT),
        "DUCKDB_PATH": str(tmp_path / "warehouse.duckdb"),
        "DBT_PROJECT_DIR": str(DBT),
        "DBT_PROFILES_DIR": str(DBT),
        "SHOPIFY_ORDERS_DATASET": "raw",
    }


def toolkit_repository(tmp_path: Path) -> Path:
    """A client repository with one commit, whose project in transform/ is the
    toolkit's."""
    repo = tmp_path / "client"
    _ = porcelain.init(str(repo))
    _ = shutil.copytree(
        DBT, repo / "transform", ignore=shutil.ignore_patterns("target", "logs")
    )
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    _ = porcelain.commit(str(repo), message=b"project", author=AUTHOR, sign=False)
    return repo


def mounted_env(tmp_path: Path, repo: Path) -> dict[str, str]:
    """``dbt_env`` with ``repo`` mounted and no project in the image."""
    return {
        **dbt_env(tmp_path),
        "DBT_PROJECT_DIR": str(tmp_path / "missing"),
        "ANALYTICS_CLIENT_REPO": str(repo),
        "ANALYTICS_CLIENT_DBT_FOLDER": "transform",
    }
