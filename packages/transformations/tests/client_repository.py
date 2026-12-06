"""A client repository mounted beside the stack, and the environment of a dbt
run against it, for the dbt build and check job tests."""

import os
import shutil
from pathlib import Path

from dulwich import porcelain

from analytics_transformations.dbt_state import STATE_VARIABLE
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


def kept_env(tmp_path: Path, repo: Path) -> dict[str, str]:
    """``mounted_env`` with a folder that keeps each namespace's last build."""
    return {**mounted_env(tmp_path, repo), STATE_VARIABLE: str(tmp_path / "state")}


def commit_file(repo: Path, rel: str, body: str, branch: str | None = None) -> str:
    """Commit ``body`` to ``rel`` in ``repo``, on a new ``branch`` if given."""
    path = repo / rel
    if branch is not None:
        porcelain.branch_create(str(repo), branch)
        porcelain.checkout(str(repo), branch)
    path.parent.mkdir(parents=True, exist_ok=True)
    _ = path.write_text(body)
    porcelain.add(str(repo), paths=[str(path)])
    return porcelain.commit(
        str(repo), message=b"change", author=AUTHOR, sign=False
    ).decode()
