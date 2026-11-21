"""Where a Dagster dbt run reads the client's dbt project.

By default a run reads the copy at ``DBT_PROJECT_DIR``, which the client's
image holds, so a change reaches Dagster only with a new image. With
``ANALYTICS_CLIENT_REPO`` naming a git repository the transformations
containers can read, such as a read-only mount of the client repository, a run
reads the project from one of its commits instead: by default the commit
``HEAD`` names when the run starts, or the commit a run setting names.
``ANALYTICS_CLIENT_DBT_FOLDER`` is the project's folder in the repository,
``dbt`` by default. A run writes the commit's project to a scratch folder,
installs its packages there with ``dbt deps``, and reads nothing uncommitted.

``analytics_client_config.repository`` reads the commit and holds the rules
for what a run may read.
"""

import subprocess
import tempfile
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from analytics_client_config.repository import (
    REPO_VARIABLE,
    client_repository,
    folder_inside,
    open_commit,
)

from analytics_transformations.client_dbt import executable

FOLDER_VARIABLE = "ANALYTICS_CLIENT_DBT_FOLDER"
DEFAULT_PATH = "dbt"


class ProjectError(Exception):
    """The project can't be made ready; the message says why, with no file
    contents."""


@dataclass(frozen=True)
class Project:
    """A dbt project ready to run, and the commit it came from, if any."""

    path: Path
    commit: str | None


def write_commit(repository: Path, ref: str, folder: str, destination: Path) -> str:
    """Write ``folder`` as of ``ref`` in ``repository`` to ``destination``,
    and return the commit's ID; raise ``RepositoryError`` when it can't be
    read."""
    inside = folder_inside(folder, FOLDER_VARIABLE)
    with open_commit(repository, ref) as commit:
        commit.write_folder(inside, destination)
        return commit.id


def _deps(project: Path, env: Mapping[str, str], logs: Path) -> None:
    command = [executable("analytics-dbt"), "deps", "--project-dir", str(project)]
    try:
        _ = subprocess.run(
            command, env={**env, "DBT_LOG_PATH": str(logs)}, check=True, timeout=600
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        raise ProjectError("dbt deps failed for the committed project") from None


@contextmanager
def client_project(
    env: Mapping[str, str], ref: str | None = None
) -> Generator[Project]:
    """The client's dbt project for one run, from ``ref`` or ``HEAD``.

    Without ``ANALYTICS_CLIENT_REPO`` it is the image's copy, and a run that
    names a ref is refused."""
    repository = client_repository(env)
    if repository is None:
        if ref is not None:
            raise ProjectError(f"Reading a commit needs {REPO_VARIABLE}")
        yield Project(Path(env["DBT_PROJECT_DIR"]), None)
        return
    with tempfile.TemporaryDirectory(prefix="client-project-") as work:
        project = Path(work) / "project"
        commit = write_commit(
            repository,
            ref or "HEAD",
            env.get(FOLDER_VARIABLE, DEFAULT_PATH),
            project,
        )
        _deps(project, env, Path(work) / "logs")
        yield Project(project, commit)
