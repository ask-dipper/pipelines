"""Where a Dagster dbt run reads the client's dbt project.

By default a run reads the copy at ``DBT_PROJECT_DIR``, which the client's
image holds, so a change reaches Dagster only with a new image. With
``ANALYTICS_CLIENT_REPO`` naming a git repository the transformations
containers can read, such as a read-only mount of the client repository, a run
reads the project from one of its commits instead: by default the commit
``HEAD`` names when the run starts, or the commit a run setting names.
``ANALYTICS_CLIENT_DBT_FOLDER`` is the project's folder in the repository,
``transform`` by default. A run writes the commit's project to a scratch folder,
installs its packages there with ``dbt deps``, and reads nothing uncommitted.

The commit is read with Dulwich, so the image needs no git program.
"""

import re
import stat
import subprocess
import tempfile
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from analytics_client_config import CONFIG_VARIABLE
from dulwich.errors import NotGitRepository
from dulwich.objects import Blob, Tree
from dulwich.objectspec import parse_commit, parse_tree
from dulwich.repo import Repo

from analytics_transformations.client_dbt import executable

REPO_VARIABLE = "ANALYTICS_CLIENT_REPO"
FOLDER_VARIABLE = "ANALYTICS_CLIENT_DBT_FOLDER"
DEFAULT_PATH = "transform"
# A branch, a tag or a commit ID; never an option or a revision expression.
REF = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,199}")


class ProjectError(Exception):
    """The project can't be read; the message says why, with no file contents."""


@dataclass(frozen=True)
class Project:
    """A dbt project ready to run, and the commit it came from, if any."""

    path: Path
    commit: str | None
    config: Path | None = None

    def environment(self, env: Mapping[str, str]) -> Mapping[str, str]:
        """Keep every dbt command in this run on the same client settings."""
        return (
            env if self.config is None else {**env, CONFIG_VARIABLE: str(self.config)}
        )


def _relative(text: str) -> PurePosixPath:
    path = PurePosixPath(text.strip("/"))
    if not text.strip("/") or path.is_absolute() or ".." in path.parts:
        raise ProjectError(f"{FOLDER_VARIABLE} must be a folder inside the repository")
    return path


def _subtree(repo: Repo, tree: Tree, folder: PurePosixPath) -> Tree:
    for part in folder.parts:
        try:
            _, sha = tree[part.encode()]
        except KeyError:
            raise ProjectError(f"The commit has no folder {folder}") from None
        found = repo[sha]
        if not isinstance(found, Tree):
            raise ProjectError(f"{folder} is not a folder in the commit")
        tree = found
    return tree


def _write_tree(repo: Repo, tree: Tree, destination: Path) -> None:
    """Write every file under ``tree``; refuse links and submodules, which
    could reach outside it."""
    destination.mkdir(parents=True, exist_ok=True)
    for entry in tree.iteritems():
        name = entry.path.decode()
        if name in ("", ".", "..") or "/" in name:
            raise ProjectError(f"The commit holds an unsafe name {name!r}")
        found = repo[entry.sha]
        if isinstance(found, Tree):
            _write_tree(repo, found, destination / name)
        elif isinstance(found, Blob) and stat.S_ISREG(entry.mode):
            _ = (destination / name).write_bytes(found.as_raw_string())
        else:
            raise ProjectError(f"{name} is a link or submodule")


def write_commit(repository: Path, ref: str, folder: str, destination: Path) -> str:
    """Write ``folder`` as of ``ref`` in ``repository`` to ``destination``,
    and return the commit's ID."""
    if not REF.fullmatch(ref) or ".." in ref:
        raise ProjectError(f"{ref!r} is not a branch, tag or commit ID")
    inside = _relative(folder)
    try:
        repo = Repo(str(repository))
    except NotGitRepository:
        raise ProjectError(
            f"{REPO_VARIABLE}: {repository} is not a git repository"
        ) from None
    with repo:
        try:
            commit = parse_commit(repo, ref)
        except KeyError:
            raise ProjectError(f"The client repository has no commit {ref!r}") from None
        tree = _subtree(repo, parse_tree(repo, commit.id), inside)
        _write_tree(repo, tree, destination)
        return commit.id.decode()


def _write_config(repository: Path, commit: str, destination: Path) -> None:
    with Repo(str(repository)) as repo:
        tree = parse_tree(repo, commit)
        try:
            mode, sha = tree[b"client.yaml"]
        except KeyError:
            raise ProjectError("The commit has no client.yaml") from None
        found = repo[sha]
        if not isinstance(found, Blob) or not stat.S_ISREG(mode):
            raise ProjectError("client.yaml in the commit must be a regular file")
        _ = destination.write_bytes(found.as_raw_string())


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
    env: Mapping[str, str], ref: str | None = None, *, config_from_ref: bool = False
) -> Generator[Project]:
    """The client's dbt project for one run, from ``ref`` or ``HEAD``.

    Without ``ANALYTICS_CLIENT_REPO`` it is the image's copy, and a run that
    names a ref is refused. With ``config_from_ref``, pin the root client.yaml
    to the same commit before running dbt deps or any other dbt command."""
    repository = env.get(REPO_VARIABLE, "").strip()
    if not repository:
        if ref is not None or config_from_ref:
            raise ProjectError(f"Reading a commit needs {REPO_VARIABLE}")
        yield Project(Path(env["DBT_PROJECT_DIR"]), None)
        return
    with tempfile.TemporaryDirectory(prefix="client-project-") as work:
        path = Path(work) / "project"
        root = Path(repository)
        commit = write_commit(
            root,
            "HEAD" if ref is None else ref,
            env.get(FOLDER_VARIABLE, DEFAULT_PATH),
            path,
        )
        config = Path(work) / "client.yaml" if config_from_ref else None
        if config is not None:
            _write_config(root, commit, config)
        project = Project(path, commit, config)
        _deps(path, project.environment(env), Path(work) / "logs")
        yield project
