"""Read one pipe file from a commit of the client repository.

``ANALYTICS_CLIENT_REPO`` names the repository, as for dbt jobs (ADR 0045), and
``ANALYTICS_CLIENT_PIPES_FOLDER`` the folder that holds its pipes, ``pipes``
by default. A pipe named ``gorgias`` is the file ``pipes/gorgias.yaml``.
``analytics_client_config.repository`` reads the commit and holds the rules
for what a run may read: nothing uncommitted, and no link or submodule.
"""

from collections.abc import Mapping
from dataclasses import dataclass

from analytics_client_config.repository import (
    REPO_VARIABLE,
    RepositoryError,
    client_repository,
    folder_inside,
    open_commit,
)

FOLDER_VARIABLE = "ANALYTICS_CLIENT_PIPES_FOLDER"
DEFAULT_FOLDER = "pipes"
# A pipe file larger than this is refused before it is parsed.
MAX_BYTES = 256 * 1024


@dataclass(frozen=True)
class PipeFile:
    """A pipe file's text and the commit it came from."""

    text: str
    commit: str


def read_pipe_file(env: Mapping[str, str], ref: str, name: str) -> PipeFile:
    """The text of pipe ``name`` as of ``ref``, and that commit's ID; raise
    ``RepositoryError`` when it can't be read."""
    repository = client_repository(env)
    if repository is None:
        raise RepositoryError(f"Reading a client's pipe needs {REPO_VARIABLE}")
    folder = folder_inside(env.get(FOLDER_VARIABLE, DEFAULT_FOLDER), FOLDER_VARIABLE)
    path = folder / f"{name}.yaml"
    with open_commit(repository, ref) as commit:
        raw = commit.read_file(path, MAX_BYTES)
        try:
            return PipeFile(raw.decode(), commit.id)
        except UnicodeDecodeError:
            raise RepositoryError(f"{path} must be UTF-8 text") from None
