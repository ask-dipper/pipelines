"""The repository and folder shared by pipe reads and ownership checks."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from functools import lru_cache
from pathlib import PurePosixPath

from dulwich.diff_tree import TreeChange
from dulwich.errors import NotGitRepository
from dulwich.objects import ObjectID
from dulwich.objectspec import parse_commit
from dulwich.repo import Repo

REPO_VARIABLE = "ANALYTICS_CLIENT_REPO"
FOLDER_VARIABLE = "ANALYTICS_CLIENT_PIPES_FOLDER"
DEFAULT_FOLDER = "pipes"


class PipeFileError(Exception):
    """The pipe file can't be read; the message says why, never its content."""


@dataclass(frozen=True)
class PipeRepository:
    repository: str = ""
    folder: str = DEFAULT_FOLDER

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "PipeRepository":
        return cls(
            env.get(REPO_VARIABLE, "").strip(), env.get(FOLDER_VARIABLE, DEFAULT_FOLDER)
        )

    def path(self, name: str) -> PurePosixPath:
        folder = self.folder.strip("/")
        path = PurePosixPath(folder)
        if not folder or path.is_absolute() or ".." in path.parts:
            raise PipeFileError(
                f"{FOLDER_VARIABLE} must be a folder inside the repository"
            )
        return path / f"{name}.yaml"

    def open(self) -> Repo:
        if not self.repository:
            raise PipeFileError(f"Reading a client's pipe needs {REPO_VARIABLE}")
        try:
            return Repo(self.repository)
        except NotGitRepository:
            raise PipeFileError(
                f"{REPO_VARIABLE}: {self.repository} is not a git repository"
            ) from None

    def was_published_pipe(self, name: str) -> bool:
        """Whether HEAD or one of its ancestors touched this pipe's file."""
        if not self.repository:
            return False
        path = self.path(name)
        folder = str(path.parent)
        with self.open() as repo:
            try:
                head = parse_commit(repo, "HEAD").id
            except KeyError:
                return False
        return str(path).encode() in _touched_paths(self.repository, folder, head)


@lru_cache(maxsize=8)
def _touched_paths(repository: str, folder: str, head: ObjectID) -> frozenset[bytes]:
    """Every path under ``folder`` that ``head`` or one of its ancestors touched.

    Walking the history is the slow part of loading the definitions, and it grows with
    every commit, so it runs once per HEAD and answers every pipe name from that walk.
    """
    with Repo(repository) as repo:
        walker = repo.get_walker(include=[head], paths=[folder.encode()])
        return frozenset(
            side.path
            for entry in walker
            for change in _flat(entry.changes())
            for side in (change.old, change.new)
            if side is not None
        )


def _flat(
    changes: list[TreeChange] | list[list[TreeChange | None]],
) -> Iterator[TreeChange]:
    """A merge commit lists its changes per parent; any other commit lists them once."""
    for change in changes:
        if isinstance(change, TreeChange):
            yield change
        else:
            yield from (item for item in change if item is not None)
