"""The repository and folder shared by pipe reads and ownership checks."""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath

from dulwich.errors import NotGitRepository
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
        with self.open() as repo:
            try:
                head = parse_commit(repo, "HEAD")
            except KeyError:
                return False
            walker = repo.get_walker(include=[head.id], paths=[str(path).encode()])
            return next(iter(walker), None) is not None
