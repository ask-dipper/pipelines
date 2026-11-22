"""Read a commit of the client repository.

``ANALYTICS_CLIENT_REPO`` names a git repository a toolkit container can
read, such as a read-only mount of the client repository. dbt jobs read the
client's dbt project from one of its commits (ADR 0045) and ingestion reads a
client's own pipes (ADR 0049); both read through here, so one set of rules
decides what a run may read:

* a ref is a branch, a tag or a commit ID, never an option or a revision
  expression;
* a folder setting stays inside the repository;
* only committed, plain files are read: nothing uncommitted, and no link or
  submodule, which could reach outside the commit.

The commit is read with Dulwich, so an image needs no git program.
"""

import re
import stat
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from dulwich.errors import NotGitRepository
from dulwich.objects import Blob, ShaFile, Tree
from dulwich.objectspec import parse_commit, parse_tree
from dulwich.repo import Repo

REPO_VARIABLE = "ANALYTICS_CLIENT_REPO"
# A branch, a tag or a commit ID; never an option or a revision expression.
REF = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,199}")


class RepositoryError(Exception):
    """The commit can't be read; the message says why, never a file's content."""


def client_repository(env: Mapping[str, str]) -> Path | None:
    """The repository ``ANALYTICS_CLIENT_REPO`` names, or None when unset."""
    found = env.get(REPO_VARIABLE, "").strip()
    return Path(found) if found else None


def folder_inside(text: str, variable: str) -> PurePosixPath:
    """A folder setting's value as a path inside the repository; ``variable``
    names the setting in the error."""
    path = PurePosixPath(text.strip("/"))
    if not text.strip("/") or path.is_absolute() or ".." in path.parts:
        raise RepositoryError(f"{variable} must be a folder inside the repository")
    return path


@dataclass(frozen=True)
class Commit:
    """One commit, open for reading inside ``open_commit``."""

    id: str
    _repo: Repo
    _tree: Tree

    def _entry(self, tree: Tree, name: str) -> tuple[int, ShaFile] | None:
        try:
            mode, sha = tree[name.encode()]
        except KeyError:
            return None
        return mode, self._repo[sha]

    def _folder(self, folder: PurePosixPath) -> Tree | None:
        tree = self._tree
        for part in folder.parts:
            entry = self._entry(tree, part)
            if entry is None or not isinstance(entry[1], Tree):
                return None
            tree = entry[1]
        return tree

    def read_file(self, path: PurePosixPath, max_bytes: int) -> bytes:
        """The bytes of the plain file at ``path``, refused over ``max_bytes``."""
        raw = self.find_file(path, max_bytes)
        if raw is None:
            raise RepositoryError(f"The commit has no {path}")
        return raw

    def find_file(self, path: PurePosixPath, max_bytes: int) -> bytes | None:
        """As ``read_file``, or None where the commit has no such name."""
        folder = self._folder(path.parent)
        entry = self._entry(folder, path.name) if folder is not None else None
        if entry is None:
            return None
        mode, found = entry
        if not (isinstance(found, Blob) and stat.S_ISREG(mode)):
            raise RepositoryError(f"{path} must be a plain file, not a link or folder")
        raw = found.as_raw_string()
        if len(raw) > max_bytes:
            raise RepositoryError(f"{path} is larger than {max_bytes} bytes")
        return raw

    def write_folder(self, folder: PurePosixPath, destination: Path) -> None:
        """Write every file under ``folder`` to ``destination``."""
        tree = self._folder(folder)
        if tree is None:
            raise RepositoryError(f"The commit has no folder {folder}")
        self._write(tree, destination)

    def _write(self, tree: Tree, destination: Path) -> None:
        destination.mkdir(parents=True, exist_ok=True)
        for entry in tree.iteritems():
            name = entry.path.decode()
            if name in ("", ".", "..") or "/" in name:
                raise RepositoryError(f"The commit holds an unsafe name {name!r}")
            found = self._repo[entry.sha]
            if isinstance(found, Tree):
                self._write(found, destination / name)
            elif isinstance(found, Blob) and stat.S_ISREG(entry.mode):
                _ = (destination / name).write_bytes(found.as_raw_string())
            else:
                raise RepositoryError(f"{name} is a link or submodule")


@contextmanager
def open_commit(repository: Path, ref: str) -> Generator[Commit]:
    """The commit ``ref`` names in ``repository``."""
    if not REF.fullmatch(ref) or ".." in ref:
        raise RepositoryError(f"{ref!r} is not a branch, tag or commit ID")
    try:
        repo = Repo(str(repository))
    except NotGitRepository:
        raise RepositoryError(
            f"{REPO_VARIABLE}: {repository} is not a git repository"
        ) from None
    with repo:
        try:
            commit = parse_commit(repo, ref)
        except KeyError:
            raise RepositoryError(
                f"The client repository has no commit {ref!r}"
            ) from None
        yield Commit(commit.id.decode(), repo, parse_tree(repo, commit.id))
