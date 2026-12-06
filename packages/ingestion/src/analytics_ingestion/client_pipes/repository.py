"""Read one pipe file from a commit of the client repository.

``ANALYTICS_CLIENT_REPO`` names the repository, as for dbt jobs (ADR 0045), and
``ANALYTICS_CLIENT_PIPES_FOLDER`` the folder that holds its pipes, ``pipes``
by default. A pipe named ``gorgias`` is the file ``pipes/gorgias.yaml``, with
``pipes/gorgias.py`` beside it where a resource names a Python function. The
commit is read with Dulwich, so the image needs no git program; nothing
uncommitted is read, and links and submodules are refused.
"""

import re
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath

from analytics_client_config.pipe_repository import PipeFileError, PipeRepository
from dulwich.objects import Blob, Tree
from dulwich.objectspec import parse_commit, parse_tree
from dulwich.repo import Repo

# A branch, a tag or a commit ID; never an option or a revision expression.
REF = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,199}")
# A pipe file larger than this is refused before it is parsed.
MAX_BYTES = 256 * 1024


@dataclass(frozen=True)
class PipeFile:
    """A pipe file's text, its Python file's where the commit has one, and
    the commit they came from."""

    text: str
    commit: str
    python: str | None = None


def _entry(repo: Repo, tree: Tree, path: PurePosixPath) -> Blob:
    found = _find(repo, tree, path)
    if found is None:
        raise PipeFileError(f"The commit has no {path}")
    return found


def _find(repo: Repo, tree: Tree, path: PurePosixPath) -> Blob | None:
    """The plain file at ``path``, or None where the commit has no such name."""
    current = tree
    for part in path.parent.parts:
        try:
            _, sha = current[part.encode()]
        except KeyError:
            return None
        item = repo[sha]
        if not isinstance(item, Tree):
            return None
        current = item
    try:
        mode, sha = current[path.name.encode()]
    except KeyError:
        return None
    item = repo[sha]
    if not (isinstance(item, Blob) and stat.S_ISREG(mode)):
        raise PipeFileError(f"{path} must be a plain file, not a link or folder")
    return item


def read_pipe_file(env: Mapping[str, str], ref: str, name: str) -> PipeFile:
    """The text of pipe ``name`` as of ``ref``, and that commit's ID."""
    repository = PipeRepository.from_env(env)
    if not REF.fullmatch(ref) or ".." in ref:
        raise PipeFileError(f"{ref!r} is not a branch, tag or commit ID")
    path = repository.path(name)
    with repository.open() as repo:
        try:
            commit = parse_commit(repo, ref)
        except KeyError:
            raise PipeFileError(
                f"The client repository has no commit {ref!r}"
            ) from None
        tree = parse_tree(repo, commit.id)
        code = _find(repo, tree, path.with_suffix(".py"))
        return PipeFile(
            _text(_entry(repo, tree, path), path),
            commit.id.decode(),
            None if code is None else _text(code, path.with_suffix(".py")),
        )


def _text(blob: Blob, path: PurePosixPath) -> str:
    raw = blob.as_raw_string()
    if len(raw) > MAX_BYTES:
        raise PipeFileError(f"{path} is larger than {MAX_BYTES} bytes")
    try:
        return raw.decode()
    except UnicodeDecodeError:
        raise PipeFileError(f"{path} must be UTF-8 text") from None
