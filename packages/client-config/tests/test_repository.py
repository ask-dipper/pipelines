"""What a run may read from a commit of the client repository."""

from pathlib import Path, PurePosixPath

import pytest
from dulwich import porcelain

from analytics_client_config.repository import (
    RepositoryError,
    client_repository,
    folder_inside,
    open_commit,
)

PIPE = PurePosixPath("pipes/helpdesk.yaml")


def _commit(repo: Path, files: dict[str, str]) -> str:
    for name, content in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(content)
    return _commit_paths(repo, list(files))


def _commit_paths(repo: Path, names: list[str]) -> str:
    porcelain.add(str(repo), paths=[str(repo / name) for name in names])
    found = porcelain.commit(
        str(repo), message=b"change", author=b"Test <t@example.com>", sign=False
    )
    return found.decode()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    path = tmp_path / "client"
    _ = porcelain.init(str(path))
    return path


def test_a_commit_is_read_and_nothing_uncommitted(repo: Path, tmp_path: Path) -> None:
    first = _commit(repo, {"pipes/helpdesk.yaml": "one", "dbt/models/a.sql": "1"})
    _ = _commit(repo, {"pipes/helpdesk.yaml": "two", "README.md": "x"})
    _ = (repo / "pipes" / "helpdesk.yaml").write_text("uncommitted")
    _ = (repo / "dbt" / "models" / "b.sql").write_text("uncommitted")

    with open_commit(repo, first) as commit:
        assert commit.id == first
        assert commit.read_file(PIPE, 100) == b"one"
    with open_commit(repo, "HEAD") as commit:
        assert commit.id != first
        assert commit.read_file(PIPE, 100) == b"two"
        commit.write_folder(PurePosixPath("dbt"), tmp_path / "out")

    written = sorted(
        str(path.relative_to(tmp_path / "out"))
        for path in (tmp_path / "out").rglob("*")
    )
    assert written == ["models", "models/a.sql"]


def test_a_branch_names_its_commit(repo: Path) -> None:
    _ = _commit(repo, {"pipes/helpdesk.yaml": "one"})
    porcelain.branch_create(str(repo), "dipper/draft/orders")
    _ = _commit(repo, {"pipes/helpdesk.yaml": "two"})

    with open_commit(repo, "dipper/draft/orders") as commit:
        assert commit.read_file(PIPE, 100) == b"one"


@pytest.mark.parametrize(
    ("ref", "message"),
    [
        ("--upload-pack=x", "is not a branch, tag or commit ID"),
        ("HEAD~1..HEAD", "is not a branch, tag or commit ID"),
        ("", "is not a branch, tag or commit ID"),
        ("missing", "has no commit"),
    ],
)
def test_a_ref_that_names_no_commit_is_refused(
    repo: Path, ref: str, message: str
) -> None:
    _ = _commit(repo, {"README.md": "x"})

    with pytest.raises(RepositoryError, match=message), open_commit(repo, ref):
        pass


def test_a_folder_that_is_no_repository_is_refused(tmp_path: Path) -> None:
    with (
        pytest.raises(RepositoryError, match="is not a git repository"),
        open_commit(tmp_path, "HEAD"),
    ):
        pass


@pytest.mark.parametrize("text", ["", "/", "../outside", "dbt/../../outside"])
def test_a_folder_setting_stays_inside_the_repository(text: str) -> None:
    with pytest.raises(RepositoryError, match="A_FOLDER must be a folder inside"):
        _ = folder_inside(text, "A_FOLDER")


def test_a_folder_setting_may_be_nested() -> None:
    assert folder_inside("/analytics/dbt/", "A_FOLDER") == PurePosixPath(
        "analytics/dbt"
    )


def test_missing_files_and_folders_are_refused(repo: Path, tmp_path: Path) -> None:
    _ = _commit(repo, {"dbt/dbt_project.yml": "name: one\n"})

    with open_commit(repo, "HEAD") as commit:
        with pytest.raises(RepositoryError, match="has no pipes/helpdesk.yaml"):
            _ = commit.read_file(PIPE, 100)
        with pytest.raises(RepositoryError, match="must be a plain file"):
            _ = commit.read_file(PurePosixPath("dbt"), 100)
        for folder in ("absent", "dbt/dbt_project.yml"):
            with pytest.raises(RepositoryError, match="has no folder"):
                commit.write_folder(PurePosixPath(folder), tmp_path / "out")


def test_links_are_refused(repo: Path, tmp_path: Path) -> None:
    (repo / "pipes").mkdir()
    (repo / "pipes" / "helpdesk.yaml").symlink_to("/etc/passwd")
    _ = _commit_paths(repo, ["pipes/helpdesk.yaml"])

    with open_commit(repo, "HEAD") as commit:
        with pytest.raises(RepositoryError, match="must be a plain file"):
            _ = commit.read_file(PIPE, 100)
        with pytest.raises(RepositoryError, match="link or submodule"):
            commit.write_folder(PurePosixPath("pipes"), tmp_path / "out")
    assert not list((tmp_path / "out").iterdir())


def test_a_file_over_the_limit_is_refused_without_its_content(repo: Path) -> None:
    _ = _commit(repo, {"pipes/helpdesk.yaml": "secret" * 10})

    with (
        open_commit(repo, "HEAD") as commit,
        pytest.raises(RepositoryError) as refused,
    ):
        _ = commit.read_file(PIPE, 59)
    assert str(refused.value) == "pipes/helpdesk.yaml is larger than 59 bytes"


def test_the_repository_is_named_by_its_variable() -> None:
    assert client_repository({}) is None
    assert client_repository({"ANALYTICS_CLIENT_REPO": "  "}) is None
    assert client_repository({"ANALYTICS_CLIENT_REPO": "/srv/client"}) == Path(
        "/srv/client"
    )
