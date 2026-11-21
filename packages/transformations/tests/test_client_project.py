import os
from pathlib import Path

import pytest
from analytics_client_config.repository import RepositoryError
from dulwich import porcelain

from analytics_transformations.client_project import (
    ProjectError,
    client_project,
    write_commit,
)


def _commit(repo: Path, files: dict[str, str], message: str) -> str:
    for name, content in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(content)
    porcelain.add(str(repo), paths=[str(repo / name) for name in files])
    commit = porcelain.commit(
        str(repo), message=message.encode(), author=b"Test <t@example.com>", sign=False
    )
    return commit.decode()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    path = tmp_path / "client"
    _ = porcelain.init(str(path))
    return path


def test_a_commit_writes_only_the_project_folder(repo: Path, tmp_path: Path) -> None:
    first = _commit(
        repo,
        {"dbt/dbt_project.yml": "name: one\n", "dbt/models/a.sql": "select 1\n"},
        "first",
    )
    _ = _commit(repo, {"dbt/models/a.sql": "select 2\n", "README.md": "x"}, "second")
    # An uncommitted change is never read.
    _ = (repo / "dbt" / "models" / "a.sql").write_text("select 3\n")

    head = write_commit(repo, "HEAD", "dbt", tmp_path / "head")
    older = write_commit(repo, first, "dbt", tmp_path / "older")

    assert (tmp_path / "head" / "models" / "a.sql").read_text() == "select 2\n"
    assert (tmp_path / "older" / "models" / "a.sql").read_text() == "select 1\n"
    assert sorted(p.name for p in (tmp_path / "head").iterdir()) == [
        "dbt_project.yml",
        "models",
    ]
    assert older == first
    assert head != first


def test_a_branch_names_a_commit(repo: Path, tmp_path: Path) -> None:
    _ = _commit(repo, {"transform/dbt_project.yml": "name: one\n"}, "first")
    porcelain.branch_create(str(repo), "dipper/draft/orders")
    _ = _commit(repo, {"transform/dbt_project.yml": "name: two\n"}, "second")

    _ = write_commit(repo, "dipper/draft/orders", "transform", tmp_path / "out")

    assert (tmp_path / "out" / "dbt_project.yml").read_text() == "name: one\n"


@pytest.mark.parametrize(
    "case",
    [
        ("--upload-pack=x", "dbt", "is not a branch, tag or commit ID"),
        ("HEAD~1..HEAD", "dbt", "is not a branch, tag or commit ID"),
        ("missing", "dbt", "has no commit"),
        ("HEAD", "../outside", "must be a folder inside the repository"),
        ("HEAD", "absent", "has no folder"),
        ("HEAD", "dbt/dbt_project.yml", "has no folder"),
    ],
)
def test_bad_requests_are_refused(
    repo: Path, tmp_path: Path, case: tuple[str, str, str]
) -> None:
    ref, folder, message = case
    _ = _commit(repo, {"dbt/dbt_project.yml": "name: one\n"}, "first")

    with pytest.raises(RepositoryError, match=message):
        _ = write_commit(repo, ref, folder, tmp_path / "out")


def test_a_link_is_refused(repo: Path, tmp_path: Path) -> None:
    _ = _commit(repo, {"dbt/dbt_project.yml": "name: one\n"}, "first")
    os.symlink("/etc/passwd", repo / "dbt" / "secret")
    porcelain.add(str(repo), paths=[str(repo / "dbt" / "secret")])
    _ = porcelain.commit(
        str(repo), message=b"link", author=b"Test <t@example.com>", sign=False
    )

    with pytest.raises(RepositoryError, match="link or submodule"):
        _ = write_commit(repo, "HEAD", "dbt", tmp_path / "out")


def test_a_folder_that_is_no_repository_is_refused(tmp_path: Path) -> None:
    with pytest.raises(RepositoryError, match="is not a git repository"):
        _ = write_commit(tmp_path, "HEAD", "dbt", tmp_path / "out")


def test_without_a_repository_the_image_copy_is_used(tmp_path: Path) -> None:
    env = {"DBT_PROJECT_DIR": str(tmp_path)}

    with client_project(env) as project:
        assert project.path == tmp_path
        assert project.commit is None
    with (
        pytest.raises(ProjectError, match="needs ANALYTICS_CLIENT_REPO"),
        client_project(env, "main"),
    ):
        pass
