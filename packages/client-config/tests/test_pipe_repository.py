from collections.abc import Sequence
from pathlib import Path

import pytest
from dulwich import porcelain
from dulwich.objects import ObjectID
from dulwich.repo import Repo
from dulwich.walk import Walker

from analytics_client_config.pipe_repository import PipeRepository


def _commit(root: Path, files: dict[str, str | None], message: str) -> None:
    for name, body in files.items():
        path = root / name
        if body is None:
            porcelain.remove(str(root), paths=[str(path)])
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(body)
        porcelain.add(str(root), paths=[str(path)])
    _ = porcelain.commit(
        str(root), message=message.encode(), author=b"Test <t@example.com>", sign=False
    )


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    _ = porcelain.init(str(tmp_path))
    _commit(tmp_path, {"client.yaml": "sources: {}\n"}, "start")
    _commit(tmp_path, {"pipes/helpdesk.yaml": "a\n", "pipes/orders.yaml": "a\n"}, "add")
    _commit(tmp_path, {"pipes/helpdesk.yaml": None}, "unpublish helpdesk")
    _commit(tmp_path, {"notes/returns.yaml": "a\n"}, "outside the folder")
    return tmp_path


def test_a_pipe_published_at_any_point_counts(repo: Path) -> None:
    pipes = PipeRepository(str(repo))

    assert pipes.was_published_pipe("helpdesk")
    assert pipes.was_published_pipe("orders")
    assert not pipes.was_published_pipe("returns")
    assert not pipes.was_published_pipe("never_published")


def test_one_walk_answers_every_name_until_head_moves(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    walks: list[Sequence[bytes] | None] = []
    walk = Repo.get_walker

    def counted(
        self: Repo,
        include: Sequence[ObjectID] | None = None,
        paths: Sequence[bytes] | None = None,
    ) -> Walker:
        walks.append(include)
        return walk(self, include, paths=paths)

    monkeypatch.setattr(Repo, "get_walker", counted)
    pipes = PipeRepository(str(repo))

    for name in ("helpdesk", "orders", "returns", "never_published"):
        _ = pipes.was_published_pipe(name)
    assert len(walks) == 1

    _commit(repo, {"pipes/returns.yaml": "a\n"}, "publish returns")
    assert pipes.was_published_pipe("returns")
    assert len(walks) == 2


def test_another_folder_is_walked_on_its_own(repo: Path) -> None:
    assert not PipeRepository(str(repo), "notes").was_published_pipe("helpdesk")
    assert PipeRepository(str(repo), "notes").was_published_pipe("returns")


def test_a_repository_with_no_commits_published_nothing(tmp_path: Path) -> None:
    _ = porcelain.init(str(tmp_path))

    assert not PipeRepository(str(tmp_path)).was_published_pipe("helpdesk")
