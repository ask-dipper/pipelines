"""Pin a history trim to the client's reviewed project and cutoff-only edit."""

from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path

from analytics_client_config import ClientConfig, config_path, parse
from dulwich.objects import Blob, Commit, Tree
from dulwich.objectspec import parse_tree
from dulwich.repo import Repo

from analytics_ingestion.client_pipes.repository import REPO_VARIABLE
from analytics_ingestion.defs.shopify_retention import options_for
from analytics_ingestion.shopify.history_trim import Trim

_CONFIG = b"client.yaml"


def _config_text(repo: Repo, tree: Tree) -> str:
    try:
        _, sha = tree[_CONFIG]
    except KeyError as error:
        raise ValueError("The reviewed client commit has no client.yaml") from error
    config = repo[sha]
    if not isinstance(config, Blob):
        raise ValueError("The reviewed client.yaml is not a file")
    return config.as_raw_string().decode()


def _other_files(tree: Tree) -> dict[bytes, tuple[int, bytes]]:
    return {
        name: (mode, sha) for name, mode, sha in tree.iteritems() if name != _CONFIG
    }


def checked_config(
    env: Mapping[str, str], reviewed: str | None = None, trim: Trim | None = None
) -> tuple[str, ClientConfig]:
    """Read HEAD and refuse drift from the checkout or reviewed trim transition."""
    root = env.get(REPO_VARIABLE)
    if not root:
        raise ValueError("History trimming requires the mounted client repository")
    with Repo(str(Path(root))) as repo:
        head = repo[repo.head()]
        if not isinstance(head, Commit):
            raise ValueError("The client repository has no committed configuration")
        tree = parse_tree(repo, head.id)
        committed = _config_text(repo, tree)
        config = parse(committed)
        if config != parse(config_path(env).read_text()):
            raise ValueError("Client settings differ from the committed configuration")
        revision = head.id.decode()
        if trim is not None and reviewed is not None:
            _check_transition(repo, head, reviewed, trim)
        return revision, config


def _check_transition(repo: Repo, head: Commit, reviewed: str, trim: Trim) -> None:
    tree = parse_tree(repo, head.id)
    current = parse(_config_text(repo, tree))
    now = options_for(current, trim.source)
    if now is None or now.retain_from != trim.cutoff:
        raise ValueError("The committed retention cutoff does not match the preview")
    if head.id.decode() == reviewed:
        # A fresh preview can retry a cutoff already committed by a failed apply.
        return
    if head.parents != [reviewed.encode()]:
        raise ValueError("The client revision changed; preview this trim again")
    before = repo[head.parents[0]]
    if not isinstance(before, Commit):
        raise ValueError("The reviewed client revision is not a commit")
    old_tree = parse_tree(repo, before.id)
    previous = parse(_config_text(repo, old_tree))
    old = options_for(previous, trim.source)
    if old is None or _other_files(old_tree) != _other_files(tree):
        raise ValueError("The client project changed; preview this trim again")
    if old.retain_from is not None and trim.cutoff < old.retain_from:
        raise ValueError("A history trim cannot lower the retained cutoff")
    expected = replace(
        old, retain_from=trim.cutoff, history_start=max(old.history_start, trim.cutoff)
    )
    sources = replace(
        previous.sources, options={**previous.sources.options, trim.source: expected}
    )
    if current != replace(previous, sources=sources):
        raise ValueError(
            "Only the reviewed source's retention cutoff and first day may change"
        )
