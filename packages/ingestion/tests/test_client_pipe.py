from pathlib import Path

import pytest
from analytics_client_config.pipe_repository import PipeFileError
from dulwich import porcelain

from analytics_ingestion.client_pipes.pipe import (
    PipeError,
    parse_pipe,
)
from analytics_ingestion.client_pipes.repository import read_pipe_file
from analytics_ingestion.kit.redaction import redact, redact_bytes
from tests.pipe_fakes import PIPE, client_repo, commit


def test_a_pipe_keeps_its_secret_as_a_reference_until_filled() -> None:
    pipe = parse_pipe("helpdesk", PIPE)

    assert pipe.hosts == frozenset({"api.example.com"})
    assert pipe.secret_names == frozenset({"api_token"})
    assert "hosts" not in pipe.settings
    config = pipe.rest_api_config({"api_token": "secret"})
    assert config["client"] == {
        "base_url": "https://api.example.com/v1/",
        "auth": {"type": "bearer", "token": "secret"},
        "paginator": {"type": "json_link", "next_url_path": "next"},
    }


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (("{setting: api_token}", "pasted-token"), "never a literal secret"),
        (("https://api.example.com/v1/", "https://evil.example.net/"), "one of hosts"),
        (("https://api.example.com/v1/", "http://api.example.com/v1/"), "https"),
        (
            ("path: tickets", "path: https://evil.example.net/x"),
            "may not hold an address",
        ),
        (("primary_key: id", "primary_key: {setting: api_token}"), "only client.auth"),
        (("hosts: [api.example.com]", "hosts: [127.0.0.1]"), "lowercase DNS name"),
        (("type: bearer", "type: oauth2_client_credentials"), "must be one of"),
        (("resources:", "python: loader.py\nresources:"), "python must be a mapping"),
        (("- name: tickets", "- name: Tickets!"), "needs a name"),
    ],
)
def test_a_pipe_that_breaks_a_rule_is_refused(
    change: tuple[str, str], message: str
) -> None:
    with pytest.raises(PipeError, match=message):
        _ = parse_pipe("helpdesk", PIPE.replace(*change))


def test_a_sign_in_header_is_refused() -> None:
    text = PIPE.replace("  auth:", "  headers: {Authorization: Bearer x}\n  auth:")
    with pytest.raises(PipeError, match="use client.auth"):
        _ = parse_pipe("helpdesk", text)


@pytest.mark.parametrize(
    "name", ["klaviyo", "shopify", "google_sheets_catalog", "veracore_east"]
)
def test_a_pipe_may_not_take_a_source_connector_or_connection_name(name: str) -> None:
    """Even a draft, which client.yaml does not list yet, would share that
    source's or connection's database file and state."""
    with pytest.raises(PipeError, match="toolkit source or connection"):
        _ = parse_pipe(name, PIPE)


def test_redact_hides_every_secret() -> None:
    assert redact("GET https://x/?key=abc failed: abc", ["abc"]) == (
        "GET https://x/?key=*** failed: ***"
    )


def test_redact_hides_a_secrets_url_encoded_spellings() -> None:
    secret = "ab+cd/ef=="
    assert redact("?k=ab%2Bcd%2Fef%3D%3D&j=ab%2Bcd/ef%3D%3D ab+cd/ef==", [secret]) == (
        "?k=***&j=*** ***"
    )
    assert redact("k=ab%2Bcd%2Fef%3D%3D", [secret]) == "k=***"


def test_redaction_covers_json_strings_before_they_reach_code_or_errors() -> None:
    secret = 'Café"\nmenu'
    for quoted in (r"Caf\u00e9\"\nmenu", r"Café\"\nmenu"):
        assert redact(quoted, [secret]) == "***"
        assert redact_bytes(quoted.encode(), [secret]) == b"***"


def test_redact_bytes_hides_every_spelling_of_a_secret() -> None:
    secret = "a b+c"
    assert redact_bytes(
        b'{"k": "a b+c", "q": "a+b%2Bc", "p": "a%20b%2Bc"}', [secret]
    ) == (b'{"k": "***", "q": "***", "p": "***"}')


def test_a_pipe_is_read_from_a_commit_and_nothing_uncommitted(tmp_path: Path) -> None:
    repo = client_repo(tmp_path)
    first = commit(repo, {"pipes/helpdesk.yaml": PIPE})
    _ = commit(repo, {"pipes/helpdesk.yaml": PIPE + "# second\n"})
    _ = (repo / "pipes" / "helpdesk.yaml").write_text("uncommitted")
    env = {"ANALYTICS_CLIENT_REPO": str(repo)}

    assert read_pipe_file(env, first, "helpdesk").text == PIPE
    assert read_pipe_file(env, "HEAD", "helpdesk").text.endswith("# second\n")
    assert read_pipe_file(env, first, "helpdesk").commit == first


def test_a_branch_names_the_draft(tmp_path: Path) -> None:
    repo = client_repo(tmp_path)
    _ = commit(repo, {"README.md": "x"})
    porcelain.branch_create(str(repo), "dipper/source-check/helpdesk")
    env = {"ANALYTICS_CLIENT_REPO": str(repo)}

    with pytest.raises(PipeFileError, match="has no pipes/helpdesk.yaml"):
        _ = read_pipe_file(env, "dipper/source-check/helpdesk", "helpdesk")


@pytest.mark.parametrize(
    ("env", "ref", "message"),
    [
        ({}, "HEAD", "needs ANALYTICS_CLIENT_REPO"),
        ({"ANALYTICS_CLIENT_REPO": "repo"}, "--all", "not a branch"),
        ({"ANALYTICS_CLIENT_REPO": "repo"}, "HEAD..main", "not a branch"),
        (
            {"ANALYTICS_CLIENT_REPO": "repo", "ANALYTICS_CLIENT_PIPES_FOLDER": "../x"},
            "HEAD",
            "folder inside",
        ),
    ],
)
def test_reading_refuses_unsafe_settings(
    tmp_path: Path, env: dict[str, str], ref: str, message: str
) -> None:
    repo = client_repo(tmp_path)
    _ = commit(repo, {"pipes/helpdesk.yaml": PIPE})
    found = {key: str(repo) if value == "repo" else value for key, value in env.items()}
    with pytest.raises(PipeFileError, match=message):
        _ = read_pipe_file(found, ref, "helpdesk")


def test_a_linked_pipe_file_is_refused(tmp_path: Path) -> None:
    repo = client_repo(tmp_path)
    (repo / "pipes").mkdir()
    (repo / "pipes" / "helpdesk.yaml").symlink_to("/etc/passwd")
    porcelain.add(str(repo), paths=[str(repo / "pipes" / "helpdesk.yaml")])
    _ = porcelain.commit(
        str(repo), message=b"link", author=b"Test <t@example.com>", sign=False
    )
    with pytest.raises(PipeFileError, match="plain file"):
        _ = read_pipe_file({"ANALYTICS_CLIENT_REPO": str(repo)}, "HEAD", "helpdesk")
