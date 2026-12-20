"""A MotherDuck serving target for loads (ADR 0096)."""

import os
from pathlib import Path
from typing import cast

import pytest
from dlt.destinations.impl.motherduck.configuration import MotherDuckCredentials

from analytics_ingestion.kit.runtime import MotherDuck, target
from tests.test_kit import SNOWFLAKE, serving


def motherduck(root: Path) -> dict[str, str]:
    """A development environment on MotherDuck, with a token file."""
    token = root / "motherduck_token"
    _ = token.write_text("md-s3cr3t-token\n")
    return serving(root, "motherduck") | {
        "MOTHERDUCK_DATABASE": "brand_development",
        "MOTHERDUCK_TOKEN_PATH": str(token),
    }


def test_remote_target_loads_motherduck_when_client_yaml_names_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
    env = motherduck(tmp_path) | SNOWFLAKE
    remote = target(env, "fixture")
    assert remote.warehouse == MotherDuck(
        database="brand_development", token_path=tmp_path / "motherduck_token"
    )
    assert remote.identity == ("motherduck", "brand_development")
    assert remote.credential_files() == [
        ("MOTHERDUCK_TOKEN_PATH", tmp_path / "motherduck_token")
    ]
    assert "s3cr3t" not in repr(remote)
    assert remote.existing() is not None
    destination = remote.pipeline("fixture", "raw_fixture").destination
    assert destination.destination_type == "dlt.destinations.motherduck"
    credentials = cast(object, destination.config_params["credentials"])
    assert isinstance(credentials, MotherDuckCredentials)
    assert credentials.database == "brand_development"
    # The token reaches DuckDB through the environment, never the connection
    # string, which DuckDB repeats in errors.
    assert credentials.password is None
    assert "s3cr3t" not in credentials.to_native_representation()
    assert os.environ["MOTHERDUCK_TOKEN"] == "md-s3cr3t-token"


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"MOTHERDUCK_DATABASE": ""}, "Set MOTHERDUCK_DATABASE"),
        ({"MOTHERDUCK_DATABASE": "md:other?x=1"}, "MOTHERDUCK_DATABASE must be"),
        ({"MOTHERDUCK_TOKEN_PATH": "token"}, "MOTHERDUCK_TOKEN_PATH must be"),
    ],
)
def test_motherduck_settings_are_checked_before_any_load(
    tmp_path: Path, change: dict[str, str], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _ = target(motherduck(tmp_path) | change, "fixture")


def test_an_unreadable_motherduck_token_names_its_file_only(tmp_path: Path) -> None:
    env = motherduck(tmp_path)
    (tmp_path / "motherduck_token").write_text("\n")
    with pytest.raises(ValueError, match="MOTHERDUCK_TOKEN_PATH: .* is empty"):
        _ = target(env, "fixture").destination()
