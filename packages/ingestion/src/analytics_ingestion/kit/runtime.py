"""Conventions every kit source shares: settings file and destination.

A source named ``<source>`` is enabled by listing it in client.yaml.
Its credentials and plain settings live in one JSON object at
``<secrets root>/<source>.json``. The local target loads
``<state root>/<source>/local/<source>.duckdb``, which local dbt attaches
(ADR 0029); development and production load the client's serving warehouse,
MotherDuck or Snowflake, as client.yaml's ``warehouse`` names (ADR 0031).
CI uses fixtures only.
"""

import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TypedDict, cast

import dlt
from analytics_client_config import load
from dlt.common.schema.typing import TLoaderReplaceStrategy
from dlt.pipeline.pipeline import Pipeline

STATE_ROOT = "/var/lib/analytics/ingestion"
SECRETS_ROOT = "/run/secrets/sources"
NAME = re.compile(r"[a-z][a-z0-9_]*")
IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _absolute(env: Mapping[str, str], name: str, default: str) -> Path:
    path = Path(env.get(name, "").strip() or default)
    if not path.is_absolute():
        raise ValueError(f"{name} must be an absolute path")
    return path


def settings_path(env: Mapping[str, str], source: str) -> Path:
    return _absolute(env, "ANALYTICS_SOURCE_SECRETS_ROOT", SECRETS_ROOT) / (
        f"{source}.json"
    )


def read_settings(env: Mapping[str, str], source: str) -> dict[str, object]:
    """Parse the source's settings file; errors name the file, never its content."""
    path = settings_path(env, source)
    try:
        value: object = json.loads(path.read_text())  # pyright: ignore[reportAny]
    except OSError:
        raise ValueError(f"{path} must be a readable settings file") from None
    except ValueError:
        raise ValueError(f"{path} must contain a JSON object") from None
    if not isinstance(value, dict):
        raise ValueError(f"{path} must contain a JSON object")
    return cast(dict[str, object], value)


def text(settings: Mapping[str, object], source: str, key: str) -> str:
    value = settings.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{source}.json must set {key} to a nonempty string")
    return value


def positive(settings: Mapping[str, object], source: str, key: str) -> int:
    value = settings.get(key)
    if type(value) is not int or value <= 0:
        raise ValueError(f"{source}.json must set {key} to a positive integer")
    return value


def mapping(settings: Mapping[str, object], source: str, key: str) -> dict[str, object]:
    value = settings.get(key)
    if not isinstance(value, dict):
        raise ValueError(f"{source}.json must set {key} to a JSON object")
    return cast(dict[str, object], value)


class _DestinationOptions(TypedDict, total=False):
    replace_strategy: TLoaderReplaceStrategy


@dataclass(frozen=True)
class Snowflake:
    """A Snowflake database, reached with key-pair authentication."""

    account: str
    user: str
    role: str
    database: str
    warehouse: str
    private_key_path: Path

    def credentials(self) -> dict[str, str]:
        return {
            "host": self.account,
            "username": self.user,
            "role": self.role,
            "database": self.database,
            "warehouse": self.warehouse,
            "private_key_path": str(self.private_key_path),
        }


@dataclass(frozen=True)
class MotherDuck:
    """A MotherDuck database; the access token is in the file at ``token_path``."""

    database: str
    token_path: Path

    def token(self) -> str:
        """The token, read when a load starts; errors never include it."""
        try:
            token = self.token_path.read_text().strip()
        except OSError:
            raise ValueError(
                f"MOTHERDUCK_TOKEN_PATH: {self.token_path} must be readable"
            ) from None
        if not token:
            raise ValueError(f"MOTHERDUCK_TOKEN_PATH: {self.token_path} is empty")
        return token


@dataclass(frozen=True)
class Target:
    """Where one source loads in this environment, and its dlt state directory."""

    source: str
    environment: str
    root: Path
    # None selects the local DuckDB file; otherwise client.yaml's warehouse.
    warehouse: Snowflake | MotherDuck | None = field(repr=False)

    @property
    def duckdb_path(self) -> Path:
        return self.root / f"{self.source}.duckdb"

    @property
    def identity(self) -> tuple[str, str]:
        """Destination identity for pipeline names that must not share state."""
        match self.warehouse:
            case None:
                return ("duckdb", str(self.duckdb_path))
            case Snowflake(account=account, database=database):
                return (account, database)
            case MotherDuck(database=database):
                return ("motherduck", database)

    def credential_files(self) -> list[tuple[str, Path]]:
        match self.warehouse:
            case None:
                return []
            case Snowflake(private_key_path=path):
                return [("SNOWFLAKE_PRIVATE_KEY_PATH", path)]
            case MotherDuck(token_path=path):
                return [("MOTHERDUCK_TOKEN_PATH", path)]

    def pipeline(
        self,
        name: str,
        dataset: str,
        *,
        replace_strategy: TLoaderReplaceStrategy | None = None,
    ) -> Pipeline:
        """Callers serialize runs of this pipeline (one exclusive-resource tag).

        ``replace_strategy`` sets how ``replace`` tables load; dlt's default
        applies when it is unset."""
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        # An explicit None would hide dlt's environment configuration.
        options: _DestinationOptions = {}
        if replace_strategy is not None:
            options["replace_strategy"] = replace_strategy
        match self.warehouse:
            case None:
                destination = dlt.destinations.duckdb(str(self.duckdb_path), **options)
            case Snowflake():
                destination = dlt.destinations.snowflake(
                    credentials=self.warehouse.credentials(), **options
                )
            case MotherDuck():
                destination = dlt.destinations.motherduck(
                    credentials={
                        "database": self.warehouse.database,
                        "password": self.warehouse.token(),
                    },
                    **options,
                )
        return dlt.pipeline(
            pipeline_name=name,
            pipelines_dir=str(self.root),
            destination=destination,
            dataset_name=dataset,
        )


def target(env: Mapping[str, str], source: str, *, local_only: bool = False) -> Target:
    """Validate the environment and destination before any source access.

    The local target loads a DuckDB file. Development and production load the
    warehouse client.yaml names, with that environment's credentials."""
    environment = env.get("ANALYTICS_ENVIRONMENT", "")
    if environment not in ("local", "development", "production"):
        raise ValueError(
            "ANALYTICS_ENVIRONMENT must be local, development or production; "
            "ci uses fixtures"
        )
    if local_only and environment != "local":
        raise ValueError(
            f"{source} runs only on the local target; remote loads need "
            "separate authority"
        )
    root = _absolute(env, "ANALYTICS_INGESTION_STATE_ROOT", STATE_ROOT)
    root = root / source / environment
    if environment == "local":
        return Target(source, environment, root, None)

    def required(name: str) -> str:
        value = env.get(name, "").strip()
        if not value:
            raise ValueError(f"Set {name}")
        return value

    def identifier(name: str) -> str:
        value = required(name)
        if not IDENTIFIER.fullmatch(value):
            raise ValueError(f"{name} must be an identifier")
        return value

    def file(name: str) -> Path:
        path = Path(required(name))
        if not path.is_absolute():
            raise ValueError(f"{name} must be an absolute path")
        return path

    if load(env).warehouse == "motherduck":
        return Target(
            source,
            environment,
            root,
            MotherDuck(
                identifier("MOTHERDUCK_DATABASE"), file("MOTHERDUCK_TOKEN_PATH")
            ),
        )
    key = file("SNOWFLAKE_PRIVATE_KEY_PATH")
    snowflake = Snowflake(
        account=required("SNOWFLAKE_ACCOUNT"),
        user=required("SNOWFLAKE_USER"),
        role=required("SNOWFLAKE_ROLE"),
        database=identifier("SNOWFLAKE_DATABASE"),
        warehouse=required("SNOWFLAKE_WAREHOUSE"),
        private_key_path=key,
    )
    return Target(source, environment, root, snowflake)


def readable(path: Path) -> bool:
    return path.is_file() and os.access(path, os.R_OK)
