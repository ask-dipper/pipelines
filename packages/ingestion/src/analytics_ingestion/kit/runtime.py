"""Conventions every kit source shares: settings file and destination.

A source named ``<source>`` is enabled by listing it in client.yaml.
Its credentials and plain settings live in one JSON object at
``<secrets root>/<source>.json``. The local target loads
``<state root>/<source>/local/<source>.duckdb``, which local dbt attaches
(ADR 0029); development and production load the client's serving warehouse,
DuckLake or Snowflake, as client.yaml's ``warehouse`` names. A DuckLake
connection retries a commit that lost the race for the lake's next snapshot
to another writer (``DUCKLAKE_RETRIES``).
CI uses fixtures only.
"""

import hashlib
import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TypedDict, cast

import dlt
from analytics_client_config import (
    RUNTIME_ENVIRONMENTS,
    load,
    raw_dataset_name,
    raw_target_name,
)
from dlt.common.configuration.specs.connection_string_credentials import (
    ConnectionStringCredentials,
)
from dlt.common.schema.typing import TLoaderReplaceStrategy
from dlt.destinations.impl.duckdb.configuration import DuckDbCredentials
from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.progress import ProgressLog

STATE_ROOT = "/var/lib/analytics/ingestion"
SECRETS_ROOT = "/run/secrets/sources"
SECRETS_ROOT_VARIABLE = "ANALYTICS_SOURCE_SECRETS_ROOT"
CATALOG_PASSWORD_VARIABLE = "DUCKLAKE_CATALOG_PASSWORD_PATH"
NAME = re.compile(r"[a-z][a-z0-9_]*")
IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# The DuckLake attach name and Postgres metadata schema, shared with dbt.
LAKE = "lake"
# Loads, builds and checks that run together race for the catalog's next
# snapshot, and the loser retries. DuckLake's default of 10 tries at 1.5x gives
# up after about 11 s; these retry for at most about 4.4 minutes, waiting at
# most about 12.5 s at a time. A conflict on one table still fails at once
# (ADR 0064). The dbt profile's DuckLake target sets the same values, in
# packages/transformations/dbt/profiles.yml.
DUCKLAKE_RETRIES: dict[str, object] = {
    "ducklake_max_retry_count": 100,
    "ducklake_retry_wait_ms": 100,
    "ducklake_retry_backoff": 1.05,
}
# The CPU quota of this process's cgroup (v2), as Docker sets it.
CPU_MAX = Path("/sys/fs/cgroup/cpu.max")


def target_name(source: str) -> str:
    """State folder and local DuckDB file stem for ``source``."""
    return raw_target_name(source)


def dataset_name(source: str) -> str:
    """Raw warehouse schema for ``source``: ``raw_<source>`` or
    ``raw_<source>_<connection>``."""
    return raw_dataset_name(source)


def resource_tag(source: str) -> str:
    """The exclusive-resource tag of ``source``'s loads and upgrades."""
    return re.sub(r"[._]", "-", source)


def cpus(cpu_max: Path = CPU_MAX) -> int:
    """The CPUs this process may use: its container's quota where one is set.
    DuckDB counts the host's CPUs, and each thread holds its own buffers."""
    host = os.cpu_count() or 1
    try:
        quota, period = cpu_max.read_text().split()
    except (OSError, ValueError):
        return host
    if quota == "max":
        return host
    return max(1, min(host, int(quota) // int(period)))


def _duckdb_settings(root: Path) -> dict[str, object]:
    """DuckDB settings that keep a large load inside the run's memory: one
    thread per CPU, no insertion order to hold, and somewhere to spill. A
    DuckLake connection is in memory, so it has no spill directory of its own."""
    return {
        "threads": cpus(),
        "preserve_insertion_order": False,
        "temp_directory": str(root / "duckdb.tmp"),
    }


def _absolute(env: Mapping[str, str], name: str, default: str) -> Path:
    path = Path(env.get(name, "").strip() or default)
    if not path.is_absolute():
        raise ValueError(f"{name} must be an absolute path")
    return path


def state_root(env: Mapping[str, str]) -> Path:
    """Durable state folder of every source."""
    return _absolute(env, "ANALYTICS_INGESTION_STATE_ROOT", STATE_ROOT)


def settings_path(env: Mapping[str, str], source: str) -> Path:
    return _absolute(env, SECRETS_ROOT_VARIABLE, SECRETS_ROOT) / (f"{source}.json")


def read_settings(env: Mapping[str, str], source: str) -> dict[str, object]:
    """Parse the source's settings file; errors name the file, never its content."""
    path = settings_path(env, source)
    try:
        value: object = json.loads(path.read_text())  # pyright: ignore[reportAny]  # json.loads returns Any; the result is narrowed below.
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
class DuckLake:
    """A DuckLake: a Postgres catalog and Parquet files under ``data_path``.

    The catalog password is in the file at ``password_path``. dlt attaches the
    lake as ``lake`` with metadata schema ``lake``; dbt attaches it the same way.
    Both retry a commit that lost the race for the next snapshot, with
    ``DUCKLAKE_RETRIES``.
    """

    host: str
    port: int
    database: str
    user: str
    password_path: Path
    data_path: Path

    def password(self) -> str:
        """The password, read when a load starts; errors never include it."""
        try:
            password = self.password_path.read_text().strip()
        except OSError:
            raise ValueError(
                f"{CATALOG_PASSWORD_VARIABLE}: {self.password_path} must be readable"
            ) from None
        if not password:
            raise ValueError(
                f"{CATALOG_PASSWORD_VARIABLE}: {self.password_path} is empty"
            )
        return password

    def credentials(self) -> DuckLakeCredentials:
        """Credentials for dlt. The password goes to libpq through
        ``PGPASSWORD``, never into the attach string: DuckDB repeats that
        string in connection errors, which runs log."""
        os.environ["PGPASSWORD"] = self.password()
        catalog = ConnectionStringCredentials(
            {
                "drivername": "postgres",
                "host": self.host,
                "port": self.port,
                "database": self.database,
                "username": self.user,
            }
        )
        return DuckLakeCredentials(
            ducklake_name=LAKE, catalog=catalog, storage=self.data_path.as_uri()
        )


@dataclass(frozen=True)
class Target:
    """Where one source loads in this environment, and its dlt state directory."""

    source: str
    environment: str
    root: Path
    # None selects the local DuckDB file; otherwise client.yaml's warehouse.
    warehouse: Snowflake | DuckLake | None = field(repr=False)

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
            case DuckLake(host=host, port=port, database=database):
                return ("ducklake", f"{host}:{port}/{database}")

    def credential_files(self) -> list[tuple[str, Path]]:
        match self.warehouse:
            case None:
                return []
            case Snowflake(private_key_path=path):
                return [("SNOWFLAKE_PRIVATE_KEY_PATH", path)]
            case DuckLake(password_path=path):
                return [(CATALOG_PASSWORD_VARIABLE, path)]

    def pipeline_name(self, dataset: str, scope: str = "") -> str:
        """The dlt pipeline name, and so the state folder, of ``dataset`` in
        this environment and destination. ``scope`` names what else the state
        belongs to, such as an account, so a changed destination or account
        never resumes another's state."""
        key = "|".join((self.environment, *self.identity, dataset, scope))
        return f"{self.source}_{hashlib.sha256(key.encode()).hexdigest()[:24]}"

    def source_pipeline(
        self,
        dataset: str,
        *,
        scope: str = "",
        replace_strategy: TLoaderReplaceStrategy | None = None,
    ) -> Pipeline:
        """``pipeline`` under ``pipeline_name(dataset, scope)``."""
        return self.pipeline(
            self.pipeline_name(dataset, scope),
            dataset,
            replace_strategy=replace_strategy,
        )

    def pipeline(
        self,
        name: str,
        dataset: str,
        *,
        replace_strategy: TLoaderReplaceStrategy | None = None,
    ) -> Pipeline:
        """Callers serialize runs of this pipeline (one exclusive-resource tag)
        and the steps within a run (``kit.dagster.load_job``).

        ``replace_strategy`` sets how ``replace`` tables load; dlt's default
        applies when it is unset."""
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        return dlt.pipeline(
            pipeline_name=name,
            pipelines_dir=str(self.root),
            destination=self.destination(replace_strategy),
            dataset_name=dataset,
            progress=ProgressLog(),
        )

    def existing(
        self,
    ) -> (
        dlt.destinations.duckdb
        | dlt.destinations.snowflake
        | dlt.destinations.ducklake
        | None
    ):
        """``destination()`` for work that must find data, never make it: None
        on the local target until a load has made the DuckDB file, which
        opening would create. A warehouse always exists."""
        if self.warehouse is None and not self.duckdb_path.is_file():
            return None
        return self.destination()

    def destination(
        self, replace_strategy: TLoaderReplaceStrategy | None = None
    ) -> (
        dlt.destinations.duckdb | dlt.destinations.snowflake | dlt.destinations.ducklake
    ):
        """The dlt destination of this target. On the local target, opening
        it creates the DuckDB file when there is none; ``existing`` doesn't."""
        # An explicit None would hide dlt's environment configuration.
        options: _DestinationOptions = {}
        if replace_strategy is not None:
            options["replace_strategy"] = replace_strategy
        match self.warehouse:
            case None:
                credentials = DuckDbCredentials(
                    str(self.duckdb_path), global_config=_duckdb_settings(self.root)
                )
                return dlt.destinations.duckdb(credentials, **options)
            case Snowflake():
                return dlt.destinations.snowflake(
                    credentials=self.warehouse.credentials(), **options
                )
            case DuckLake():
                lake = self.warehouse.credentials()
                lake.global_config = {
                    **_duckdb_settings(self.root),
                    **DUCKLAKE_RETRIES,
                }
                return dlt.destinations.ducklake(credentials=lake, **options)


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ValueError(f"Set {name}")
    return value


def _identifier(env: Mapping[str, str], name: str) -> str:
    value = _required(env, name)
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f"{name} must be an identifier")
    return value


def _file(env: Mapping[str, str], name: str) -> Path:
    path = Path(_required(env, name))
    if not path.is_absolute():
        raise ValueError(f"{name} must be an absolute path")
    return path


def _port(env: Mapping[str, str], name: str) -> int:
    value = _required(env, name)
    if not value.isdigit() or not 0 < int(value) < 65536:
        raise ValueError(f"{name} must be a port number")
    return int(value)


def _ducklake(env: Mapping[str, str]) -> DuckLake:
    return DuckLake(
        host=_required(env, "DUCKLAKE_CATALOG_HOST"),
        port=_port(env, "DUCKLAKE_CATALOG_PORT"),
        database=_identifier(env, "DUCKLAKE_CATALOG_DATABASE"),
        user=_required(env, "DUCKLAKE_CATALOG_USER"),
        password_path=_file(env, CATALOG_PASSWORD_VARIABLE),
        data_path=_file(env, "DUCKLAKE_DATA_PATH"),
    )


def _snowflake(env: Mapping[str, str]) -> Snowflake:
    key = _file(env, "SNOWFLAKE_PRIVATE_KEY_PATH")
    return Snowflake(
        account=_required(env, "SNOWFLAKE_ACCOUNT"),
        user=_required(env, "SNOWFLAKE_USER"),
        role=_required(env, "SNOWFLAKE_ROLE"),
        database=_identifier(env, "SNOWFLAKE_DATABASE"),
        warehouse=_required(env, "SNOWFLAKE_WAREHOUSE"),
        private_key_path=key,
    )


def target(env: Mapping[str, str], source: str, *, local_only: bool = False) -> Target:
    """Validate the environment and destination before any source access.

    The local target loads a DuckDB file. Development and production load the
    warehouse client.yaml names, with that environment's credentials."""
    environment = env.get("ANALYTICS_ENVIRONMENT", "")
    if environment not in RUNTIME_ENVIRONMENTS:
        raise ValueError(
            "ANALYTICS_ENVIRONMENT must be local, development or production; "
            "ci uses fixtures"
        )
    if local_only and environment != "local":
        raise ValueError(
            f"{source} runs only on the local target; remote loads need "
            "separate authority"
        )
    root = state_root(env)
    root = root / source / environment
    if environment == "local":
        return Target(source, environment, root, None)
    if load(env).warehouse == "ducklake":
        return Target(source, environment, root, _ducklake(env))
    return Target(source, environment, root, _snowflake(env))


def readable(path: Path) -> bool:
    return path.is_file() and os.access(path, os.R_OK)
