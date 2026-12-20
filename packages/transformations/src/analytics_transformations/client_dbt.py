"""Run dbt with the client's settings from ``client.yaml``.

dbt cannot read ``client.yaml``, so ``analytics-dbt`` is a drop-in for ``dbt``:
it loads the client configuration (``ANALYTICS_CLIENT_CONFIG``, see
``analytics_client_config``), then replaces itself with dbt, passing every
argument through, with generated variables:

- ``ANALYTICS_ENABLED_SOURCES``: the enabled client.yaml source names,
  comma-separated and sorted, possibly empty;
- ``ANALYTICS_REPORTING_TIME_ZONE``: the client's reporting time zone;
- ``DBT_TARGET``: the profile output. ``ANALYTICS_ENVIRONMENT`` ``local`` and
  ``ci`` select ``local`` (DuckDB files); ``development`` and ``production``
  select the client's ``warehouse``, ``ducklake``, ``motherduck`` or
  ``snowflake``. That environment's credentials select its database;
- ``PGPASSWORD``: on DuckLake, the Postgres catalog password read from the
  file at ``DUCKLAKE_CATALOG_PASSWORD_PATH``. libpq reads it, so the password
  stays out of the profile's attach string, which DuckDB repeats in errors;
- ``MOTHERDUCK_TOKEN``: on MotherDuck, the access token read from the file
  at ``MOTHERDUCK_TOKEN_PATH``. DuckDB's MotherDuck extension reads it, so
  the token stays out of the profile's path, for the same reason.

The dbt project and profile read them with no default, so plain dbt fails. A
caller that sets any is refused: the file is the only source of these settings.
The exit code is dbt's.

``python -m analytics_transformations.client_dbt COMMAND...`` runs another
command that renders the dbt project, such as ``sqlfluff``, the same way.
"""

import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import NoReturn

from analytics_client_config import ENVIRONMENTS, ConfigError, load
from analytics_client_config.ducklake_storage import (
    DATA_PATH,
    Bucket,
    read_settings,
    storage_location,
)

ENABLED_SOURCES = "ANALYTICS_ENABLED_SOURCES"
REPORTING_TIME_ZONE = "ANALYTICS_REPORTING_TIME_ZONE"
TARGET = "DBT_TARGET"
CATALOG_PASSWORD = "PGPASSWORD"
MOTHERDUCK_TOKEN = "MOTHERDUCK_TOKEN"
GENERATED = (
    ENABLED_SOURCES,
    REPORTING_TIME_ZONE,
    TARGET,
    CATALOG_PASSWORD,
    MOTHERDUCK_TOKEN,
)


def _secret(env: Mapping[str, str], name: str) -> str:
    """The secret in the file that the variable ``name`` names; errors omit
    it."""
    value = env.get(name, "").strip()
    path = Path(value)
    if not value or not path.is_absolute():
        raise ConfigError(f"{name} must be an absolute path")
    try:
        secret = path.read_text().strip()
    except OSError:
        raise ConfigError(f"{name}: {path} must be readable") from None
    if not secret:
        raise ConfigError(f"{name}: {path} is empty")
    return secret


def dbt_env(env: Mapping[str, str]) -> dict[str, str]:
    """``env`` plus the variables generated from its client configuration.

    Raises ``ConfigError`` if the configuration does not load, if ``env``
    selects no environment or lacks the warehouse's secret file (the DuckLake
    catalog password or the MotherDuck token), or if ``env`` already sets a
    generated variable.
    """
    preset = [name for name in GENERATED if name in env]
    if preset:
        raise ConfigError(
            f"{', '.join(preset)} is generated from client.yaml; unset it and "
            "change client.yaml instead"
        )
    environment = env.get("ANALYTICS_ENVIRONMENT", "")
    if environment not in ENVIRONMENTS:
        raise ConfigError(
            f"ANALYTICS_ENVIRONMENT must be one of {', '.join(ENVIRONMENTS)}"
        )
    config = load(env)
    target = "local" if environment in ("local", "ci") else config.warehouse
    generated = {
        ENABLED_SOURCES: ",".join(config.sources.enabled),
        REPORTING_TIME_ZONE: config.reporting_time_zone,
        TARGET: target,
    }
    if target == "motherduck":
        generated[MOTHERDUCK_TOKEN] = _secret(env, "MOTHERDUCK_TOKEN_PATH")
    if target == "ducklake":
        generated[CATALOG_PASSWORD] = _secret(env, "DUCKLAKE_CATALOG_PASSWORD_PATH")
        # Parse-only tools render projects without opening the lake. The
        # connection plugin always validates the root before a live attach.
        location = storage_location(env) if env.get(DATA_PATH) else None
        if isinstance(location, Bucket):
            settings = read_settings(location)
            # dbt applies this prefix to its exceptions, events and log files.
            # The variables exist only in the dbt subprocess.
            generated.update(
                {
                    "DBT_ENV_SECRET_DUCKLAKE_ENDPOINT": settings.endpoint_url,
                    "DBT_ENV_SECRET_DUCKLAKE_HOST": settings.endpoint_url.split(
                        "://", 1
                    )[1],
                    "DBT_ENV_SECRET_DUCKLAKE_REGION": settings.region,
                    "DBT_ENV_SECRET_DUCKLAKE_ACCESS_ID": settings.access_key_id,
                    "DBT_ENV_SECRET_DUCKLAKE_KEY": settings.secret_access_key,
                }
            )
    return {**env, **generated}


def executable(name: str) -> str:
    """A console script installed beside this Python, such as ``dbt``."""
    return str(Path(sys.executable).with_name(name))


def exec_with_client_env(command: Sequence[str]) -> NoReturn:
    """Replace this process with ``command`` under the client settings."""
    if not command:
        raise SystemExit("Usage: python -m analytics_transformations.client_dbt CMD")
    try:
        env = dbt_env(os.environ)
    except ConfigError as error:
        print(f"analytics-dbt: {error}", file=sys.stderr)
        raise SystemExit(2) from None
    os.execvpe(command[0], list(command), env)


def main() -> NoReturn:
    """The ``analytics-dbt`` console script."""
    exec_with_client_env([executable("dbt"), *sys.argv[1:]])


if __name__ == "__main__":
    exec_with_client_env(sys.argv[1:])
