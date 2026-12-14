"""DuckLake storage settings shared by writers and dbt. Credentials stay in a file."""

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, cast

from analytics_client_config.reader import ConfigError

DATA_PATH = "DUCKLAKE_DATA_PATH"
SETTINGS_PATH = "DUCKLAKE_S3_SETTINGS_PATH"
# Every connection addresses the bucket this way, so one endpoint serves any provider.
URL_STYLE: Literal["path"] = "path"
# DuckLake Parquet data and delete files are immutable UUID-named objects, so
# pooled HTTP connections, HTTP metadata, Parquet footers, and cached external
# ranges can be reused across queries without per-read remote validation.
BUCKET_READ_SETTINGS: tuple[tuple[str, str], ...] = (
    ("httpfs_connection_caching", "true"),
    ("enable_http_metadata_cache", "true"),
    ("parquet_metadata_cache", "true"),
    ("validate_external_file_cache", "'NO_VALIDATION'"),
)
SETTINGS_FIELDS = ("endpoint_url", "region", "access_key_id", "secret_access_key")
BUCKET_ROOT = re.compile(
    r"s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/(?:[A-Za-z0-9_-][A-Za-z0-9._-]*/)+"
)
ENDPOINT = re.compile(r"https?://[A-Za-z0-9][A-Za-z0-9.-]*(?::[0-9]{1,5})?")


@dataclass(frozen=True)
class Bucket:
    uri: str
    settings_path: Path


def storage_location(env: Mapping[str, str]) -> Path | Bucket:
    value = env.get(DATA_PATH, "")
    if value.startswith("s3://"):
        if not BUCKET_ROOT.fullmatch(value):
            raise ConfigError(f"{DATA_PATH} must be a canonical s3://bucket/prefix/")
        path = Path(env.get(SETTINGS_PATH, ""))
        if not path.is_absolute():
            raise ConfigError(f"{SETTINGS_PATH} must be an absolute file path")
        return Bucket(value, path)
    folder = Path(value)
    if not folder.is_absolute():
        raise ConfigError(
            f"{DATA_PATH} must be an absolute path or s3://bucket/prefix/"
        )
    if "'" in value:
        raise ConfigError(f"{DATA_PATH} cannot contain a single quote")
    return folder


@dataclass(frozen=True, repr=False)
class S3Settings:
    endpoint_url: str
    region: str
    access_key_id: str = field(repr=False)
    secret_access_key: str = field(repr=False)


def read_settings(bucket: Bucket) -> S3Settings:
    """Read at connection time for rotation. Errors never echo a supplied value."""
    try:
        raw = cast(object, json.loads(bucket.settings_path.read_text()))
    except (OSError, ValueError):
        raise ConfigError(f"{SETTINGS_PATH} must name a readable JSON file") from None
    if not isinstance(raw, dict) or set(cast(dict[str, object], raw)) != set(
        SETTINGS_FIELDS
    ):
        raise ConfigError(f"{SETTINGS_PATH} requires {', '.join(SETTINGS_FIELDS)}")
    values = cast(dict[str, object], raw)

    def setting(name: str, pattern: re.Pattern[str]) -> str:
        value = values[name]
        if not isinstance(value, str) or not pattern.fullmatch(value):
            raise ConfigError(f"{SETTINGS_PATH} contains an invalid {name}")
        return value

    # The pinned dlt adapter renders these fields into a DuckDB secret statement.
    key = re.compile(r"[A-Za-z0-9/+=._~-]+")
    endpoint = setting("endpoint_url", ENDPOINT)
    if endpoint.startswith("http://") and not re.fullmatch(
        r"http://(?:localhost|127\.0\.0\.1|object-store)(?::[0-9]{1,5})?", endpoint
    ):
        raise ConfigError(
            f"{SETTINGS_PATH} endpoint_url requires HTTPS outside the local rehearsal"
        )
    return S3Settings(
        endpoint,
        setting("region", re.compile(r"[a-z0-9][a-z0-9-]*")),
        setting("access_key_id", key),
        setting("secret_access_key", key),
    )
