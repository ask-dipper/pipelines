"""Stream lake files and generation objects with independent storage identities."""

import shutil
from collections.abc import Generator, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, cast
from urllib.parse import urlsplit

from analytics_client_config.ducklake_storage import (
    DATA_PATH,
    SETTINGS_PATH,
    URL_STYLE,
    Bucket,
    read_settings,
    storage_location,
)
from boto3 import client
from boto3.exceptions import Boto3Error
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from analytics_ingestion.backup.archive import relative_key

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


# The variables a backup reads. contract.json lists them under ducklake_backup.
ARCHIVE_URI = "DUCKLAKE_BACKUP_URI"
ARCHIVE_SETTINGS_PATH = "DUCKLAKE_BACKUP_SETTINGS_PATH"
SCHEDULE = "DUCKLAKE_BACKUP_CRON"
RETENTION_DAYS = "DUCKLAKE_BACKUP_RETENTION_DAYS"
MAX_AGE_HOURS = "DUCKLAKE_BACKUP_MAX_AGE_HOURS"


class Store(Protocol):
    root: str

    def read(self, key: str, to: Path) -> None: ...
    def write(self, key: str, source: Path) -> None: ...


class ArchiveStore(Store, Protocol):
    def list_keys(self, prefix: str = "") -> Iterator[str]: ...
    def remove(self, key: str) -> None: ...


class Disk:
    def __init__(self, path: Path) -> None:
        self.folder = path.resolve()
        self.root = str(self.folder)

    def path(self, key: str) -> Path:
        path = self.folder / relative_key(key)
        if path.resolve() != path:
            raise ValueError("lake contains a symbolic link")
        return path

    def read(self, key: str, to: Path) -> None:
        shutil.copyfile(self.path(key), to)

    def write(self, key: str, source: Path) -> None:
        target = self.path(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as stream, source.open("rb") as data:
            shutil.copyfileobj(data, stream)


@contextmanager
def request(operation: str) -> Generator[None, None, None]:
    try:
        yield
    except (Boto3Error, BotoCoreError, ClientError, OSError):
        # Provider errors may echo credentials, full signed URLs or response bodies.
        raise OSError(
            f"object storage {operation} failed; check credentials and access"
        ) from None


class Objects:
    def __init__(self, location: Bucket) -> None:
        settings = read_settings(location)
        self.transfer = TransferConfig(
            use_threads=False, preferred_transfer_client="classic"
        )
        parsed = urlsplit(location.uri)
        self.bucket = parsed.netloc
        self.prefix = parsed.path.lstrip("/")
        self.root = location.uri
        self.identity = settings.access_key_id
        self.client = cast(
            "S3Client",
            client(
                "s3",
                config=Config(
                    s3={"addressing_style": URL_STYLE},
                    retries={"total_max_attempts": 3},
                ),
                endpoint_url=settings.endpoint_url,
                region_name=settings.region,
                aws_access_key_id=settings.access_key_id,
                aws_secret_access_key=settings.secret_access_key,
            ),
        )

    def read(self, key: str, to: Path) -> None:
        with request("download"):
            self.client.download_file(
                self.bucket,
                self.prefix + relative_key(key),
                str(to),
                Config=self.transfer,
            )

    def write(self, key: str, source: Path) -> None:
        with request("upload"):
            self.client.upload_file(
                str(source),
                self.bucket,
                self.prefix + relative_key(key),
                Config=self.transfer,
            )

    def list_keys(self, prefix: str = "") -> Iterator[str]:
        paginator = self.client.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=self.bucket, Prefix=self.prefix + prefix)
        with request("listing"):
            for page in pages:
                for item in page.get("Contents", []):
                    yield item.get("Key", "").removeprefix(self.prefix)

    def remove(self, key: str) -> None:
        with request("deletion"):
            self.client.delete_object(
                Bucket=self.bucket, Key=self.prefix + relative_key(key)
            )


def backup_store(env: Mapping[str, str]) -> Objects:
    location = storage_location(
        {
            DATA_PATH: env[ARCHIVE_URI],
            SETTINGS_PATH: env[ARCHIVE_SETTINGS_PATH],
        }
    )
    if not isinstance(location, Bucket):
        raise ValueError("backup destination requires a separate S3 bucket")
    return Objects(location)


def lake_store(env: Mapping[str, str], archive: Objects) -> Disk | Objects:
    source = storage_location(env)
    if isinstance(source, Path):
        return Disk(source)
    lake = Objects(source)
    if lake.bucket == archive.bucket or lake.identity == archive.identity:
        raise ValueError(
            "live and backup storage require separate buckets and identities"
        )
    return lake
