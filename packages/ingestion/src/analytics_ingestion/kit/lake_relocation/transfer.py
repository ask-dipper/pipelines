"""Copy immutable lake files and verify the complete target on every retry."""

import logging
import os
import shutil
import time
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING
from uuid import uuid4

from botocore.exceptions import ClientError

from analytics_ingestion.backup.archive import digest, relative_key
from analytics_ingestion.backup.store import Disk, Objects, request

if TYPE_CHECKING:
    from mypy_boto3_s3.type_defs import CompletedPartTypeDef


type Location = Disk | Objects
LOG = logging.getLogger(__name__)
PART = 32 * 1024 * 1024


@dataclass
class Counts:
    copied: int = 0
    reused: int = 0
    bytes: int = 0
    transfer_seconds: float = 0
    verify_seconds: float = 0


def exists(store: Location, key: str) -> bool:
    if isinstance(store, Disk):
        return store.path(key).is_file()
    with request("check destination"):
        try:
            store.client.head_object(
                Bucket=store.bucket, Key=store.prefix + relative_key(key)
            )
        except ClientError as error:
            if error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 404:
                return False
            raise
        return True


@contextmanager
def local(store: Location, key: str, scratch: Path) -> Generator[Path, None, None]:
    if isinstance(store, Disk):
        yield store.path(key)
    else:
        try:
            store.read(key, scratch)
            yield scratch
        finally:
            scratch.unlink(missing_ok=True)


def put_disk(store: Disk, key: str, data: Path) -> None:
    target = store.path(key)
    target.parent.mkdir(parents=True, exist_ok=True)
    # Created as the lake's writer creates a file, with the process's umask:
    # a temporary file is private to its owner, and a reader outside the
    # stack reads the volume as another user.
    part = target.parent / f".relocate-{uuid4().hex}"
    try:
        with part.open("xb") as copy:
            with data.open("rb") as content:
                shutil.copyfileobj(content, copy, length=1024 * 1024)
            copy.flush()
            os.fsync(copy.fileno())
        os.link(part, target)
    finally:
        part.unlink(missing_ok=True)


def put_bucket(store: Objects, key: str, data: Path) -> None:
    path = store.prefix + relative_key(key)
    with request("create destination"), data.open("rb") as content:
        if data.stat().st_size <= PART:
            store.client.put_object(
                Bucket=store.bucket, Key=path, Body=content, IfNoneMatch="*"
            )
            return
        upload = store.client.create_multipart_upload(Bucket=store.bucket, Key=path)[
            "UploadId"
        ]
        try:
            parts: list[CompletedPartTypeDef] = []
            size = max(PART, (data.stat().st_size + 9999) // 10000)
            while block := content.read(size):
                number = len(parts) + 1
                part = store.client.upload_part(
                    Bucket=store.bucket,
                    Key=path,
                    UploadId=upload,
                    PartNumber=number,
                    Body=block,
                )
                parts.append({"PartNumber": number, "ETag": part["ETag"]})
            store.client.complete_multipart_upload(
                Bucket=store.bucket,
                Key=path,
                UploadId=upload,
                MultipartUpload={"Parts": parts},
                IfNoneMatch="*",
            )
        except BaseException:
            store.client.abort_multipart_upload(
                Bucket=store.bucket, Key=path, UploadId=upload
            )
            raise


def required_space(target: Disk, paths: Mapping[str, int]) -> int:
    return sum(size for key, size in paths.items() if not exists(target, key))


def copy_inventory(
    source: Location,
    target: Location,
    paths: Mapping[str, int],
    reader: Location | None = None,
) -> Counts:
    if isinstance(target, Disk):
        needed = required_space(target, paths)
        LOG.info("rollback_required_free_bytes=%d", needed)
        if shutil.disk_usage(target.folder).free < needed:
            raise OSError(
                f"rollback requires {needed} free bytes on the original volume"
            )
    counts = Counts()
    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        copier = Copier(source, target, reader or target, counts)
        for key, size in paths.items():
            copier.copy_file(key, size, work)
            counts.bytes += size
            files = counts.reused + counts.copied
            if files % 32 == 0 or files == len(paths):
                LOG.info(
                    "Verified %d/%d files, %d bytes", files, len(paths), counts.bytes
                )
    if isinstance(target, Disk):
        sync_directories(target, paths)
    LOG.info(
        "transfer_seconds=%.2f verify_seconds=%.2f",
        counts.transfer_seconds,
        counts.verify_seconds,
    )
    return counts


def sync_directories(target: Disk, paths: Mapping[str, int]) -> None:
    directories = {target.folder}
    for key in paths:
        parent = target.path(key).parent
        while parent != target.folder:
            directories.add(parent)
            parent = parent.parent
    for directory in sorted(directories, key=lambda p: len(p.parts), reverse=True):
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


@dataclass
class Copier:
    source: Location
    target: Location
    reader: Location
    counts: Counts

    def copy_file(self, key: str, size: int, work: Path) -> None:
        start = time.monotonic()
        with local(self.source, key, work / "source") as data:
            self.counts.transfer_seconds += time.monotonic() - start
            verify = time.monotonic()
            check = digest(data)
            if check["size"] != size:
                raise ValueError(f"catalog size mismatch for {key}")
            self.counts.verify_seconds += time.monotonic() - verify
            if exists(self.target, key):
                self.counts.reused += 1
            else:
                transfer = time.monotonic()
                if isinstance(self.target, Disk):
                    put_disk(self.target, key, data)
                else:
                    put_bucket(self.target, key, data)
                self.counts.copied += 1
                self.counts.transfer_seconds += time.monotonic() - transfer
            verify = time.monotonic()
            with local(self.reader, key, work / "target") as copied:
                if digest(copied) != check:
                    raise ValueError(f"destination file conflict for {key}")
            self.counts.verify_seconds += time.monotonic() - verify
