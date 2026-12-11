"""Check the reader policy on one synthetic object inside the new benchmark prefix."""

import os
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, cast
from urllib.parse import urlsplit

import boto3
from analytics_client_config.ducklake_storage import (
    URL_STYLE,
    Bucket,
    read_settings,
    storage_location,
)
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


def client(location: Bucket) -> "S3Client":
    settings = read_settings(location)
    return cast(
        "S3Client",
        boto3.client(
            "s3",
            endpoint_url=settings.endpoint_url,
            region_name=settings.region,
            aws_access_key_id=settings.access_key_id,
            aws_secret_access_key=settings.secret_access_key,
            config=Config(s3={"addressing_style": URL_STYLE}),
        ),
    )


def denied(operation: Callable[[], object]) -> None:
    try:
        operation()
    except ClientError as error:
        if error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 403:
            return
        raise RuntimeError(
            "Unexpected S3 response testing reader permissions"
        ) from None
    raise RuntimeError("Reader identity can change benchmark objects")


def main() -> None:
    location = storage_location(os.environ)
    assert isinstance(location, Bucket)
    url = urlsplit(location.uri)
    prefix = url.path.lstrip("/")
    key = prefix + "reader-permission-probe"
    writer = client(location)
    reader = client(Bucket(location.uri, Path("/run/secrets/lake_reader")))
    writer.put_object(Bucket=url.netloc, Key=key, Body=b"fixture")
    try:
        listed = reader.list_objects_v2(Bucket=url.netloc, Prefix=key)
        assert any(row.get("Key") == key for row in listed.get("Contents", []))
        assert (
            reader.get_object(Bucket=url.netloc, Key=key)["Body"].read() == b"fixture"
        )
        denied(lambda: reader.put_object(Bucket=url.netloc, Key=key, Body=b"fixture"))
        denied(lambda: reader.delete_object(Bucket=url.netloc, Key=key))
    finally:
        writer.delete_object(Bucket=url.netloc, Key=key)


if __name__ == "__main__":
    try:
        main()
    except (
        AssertionError,
        BotoCoreError,
        ClientError,
        ValueError,
        OSError,
        RuntimeError,
    ):
        raise SystemExit(
            "Reader permission check failed; check the two identities and policy."
        ) from None
    print("Reader listed and read the fixture. The provider denied put and delete.")
