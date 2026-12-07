"""The portable record of one completed DuckLake backup."""

import hashlib
from datetime import datetime
from pathlib import Path
from typing import Literal, TypedDict
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, field_validator


def relative_key(value: str) -> str:
    if any(part in ("", ".", "..") for part in value.split("/")) or any(
        ch in value for ch in ("\\", "\x00")
    ):
        raise ValueError("expected a canonical relative file name")
    return value


class Fingerprint(TypedDict):
    size: int
    sha256: str


def digest(path: Path) -> Fingerprint:
    with path.open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"size": path.stat().st_size, "sha256": checksum}


class Entry(BaseModel):
    key: str
    size: int = Field(ge=0)
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")

    _path = field_validator("key")(relative_key)

    def verify(self, path: Path) -> None:
        if digest(path) != {"size": self.size, "sha256": self.sha256}:
            raise ValueError(f"backup checksum mismatch for {self.key}")


class Manifest(BaseModel):
    format: Literal[1] = 1
    generation: UUID
    captured: AwareDatetime
    snapshot: int
    source: str
    versions: dict[str, str]
    catalog: Entry
    files: list[Entry]


class Completed(BaseModel):
    generation: UUID
    captured: datetime
    manifest: Entry
