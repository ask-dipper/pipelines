"""Prepare an offline, encrypted copy of a source settings directory (ADR 0091)."""

import json
import os
import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from stat import S_ISREG
from tempfile import NamedTemporaryFile

from joserfc import jwe
from joserfc.errors import JoseError
from joserfc.jwk import RSAKey

from analytics_ingestion.client_pipes.pipe import pipe_hosts
from analytics_ingestion.kit.source_encryption import (
    ALGORITHMS,
    HEADER,
    MAX_PAYLOAD,
    PUBLIC_KEY,
    Payload,
    check_marker,
    private_key,
    read_file,
    read_staged,
)


def _private(folder: Path) -> None:
    if (
        folder.is_symlink()
        or not folder.is_dir()
        or folder.stat().st_mode & 0o777 != 0o700
    ):
        raise ValueError("use a separate private directory with mode 0700")


def _publish(path: Path, data: bytes) -> None:
    """A complete owner-only file, or no change if the destination exists."""
    with NamedTemporaryFile(dir=path.parent) as staged:
        _ = staged.write(data)
        staged.flush()
        os.fsync(staged.fileno())
        path.hardlink_to(staged.name)


def _create_key(path: Path) -> None:
    _private(path.parent)
    if path.exists() or path.is_symlink():
        raise ValueError("the private key already exists")
    key = RSAKey.generate_key(3072)
    _publish(path, key.as_pem(private=True))


def _regular(path: Path) -> None:
    info = path.lstat()
    if not S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError(f"{path.name}: expected an unlinked regular file")


def _files(source: Path, output: Path) -> list[Path]:
    _private(output)
    if (
        source.is_symlink()
        or not source.is_dir()
        or source.resolve().is_relative_to(output.resolve())
        or output.resolve().is_relative_to(source.resolve())
    ):
        raise ValueError("use separate, non-overlapping directories")
    # glob() silently skips unreadable folders. Never publish one as empty.
    files = sorted(path for path in source.iterdir() if path.name.endswith(".json"))
    for path in files:
        _regular(path)
        if not re.fullmatch(r"[a-z][a-z0-9_]*\.json", path.name):
            raise ValueError("unexpected source settings filename")
    expected = {file.name for file in files}
    current = {file.name for file in output.iterdir()}
    if current - expected - {PUBLIC_KEY}:
        raise ValueError("unexpected files in output, use a fresh directory")
    if PUBLIC_KEY in current and expected - current:
        raise ValueError("published directory differs, use a fresh directory")
    return files


def _approvals(path: Path | None, files: list[Path]) -> dict[str, list[str]]:
    """Take explicit operator approvals, never infer consent from a running pipe."""
    if path is None:
        return {}
    _regular(path)
    try:
        with path.open("rb") as stream:
            supplied: dict[str, object] = tomllib.load(stream)
        entries = {
            f"{name}.json": sorted(pipe_hosts(hosts))
            for name, hosts in supplied.items()
        }
    except ValueError:
        raise ValueError("invalid pipe host approval file") from None
    if not entries or entries.keys() - {file.name for file in files}:
        raise ValueError("pipe host approvals must name existing settings files")
    return entries


def _approved(payload: Payload, hosts: list[str] | None) -> Payload:
    if hosts is None:
        return payload
    if payload.pipe_hosts is None:
        return payload.model_copy(update={"pipe_hosts": hosts})
    if set(payload.pipe_hosts) != set(hosts):
        raise ValueError(f"{payload.file}: rotation cannot change approved hosts")
    return payload


def _payload(value: Payload) -> bytes:
    try:
        data = json.dumps(
            value.model_dump(exclude_none=True),
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    except (ValueError, TypeError):
        raise ValueError(f"{value.file}: invalid JSON settings") from None
    if len(data) > MAX_PAYLOAD:
        raise ValueError(f"{value.file}: payload exceeds 48 KiB")
    return data


def _copy(path: Path, value: Payload, key: RSAKey) -> None:
    payload = _payload(value)
    if not path.exists():
        public = RSAKey.import_key(key.as_pem())
        compact = jwe.encrypt_compact(HEADER, payload, public, algorithms=ALGORITHMS)
        _publish(path, json.dumps({"$jwe": compact}).encode())
    _regular(path)
    if path.stat().st_mode & 0o077:
        raise ValueError(f"{path.name}: expected a private output file")
    if _payload(read_staged(path, key)) != payload:
        raise ValueError(f"{path.name} differs, use a fresh directory")


@dataclass(frozen=True)
class Existing:
    folder: Path
    previous_key: str
    approvals: Path | None


def _prepare(existing: Existing, output: Path, recipient: Path) -> None:
    source, previous = existing.folder, existing.previous_key
    files = _files(source, output)
    hosts = _approvals(existing.approvals, files)
    key = private_key(recipient, output)
    if recipient.resolve().is_relative_to(source.resolve()):
        raise ValueError("keep the private key separate from source settings")
    if previous:
        check_marker(source / PUBLIC_KEY, private_key(Path(previous), source))
    elif (source / PUBLIC_KEY).exists():
        raise ValueError("supply the previous key to rotate encrypted settings")
    marker = output / PUBLIC_KEY
    if marker.exists():
        check_marker(marker, key)
    for path in files:
        value = _approved(read_file(path, previous), hosts.get(path.name))
        _copy(output / path.name, value, key)
    if not marker.exists():
        _publish(marker, key.as_pem())
    check_marker(marker, key)


def main(argv: list[str]) -> None:
    """Accept paths only. Neither secret values nor key material go through argv."""
    try:
        approvals = None
        if argv[:1] == ["prepare"] and argv[-2:-1] == ["--pipe-hosts"]:
            approvals = Path(argv[-1])
            argv = argv[:-2]
        match argv:
            case ["create-key", path]:
                _create_key(Path(path))
            case ["prepare", source, output, key, *old] if (
                len(old) <= 1 and "--pipe-hosts" not in old
            ):
                previous = old[0] if old else ""
                existing = Existing(Path(source), previous, approvals)
                _prepare(existing, Path(output), Path(key))
            case _:
                raise SystemExit(
                    "use create-key FILE or prepare OLD NEW KEY [OLD_KEY] "
                    "[--pipe-hosts FILE]"
                )
    except ValueError as error:
        raise SystemExit(str(error)) from None
    except (OSError, JoseError):
        raise SystemExit("could not prepare source settings; check mounts") from None


if __name__ == "__main__":
    main(sys.argv[1:])
