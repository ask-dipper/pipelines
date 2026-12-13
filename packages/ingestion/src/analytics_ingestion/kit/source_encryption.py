"""One encrypted JSON settings object per connector or named connection (ADR 0091)."""

from pathlib import Path
from stat import S_ISREG

from cryptography.exceptions import InvalidTag, UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from joserfc import jwe
from joserfc.errors import JoseError
from joserfc.jwk import RSAKey
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

KEY_PATH = "ANALYTICS_SOURCE_KEY_PATH"
PUBLIC_KEY = "source-settings.pub"
HEADER = {"typ": "source-settings-v1+jwe", "alg": "RSA-OAEP-256", "enc": "A256GCM"}
ALGORITHMS = (HEADER["alg"], HEADER["enc"])
# A 48 KiB payload fits the JOSE reader's 64 KiB encoded ciphertext limit.
MAX_PAYLOAD = 48 * 1024
KEY_BITS = (3072, 4096)
OBJECT = TypeAdapter(
    dict[str, object], config=ConfigDict(strict=True, hide_input_in_errors=True)
)


def encryption_contract() -> dict[str, object]:
    """The wire format a writer can use with this release."""
    return {
        "format": "compact-jwe-v1",
        "public_key": PUBLIC_KEY,
        "rsa_bits": list(KEY_BITS),
        "protected": HEADER,
        "max_payload_bytes": MAX_PAYLOAD,
        "pipe_hosts": "required-for-client-pipes",
    }


class Payload(BaseModel):
    """Authenticate the name and, for a custom pipe, its confirmed destinations."""

    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)
    file: str
    settings: dict[str, object] = Field(repr=False)
    pipe_hosts: list[str] | None = Field(default=None, min_length=1, repr=False)


def private_key(path: Path, folder: Path) -> RSAKey:
    """Read only a separate, restricted RSA private key, never a settings file."""
    try:
        info = path.lstat()
        if (
            not path.is_absolute()
            or path.resolve().is_relative_to(folder.resolve())
            or not S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_mode & 0o777 not in (0o400, 0o600)
        ):
            raise ValueError
        raw = load_pem_private_key(path.read_bytes(), password=None)
        if not isinstance(raw, RSAPrivateKey) or raw.key_size not in KEY_BITS:
            raise ValueError
        return RSAKey.import_key(raw)
    except (OSError, ValueError, TypeError, UnsupportedAlgorithm, JoseError):
        raise ValueError(
            f"{KEY_PATH} must point outside the settings directory to a private "
            "3072- or 4096-bit RSA key readable only by ingestion"
        ) from None


def _open(file: str, compact: str, key: RSAKey) -> Payload:
    try:
        message = jwe.decrypt_compact(compact, key, algorithms=ALGORITHMS)
        if (
            message.protected != HEADER
            or message.plaintext is None
            or len(message.plaintext) > MAX_PAYLOAD
        ):
            raise ValueError
        payload = Payload.model_validate_json(message.plaintext)
        if payload.file != file:
            raise ValueError
        return payload
    except (JoseError, InvalidTag, ValueError, TypeError, KeyError, OverflowError):
        raise ValueError(f"{file}: cannot authenticate encrypted settings") from None


def _object(path: Path) -> dict[str, object]:
    try:
        if not S_ISREG(path.lstat().st_mode):
            raise OSError
        return OBJECT.validate_json(path.read_bytes())
    except OSError:
        raise ValueError(f"{path} must be a readable settings file") from None
    except ValueError:
        raise ValueError(f"{path} must contain a JSON object") from None


def read_file(path: Path, key_path: str) -> Payload:
    """An encrypted directory never accepts cleartext, even with a missing key."""
    value = _object(path)
    public = path.parent / PUBLIC_KEY
    if not key_path:
        if "$jwe" in value or public.exists() or public.is_symlink():
            raise ValueError(f"{path.name}: encrypted settings require {KEY_PATH}")
        # Operators may also mount plain JSON directly from their secret manager.
        return Payload(file=path.name, settings=value)
    if "$jwe" not in value:
        raise ValueError(f"{path.name}: encrypted settings required")
    key = private_key(Path(key_path), path.parent)
    check_marker(public, key)
    return unseal(path.name, value, key)


def check_marker(public: Path, key: RSAKey) -> None:
    """The public recipient in the directory must match the mounted key."""
    try:
        info = public.lstat()
        if (
            not S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_mode & 0o022
            or info.st_size > 4096
            or public.read_bytes() != key.as_pem()
        ):
            raise ValueError
    except (OSError, ValueError):
        raise ValueError(f"{PUBLIC_KEY} must match {KEY_PATH}") from None


def unseal(file: str, value: dict[str, object], key: RSAKey) -> Payload:
    """Read exactly one encrypted object, including during offline verification."""
    compact = value.get("$jwe")
    if len(value) != 1 or not isinstance(compact, str):
        raise ValueError(f"{file}: encrypted settings required")
    return _open(file, compact, key)


def read_staged(path: Path, key: RSAKey) -> Payload:
    """Verify a complete file before the offline tool publishes its marker."""
    return unseal(path.name, _object(path), key)
