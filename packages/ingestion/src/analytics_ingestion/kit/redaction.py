"""Remove known credentials from messages that leave ingestion."""

import json
from collections.abc import Sequence
from urllib.parse import quote, quote_plus

from requests import PreparedRequest, Request


def _spellings(secrets: Sequence[str]) -> list[str]:
    """Raw, JSON, URL and form spellings, replacing the longest match first."""
    found = {
        spelling
        for secret in secrets
        if secret
        for spelling in (
            secret,
            json.dumps(secret)[1:-1],
            json.dumps(secret, ensure_ascii=False)[1:-1],
            quote(secret),
            quote(secret, safe=""),
            quote_plus(secret),
        )
    }
    return sorted(found, key=len, reverse=True)


def redact(text: str, secrets: Sequence[str]) -> str:
    """``text`` with every secret replaced, also where a URL quotes it."""
    for spelling in _spellings(secrets):
        text = text.replace(spelling, "***")
    return text


def redact_bytes(body: bytes, secrets: Sequence[str]) -> bytes:
    """``body`` with every secret's UTF-8 spellings replaced, for a response
    read as bytes."""
    for spelling in _spellings(secrets):
        body = body.replace(spelling.encode(), b"***")
    return body


def redact_request(message: str, request: PreparedRequest | Request | None) -> str:
    """Mask the authentication header and its value when a source echoes it."""
    if request is None:
        return message
    hidden: list[str] = []
    for name, value in request.headers.items():
        if name.lower() not in ("authorization", "access-token") or not value:
            continue
        text = value.decode(errors="replace") if isinstance(value, bytes) else value
        hidden.append(text)
        if name.lower() == "authorization":
            hidden.append(text.partition(" ")[2].strip())
    return redact(message, hidden)
