"""Admin API version, shop identity, pagination and search shared by Shopify sources."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

API_VERSION = "2026-10"

PAGE_INFO = "pageInfo { hasNextPage endCursor }"

SHOP_IDENTITY = (
    "query { shop { id myshopifyDomain } currentAppInstallation { "
    "accessScopes { handle } } }"
)


WindowField = Literal["updated_at", "created_at"]


def format_instant(value: datetime) -> str:
    """Render an aware instant as UTC with second precision and a Z suffix."""
    if value.tzinfo is None:
        raise ValueError("Source instants must be timezone-aware")
    utc = value.astimezone(UTC)
    if utc.microsecond:
        raise ValueError("Source window bounds must be whole seconds")
    return utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def search_window(field: WindowField, start: datetime, end: datetime) -> str:
    """Quoted half-open search; unquoted ISO colons change Shopify parsing."""
    lower, upper = format_instant(start), format_instant(end)
    if end <= start:
        raise ValueError("Source window end must follow its start")
    return f'{field}:>="{lower}" {field}:<"{upper}"'
