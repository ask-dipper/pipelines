"""Explicit runtime configuration, parsed before any source read or write.

Every Shopify source reads the store's credential from
``shopify.json`` in the source settings folder (``ANALYTICS_SOURCE_SECRETS_ROOT``).
Each source is its own kit target, with its own state folder, local raw file
and dataset ``raw_<source>`` (``kit.windowed.pipeline``).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from analytics_ingestion.kit.runtime import (
    target,
)
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.source_declaration import SETTINGS as SHOPIFY


@dataclass(frozen=True)
class ShopifyCredentials:
    shop_domain: str
    access_token: str = field(repr=False)


def credentials_from_env(env: Mapping[str, str], source: str) -> ShopifyCredentials:
    """The store's credential, once the environment and destination of
    ``source``, the kit target such as ``shopify_orders``, are checked. Fail
    on missing or inconsistent configuration; never fall back to production."""
    try:
        _ = target(env, source)
        values = SHOPIFY.read(env)
    except ValueError as error:
        raise ConfigurationError(str(error)) from None
    return ShopifyCredentials(
        text_value(values, "shop_domain"), text_value(values, "access_token")
    )
