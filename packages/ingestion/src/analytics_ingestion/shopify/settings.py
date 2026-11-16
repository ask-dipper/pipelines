"""Explicit runtime configuration, parsed before any source read or write.

Every Shopify source reads the store's credential from
``shopify.json`` in the source settings folder (``ANALYTICS_SOURCE_SECRETS_ROOT``).
Each source is its own kit target, with its own state folder, local raw file
and dataset: ``<SOURCE>_DATASET``, by default ``<SOURCE>_RAW``, such as
``SHOPIFY_ORDERS_DATASET`` and ``SHOPIFY_ORDERS_RAW``. dbt sources read the
same variables with the same defaults.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from analytics_ingestion.kit.runtime import IDENTIFIER, Target, settings_path, target
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.jsonvalue import load_object

# The settings file's name; the file serves every Shopify source.
SETTINGS_NAME = "shopify"
_DOMAIN = re.compile(r"[a-z0-9][a-z0-9-]*\.myshopify\.com")


@dataclass(frozen=True)
class ShopifyCredentials:
    shop_domain: str
    access_token: str = field(repr=False)


@dataclass(frozen=True)
class Settings:
    credentials: ShopifyCredentials
    dataset: str
    target: Target

    @property
    def environment(self) -> str:
        return self.target.environment

    @property
    def shop_handle(self) -> str:
        return self.credentials.shop_domain.removesuffix(".myshopify.com")


def read_credentials(path: Path) -> ShopifyCredentials:
    """Errors name the file, never its content."""
    try:
        raw = path.read_bytes()
    except OSError:
        raise ConfigurationError(f"{path} is unreadable") from None
    if not raw.strip():
        raise ConfigurationError(f"{path} is empty")
    data = load_object(raw, str(path))
    domain = data.get("shop_domain")
    token = data.get("access_token")
    if not isinstance(domain, str) or not _DOMAIN.fullmatch(domain):
        raise ConfigurationError("Credential shop_domain must be <shop>.myshopify.com")
    if not isinstance(token, str) or len(token) < 20:
        raise ConfigurationError("Credential access_token is missing")
    return ShopifyCredentials(domain, token)


def settings_from_env(env: Mapping[str, str], source: str) -> Settings:
    """Fail on missing or inconsistent configuration; never fall back to production.

    ``source`` names the kit target, such as ``shopify_orders``, and the
    dataset variable; no other source's variable is read.
    """
    try:
        selected = target(env, source)
        path = settings_path(env, SETTINGS_NAME)
    except ValueError as error:
        raise ConfigurationError(str(error)) from None
    credentials = read_credentials(path)
    variable = f"{source.upper()}_DATASET"
    dataset = env.get(variable, f"{source.upper()}_RAW")
    if not IDENTIFIER.fullmatch(dataset):
        raise ConfigurationError(f"{variable} must be an identifier")
    return Settings(credentials, dataset, selected)
