"""The client's ``client.yaml`` (ADR 0030), as ingestion reads it.

``client_config()`` reads the file ``ANALYTICS_CLIENT_CONFIG`` names, or the
mounted ``/etc/analytics/client.yaml``. Errors name the file and the field.
Each definitions module reads it once at load; run-time resources read it again.
Option types come from ``analytics_client_config``; the few re-exported here
are the ones the Shopify modules import from this module.
"""

import os
from collections.abc import Mapping

from analytics_client_config import (
    ClientConfig,
    ConfigError,
    ShopifyCustomers,
    config_path,
    load,
)


def client_config() -> ClientConfig:
    return load(os.environ)


def not_listed(source: str, env: Mapping[str, str] | None = None) -> str:
    """The error for a run whose source client.yaml does not list; ``env``
    selects the file, by default the process environment."""
    path = config_path(os.environ if env is None else env)
    return f"{path}: sources.{source} is not listed"


__all__ = [
    "ClientConfig",
    "ConfigError",
    "ShopifyCustomers",
    "client_config",
    "not_listed",
]
