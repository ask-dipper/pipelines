"""Discount runtime configuration: its own kit source, sharing the shop."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import replace

from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.settings import Settings, settings_from_env

DEFAULT_DISCOUNTS_DATASET = "SHOPIFY_DISCOUNTS_RAW"
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def discount_settings_from_env(env: Mapping[str, str]) -> Settings:
    """Settings for the discount pipeline.

    It reads the store's shopify.json, like orders, and is its own kit source:
    its own state folder, local raw file and dataset.
    """
    dataset = env.get("SHOPIFY_DISCOUNTS_DATASET", DEFAULT_DISCOUNTS_DATASET)
    if not _IDENTIFIER.fullmatch(dataset):
        raise ConfigurationError("SHOPIFY_DISCOUNTS_DATASET must be an identifier")
    return replace(settings_from_env(env, source="shopify_discounts"), dataset=dataset)
