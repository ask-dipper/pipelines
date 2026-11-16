"""Shopify destination configuration comes from the shared kit target (ADR 0029)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from analytics_ingestion.shopify.customer_source import (
    build_pipeline as customer_pipeline,
)
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.product_source import (
    build_pipeline as products_pipeline,
)
from analytics_ingestion.shopify.settings import settings_from_env
from analytics_ingestion.shopify.source import build_pipeline as orders_pipeline
from tests.client_files import serving


def env(tmp_path: Path, **changes: str) -> dict[str, str]:
    """Every Shopify source reads shopify.json from the settings folder."""
    secrets = tmp_path / "secrets"
    secrets.mkdir(exist_ok=True)
    _ = (secrets / "shopify.json").write_text(
        json.dumps({"shop_domain": "example.myshopify.com", "access_token": "x" * 32})
    )
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(secrets),
        "ANALYTICS_INGESTION_STATE_ROOT": str(tmp_path / "state"),
        **changes,
    }


def test_local_loads_the_raw_file_local_dbt_attaches(tmp_path: Path) -> None:
    """The path must match the dbt source's ``meta.raw_file``."""
    settings = settings_from_env(env(tmp_path), "shopify_orders")

    assert settings.target.duckdb_path == (
        tmp_path / "state" / "shopify_orders" / "local" / "shopify_orders.duckdb"
    )


def test_customers_are_their_own_source(tmp_path: Path) -> None:
    settings = settings_from_env(env(tmp_path), "shopify_customers")

    assert settings.target.duckdb_path == (
        tmp_path / "state" / "shopify_customers" / "local" / "shopify_customers.duckdb"
    )
    assert settings.dataset == "SHOPIFY_CUSTOMERS_RAW"


def test_products_are_their_own_source(tmp_path: Path) -> None:
    settings = settings_from_env(env(tmp_path), "shopify_products")

    assert settings.target.duckdb_path == (
        tmp_path / "state" / "shopify_products" / "local" / "shopify_products.duckdb"
    )
    assert settings.dataset == "SHOPIFY_PRODUCTS_RAW"
    assert products_pipeline(settings).pipeline_name == (
        "shopify_products_dlt_local_example"
    )


def test_a_source_reads_only_its_own_dataset_variable(tmp_path: Path) -> None:
    values = env(
        tmp_path,
        SHOPIFY_ORDERS_DATASET="not-an-identifier",
        SHOPIFY_CUSTOMERS_DATASET="CUSTOMERS_FIXTURE",
    )

    assert settings_from_env(values, "shopify_customers").dataset == (
        "CUSTOMERS_FIXTURE"
    )
    with pytest.raises(ConfigurationError, match="SHOPIFY_ORDERS_DATASET"):
        _ = settings_from_env(values, "shopify_orders")


def test_pipeline_names_keep_their_destination_state(tmp_path: Path) -> None:
    """dlt restores cursors from the destination by pipeline name."""
    assert (
        orders_pipeline(
            settings_from_env(env(tmp_path), "shopify_orders")
        ).pipeline_name
        == "shopify_orders_dlt_local_example"
    )
    assert (
        customer_pipeline(
            settings_from_env(env(tmp_path), "shopify_customers")
        ).pipeline_name
        == "shopify_customers_dlt_local_example"
    )


@pytest.mark.parametrize("environment", ["", "ci", "staging"])
def test_ci_and_unknown_environments_are_refused(
    tmp_path: Path, environment: str
) -> None:
    with pytest.raises(ConfigurationError, match="ANALYTICS_ENVIRONMENT"):
        _ = settings_from_env(
            env(tmp_path, ANALYTICS_ENVIRONMENT=environment), "shopify_orders"
        )


def test_remote_key_path_must_be_absolute(tmp_path: Path) -> None:
    values = env(
        tmp_path,
        ANALYTICS_ENVIRONMENT="development",
        **serving(tmp_path),
        SNOWFLAKE_ACCOUNT="acct",
        SNOWFLAKE_USER="loader",
        SNOWFLAKE_ROLE="LOADER",
        SNOWFLAKE_DATABASE="ANALYTICS",
        SNOWFLAKE_WAREHOUSE="WH",
        SNOWFLAKE_PRIVATE_KEY_PATH="relative/key.p8",
    )
    with pytest.raises(ConfigurationError, match="SNOWFLAKE_PRIVATE_KEY_PATH"):
        _ = settings_from_env(values, "shopify_orders")


def test_missing_or_empty_settings_file_fails_closed(tmp_path: Path) -> None:
    """Local Compose mounts an empty folder when no settings folder is set."""
    values = env(tmp_path)
    settings_file = tmp_path / "secrets" / "shopify.json"
    _ = settings_file.write_bytes(b"")
    with pytest.raises(ConfigurationError, match=f"{settings_file} is empty"):
        _ = settings_from_env(values, "shopify_orders")

    settings_file.unlink()
    for source in ("shopify_orders", "shopify_customers"):
        with pytest.raises(ConfigurationError, match=f"{settings_file} is unreadable"):
            _ = settings_from_env(values, source)
