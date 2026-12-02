"""Declared breaking raw schema renames and collision guards."""

import pytest

from analytics_client_config import (
    MIGRATION_UNIFY_RAW_SCHEMAS,
    SOURCE_NAMES,
    SchemaRename,
    migration_fingerprint,
    parse,
    raw_dataset_name,
    raw_target_name,
    renames_for_config,
    renames_for_source,
)
from tests.test_config import MINIMAL

SHOPIFY_SOURCES = tuple(
    sorted(name for name in SOURCE_NAMES if name.startswith("shopify_"))
)


def test_raw_target_and_dataset_names() -> None:
    assert raw_target_name("shopify_orders") == "shopify_orders"
    assert raw_target_name("veracore.oms") == "veracore_oms"
    assert raw_dataset_name("shopify_orders") == "raw_shopify_orders"
    assert raw_dataset_name("veracore.oms") == "raw_veracore_oms"


@pytest.mark.parametrize("source", SHOPIFY_SOURCES)
def test_every_shopify_source_renames_legacy_raw_suffix_schema(source: str) -> None:
    assert renames_for_source(source) == (
        SchemaRename(
            id=MIGRATION_UNIFY_RAW_SCHEMAS,
            source=source,
            old_schema=f"{source}_raw",
            new_schema=f"raw_{source}",
            old_target=None,
        ),
    )


def test_loop_returns_renames_legacy_headers_schema() -> None:
    assert renames_for_source("loop_returns") == (
        SchemaRename(
            id=MIGRATION_UNIFY_RAW_SCHEMAS,
            source="loop_returns",
            old_schema="loop_return_headers_raw",
            new_schema="raw_loop_returns",
            old_target=None,
        ),
    )


@pytest.mark.parametrize(
    ("source", "conn"),
    [
        ("veracore.oms", "oms"),
        ("google_sheets.company_inputs", "company_inputs"),
        ("bigquery.goodday", "goodday"),
        ("snowflake.erp", "erp"),
    ],
)
def test_unambiguous_named_connections_rename_from_raw_connection(
    source: str, conn: str
) -> None:
    assert renames_for_source(source) == (
        SchemaRename(
            id=MIGRATION_UNIFY_RAW_SCHEMAS,
            source=source,
            old_schema=f"raw_{conn}",
            new_schema=raw_dataset_name(source),
            old_target=conn,
        ),
    )


def test_connection_named_like_a_toolkit_source_never_migrates() -> None:
    config = parse(
        MINIMAL
        + "sources:\n"
        + "  klaviyo: {history_start: 2025-01-01}\n"
        + "  google_sheets:\n"
        + "    klaviyo:\n"
        + "      tables: {t: {spreadsheet_id: s, tab_id: 0}}\n"
    )

    assert renames_for_source("google_sheets.klaviyo") == ()
    assert renames_for_source("google_sheets.klaviyo", config) == ()
    assert renames_for_config(config) == ()


def test_shared_connection_name_across_sources_never_migrates() -> None:
    config = parse(
        MINIMAL
        + "sources:\n"
        + "  bigquery:\n"
        + "    ops:\n"
        + "      project: p\n"
        + "      dataset: d\n"
        + "      billing_project: b\n"
        + "      location: US\n"
        + "      history_start: 2025-01-01\n"
        + "      tables: {t: {}}\n"
        + "  snowflake:\n"
        + "    ops:\n"
        + "      database: DB\n"
        + "      schema: PUBLIC\n"
        + "      warehouse: WH\n"
        + "      history_start: 2025-01-01\n"
        + "      tables: {t: {}}\n"
        + "  veracore:\n"
        + "    unique_wms: {history_start: 2025-01-01}\n"
    )

    assert renames_for_source("bigquery.ops", config) == ()
    assert renames_for_source("snowflake.ops", config) == ()
    assert renames_for_config(config) == (
        SchemaRename(
            id=MIGRATION_UNIFY_RAW_SCHEMAS,
            source="veracore.unique_wms",
            old_schema="raw_unique_wms",
            new_schema="raw_veracore_unique_wms",
            old_target="unique_wms",
        ),
    )


def test_connection_matching_another_connections_canonical_target_never_migrates() -> (
    None
):
    config = parse(
        MINIMAL
        + "sources:\n"
        + "  veracore:\n"
        + "    oms: {history_start: 2025-01-01}\n"
        + "  google_sheets:\n"
        + "    veracore_oms:\n"
        + "      tables: {t: {spreadsheet_id: s, tab_id: 0}}\n"
    )

    assert renames_for_source("google_sheets.veracore_oms", config) == ()
    assert renames_for_config(config) == (
        SchemaRename(
            id=MIGRATION_UNIFY_RAW_SCHEMAS,
            source="veracore.oms",
            old_schema="raw_oms",
            new_schema="raw_veracore_oms",
            old_target="oms",
        ),
    )


@pytest.mark.parametrize(
    "source", ["klaviyo", "meta_ads_objects", "unknown_source", "veracore"]
)
def test_non_migrated_sources_return_empty_renames(source: str) -> None:
    assert renames_for_source(source) == ()


def test_renames_for_config_is_sorted_and_fingerprint_is_stable() -> None:
    config = parse(
        MINIMAL
        + "sources:\n"
        + "  veracore:\n"
        + "    oms: {history_start: 2025-01-01}\n"
        + "  shopify_orders: {history_start: 2025-01-01}\n"
        + "  klaviyo: {history_start: 2025-01-01}\n"
    )
    renames = renames_for_config(config)

    assert [rename.source for rename in renames] == ["shopify_orders", "veracore.oms"]
    fp = migration_fingerprint(renames)
    assert len(fp) == 16
    assert fp == migration_fingerprint(tuple(reversed(renames)))
    assert fp != migration_fingerprint(renames[:1])
