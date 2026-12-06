"""Declared breaking raw schema renames and collision guards."""

from dataclasses import replace
from pathlib import Path

import pytest

from analytics_client_config import (
    MIGRATION_UNIFY_RAW_SCHEMAS,
    SOURCE_NAMES,
    SchemaRename,
    SourceRegistry,
    migration_fingerprint,
    parse,
    pending_legacy_roots,
    pending_migration_sources,
    raw_dataset_name,
    raw_target_name,
    read_pending_status,
    renames_for_config,
    renames_for_source,
    write_pending_status,
)
from analytics_client_config.sources import windowed_source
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


def test_connection_resolves_its_declared_renames_in_order() -> None:
    example = replace(
        windowed_source("example", "daily", "First day."),
        takes_connections=True,
        legacy_raw_schemas=(
            ("0001", "example_raw"),
            ("0002", "raw_<connection>"),
        ),
    )
    config = parse(
        MINIMAL + "sources:\n  example:\n    store: {history_start: 2025-01-01}\n",
        registry=SourceRegistry.from_declarations([example]),
    )

    assert renames_for_config(config) == (
        SchemaRename("0001", "example.store", "example_raw", "raw_example_store"),
        SchemaRename(
            "0002", "example.store", "raw_store", "raw_example_store", "store"
        ),
    )


def test_different_templates_claiming_the_same_legacy_schema_are_skipped() -> None:
    declarations = [
        replace(
            windowed_source(name, "daily", "First day."),
            takes_connections=True,
            legacy_raw_schemas=(("0001", template),),
        )
        for name, template in (
            ("first", "raw_archive_<connection>"),
            ("second", "raw_<connection>"),
        )
    ]
    config = parse(
        MINIMAL + "sources:\n"
        "  first:\n    store: {history_start: 2025-01-01}\n"
        "  second:\n    archive_store: {history_start: 2025-01-01}\n",
        registry=SourceRegistry.from_declarations(declarations),
    )
    assert renames_for_config(config) == ()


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


def test_connection_matching_client_pipe_never_migrates() -> None:
    config = parse(
        MINIMAL
        + "sources:\n"
        + "  veracore:\n"
        + "    oms: {history_start: 2025-01-01}\n"
        + "pipes:\n"
        + "  oms: {}\n"
    )

    assert renames_for_source("veracore.oms", config) == ()
    assert renames_for_config(config) == ()


def test_pending_legacy_roots_and_status_file_roundtrip(tmp_path: Path) -> None:
    config = parse(
        MINIMAL
        + "sources:\n"
        + "  shopify_orders: {history_start: 2025-01-01}\n"
        + "  veracore:\n"
        + "    oms: {history_start: 2025-01-01}\n"
    )
    state_root = tmp_path / "state"
    orders_pkg = (
        state_root / "shopify_orders/local/legacy_pipe/normalize/extracted/pkg1"
    )
    orders_pkg.mkdir(parents=True)
    _ = (orders_pkg.parents[2] / "state.json").write_text(
        '{"dataset_name": "shopify_orders_raw"}', encoding="utf-8"
    )
    _ = (orders_pkg / "orders.jsonl").write_text("{}\n", encoding="utf-8")

    canonical_pkg = (
        state_root / "shopify_orders/local/canon_pipe/normalize/extracted/pkg2"
    )
    canonical_pkg.mkdir(parents=True)
    _ = (canonical_pkg.parents[2] / "state.json").write_text(
        '{"dataset_name": "raw_shopify_orders"}', encoding="utf-8"
    )
    _ = (canonical_pkg / "orders.jsonl").write_text("{}\n", encoding="utf-8")

    oms_pkg = state_root / "oms/development/old_pipe/load/new/pkg3"
    oms_pkg.mkdir(parents=True)

    assert pending_legacy_roots(
        state_root,
        "shopify_orders",
        renames_for_source("shopify_orders", config),
        environment="local",
    ) == [state_root / "shopify_orders/local"]
    assert pending_migration_sources(state_root, config, environment="local") == (
        "shopify_orders",
    )
    assert pending_migration_sources(state_root, config) == (
        "shopify_orders",
        "veracore.oms",
    )

    status_file = tmp_path / "artifacts" / "raw-migrations-pending.json"
    assert read_pending_status(status_file) == ()
    write_pending_status(status_file, ("veracore.oms", "shopify_orders"))
    assert read_pending_status(status_file) == ("shopify_orders", "veracore.oms")

    _ = status_file.write_text("{not-json", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid migration status file"):
        _ = read_pending_status(status_file)
