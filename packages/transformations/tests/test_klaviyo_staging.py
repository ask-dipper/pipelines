"""Klaviyo's account and metric definitions come through staging renamed,
typed and keyed, with records Klaviyo no longer returns kept and flagged."""

from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from tests.client_files import write_client
from tests.model_build import build_models

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_klaviyo__accounts",
    "+stg_klaviyo__metrics",
    "+stg_klaviyo__custom_metrics",
    "+stg_klaviyo__mapped_metrics",
)
# Two sweeps: every entity was read at noon, and metrics again an hour later.
FIRST = "timestamptz '2026-11-13 07:00:00-05'"
SECOND = "timestamptz '2026-11-13 13:00:00+00'"
RAW = f"""
create schema raw_klaviyo;
create table raw_klaviyo.account as
select 'AbC123' as id, false as test_account,
    cast('{{"organization_name": "Fixture Blankets"}}' as json)
        as contact_information,
    'Apparel' as industry, 'America/Denver' as timezone,
    'USD' as preferred_currency, 'AbC123' as public_api_key,
    'en-US' as locale, {FIRST} as _seen_at;

create table raw_klaviyo.metrics as
select id, name, timestamptz '2024-05-01 06:00:00-04' as created,
    timestamptz '2024-05-02 10:00:00+00' as updated,
    cast(integration as json) as integration, seen as _seen_at
from (
    values
    ('M1', 'Opened Email',
        '{{"id": "0rG4eQ", "name": "Klaviyo", "category": "Internal"}}',
        {SECOND}),
    ('M2', 'Placed Order',
        '{{"id": "0eMvjm", "name": "Shopify", "category": "eCommerce"}}',
        {FIRST}),
    ('M3', 'Custom Event', null, {SECOND})
) as rows(id, name, integration, seen);

create table raw_klaviyo.custom_metrics as
select 'C1' as id, 'Net revenue' as name,
    timestamptz '2025-01-01 00:00:00+00' as created,
    timestamptz '2025-01-02 00:00:00+00' as updated,
    cast('{{"aggregation_method": "value", "metric_groups": []}}' as json)
        as definition,
    {FIRST} as _seen_at;

create table raw_klaviyo.mapped_metrics as
select id, timestamptz '2025-01-03 00:00:00+00' as updated, metric_id,
    custom_metric_id, {FIRST} as _seen_at
from (
    values ('revenue', cast(null as varchar), 'C1'),
    ('added_to_cart', 'M2', null)
) as rows(id, metric_id, custom_metric_id);

create table raw_klaviyo.klaviyo_batch_evidence as
select run_id, entity, seen_at, cast(row_count as bigint) as row_count
from (
    values
    ('run-1', 'account', {FIRST}, 1),
    ('run-1', 'metrics', {FIRST}, 3),
    ('run-1', 'custom_metrics', {FIRST}, 1),
    ('run-1', 'mapped_metrics', {FIRST}, 2),
    ('run-2', 'metrics', {SECOND}, 2)
) as rows(run_id, entity, seen_at, row_count);
"""
NOON = datetime(2026, 11, 13, 12)  # noqa: DTZ001  # staging stores UTC instants without a zone
ONE = datetime(2026, 11, 13, 13)  # noqa: DTZ001  # staging stores UTC instants without a zone


def build(root: Path, raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Build through the model gates: the manifest checks, every test, and
    declared column types against the built ones."""
    for name, value in write_client(root, "klaviyo").items():
        monkeypatch.setenv(name, value)
    _ = build_models(raw, namespace="klaviyo")


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)


def rows(raw: Path, sql: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(raw), read_only=True) as db:
        return db.execute(sql).fetchall()


def test_definitions_are_renamed_typed_and_flagged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "klaviyo.duckdb"
    write_raw(raw)

    build(tmp_path, raw, monkeypatch)

    # The sender's contact details stay in raw.
    assert rows(
        raw,
        "select column_name from information_schema.columns "
        "where table_schema = 'klaviyo_staging' "
        "and table_name = 'stg_klaviyo__accounts' order by ordinal_position",
    ) == [
        ("account_id",),
        ("is_test_account",),
        ("industry",),
        ("time_zone",),
        ("preferred_currency_code",),
        ("locale",),
        ("public_api_key",),
        ("source_last_seen_at",),
        ("is_deleted_at_source",),
    ]
    assert rows(raw, "select * from klaviyo_staging.stg_klaviyo__accounts") == [
        ("AbC123", False, "Apparel", "America/Denver", "USD", "en-US", "AbC123")
        + (NOON, False)
    ]
    # The integration is unpacked; a metric sent through the API has none. M2
    # was not in the later sweep of metrics, so Klaviyo no longer returns it.
    assert rows(
        raw,
        "select metric_id, metric_name, created_at, updated_at, integration_id, "
        "integration_name, integration_category, source_last_seen_at, "
        "is_deleted_at_source from klaviyo_staging.stg_klaviyo__metrics "
        "order by metric_id",
    ) == [
        ("M1", "Opened Email", datetime(2024, 5, 1, 10), datetime(2024, 5, 2, 10))  # noqa: DTZ001  # staging stores UTC instants without a zone
        + ("0rG4eQ", "Klaviyo", "Internal", ONE, False),
        ("M2", "Placed Order", datetime(2024, 5, 1, 10), datetime(2024, 5, 2, 10))  # noqa: DTZ001  # staging stores UTC instants without a zone
        + ("0eMvjm", "Shopify", "eCommerce", NOON, True),
        ("M3", "Custom Event", datetime(2024, 5, 1, 10), datetime(2024, 5, 2, 10))  # noqa: DTZ001  # staging stores UTC instants without a zone
        + (None, None, None, ONE, False),
    ]
    # The definition is passed on as Klaviyo's JSON.
    assert rows(
        raw,
        "select custom_metric_id, custom_metric_name, "
        "definition ->> 'aggregation_method', is_deleted_at_source "
        "from klaviyo_staging.stg_klaviyo__custom_metrics",
    ) == [("C1", "Net revenue", "value", False)]
    assert rows(
        raw,
        "select mapped_metric_id, metric_id, custom_metric_id, updated_at, "
        "is_deleted_at_source from klaviyo_staging.stg_klaviyo__mapped_metrics "
        "order by mapped_metric_id",
    ) == [
        ("added_to_cart", "M2", None, datetime(2025, 1, 3), False),  # noqa: DTZ001  # staging stores UTC instants without a zone
        ("revenue", None, "C1", datetime(2025, 1, 3), False),  # noqa: DTZ001  # staging stores UTC instants without a zone
    ]


def test_an_entity_never_swept_has_no_deleted_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "klaviyo.duckdb"
    write_raw(
        raw, "delete from raw_klaviyo.klaviyo_batch_evidence where entity = 'account';"
    )

    build(tmp_path, raw, monkeypatch)

    assert rows(
        raw, "select is_deleted_at_source from klaviyo_staging.stg_klaviyo__accounts"
    ) == [(None,)]


def test_a_metric_loaded_twice_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "klaviyo.duckdb"
    write_raw(
        raw,
        "insert into raw_klaviyo.metrics select * from raw_klaviyo.metrics "
        "where id = 'M1';",
    )

    with pytest.raises(RuntimeError, match="unique_stg_klaviyo__metrics_metric_id"):
        build(tmp_path, raw, monkeypatch)
