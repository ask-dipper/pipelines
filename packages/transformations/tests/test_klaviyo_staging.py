"""Klaviyo's definitions, membership, events, profiles and performance come
through staging renamed, typed and keyed, with records Klaviyo no longer
returns left out."""

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_klaviyo__accounts",
    "+stg_klaviyo__metrics",
    "+stg_klaviyo__custom_metrics",
    "+stg_klaviyo__mapped_metrics",
    "+stg_klaviyo__campaigns",
    "+stg_klaviyo__campaign_messages",
    "+stg_klaviyo__flows",
    "+stg_klaviyo__flow_actions",
    "+stg_klaviyo__flow_messages",
    "+stg_klaviyo__lists",
    "+stg_klaviyo__segments",
    "+stg_klaviyo__list_members",
    "+stg_klaviyo__segment_members",
    "+stg_klaviyo__campaign_values",
    "+stg_klaviyo__flow_daily",
    "+stg_klaviyo__events",
    "+stg_klaviyo__event_attributions",
    "+stg_klaviyo__profiles",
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

create table raw_klaviyo.campaigns as
select 'C1' as id, timestamptz '2026-10-01 00:00:00+00' as created_at,
    timestamptz '2026-10-02 00:00:00+00' as updated_at,
    cast('{{"name": "Launch", "archived": false, "builder": "canvas"}}' as json)
        as definition,
    {FIRST} as _seen_at;

create table raw_klaviyo.campaign_messages as
select 'C1' as campaign_id, 'CM1' as id,
    timestamptz '2026-10-01 00:00:00+00' as created,
    timestamptz '2026-10-02 00:00:00+00' as updated,
    cast('{{"name": "Launch email", "status": "sent"}}' as json) as definition,
    {FIRST} as _seen_at;

create table raw_klaviyo.flows as
select 'F1' as id, 'Welcome' as name, 'live' as status, false as archived,
    timestamptz '2025-01-01 00:00:00+00' as created,
    timestamptz '2025-02-01 00:00:00+00' as updated,
    'Added to List' as trigger_type, {FIRST} as _seen_at;

create table raw_klaviyo.flow_actions as
select 'F1' as flow_id, 'A1' as id,
    timestamptz '2025-01-01 00:00:00+00' as created,
    timestamptz '2025-01-01 00:00:00+00' as updated,
    cast('{{"type": "send-email"}}' as json) as definition, {FIRST} as _seen_at;

create table raw_klaviyo.flow_messages as
select 'A1' as flow_action_id, 'FM1' as id, 'email' as channel,
    timestamptz '2025-01-01 00:00:00+00' as created,
    timestamptz '2025-01-01 00:00:00+00' as updated,
    cast('{{"name": "Welcome 1"}}' as json) as definition, {FIRST} as _seen_at;

create table raw_klaviyo.lists as
select 'L1' as id, 'Newsletter' as name,
    timestamptz '2024-01-01 00:00:00+00' as created,
    timestamptz '2024-01-02 00:00:00+00' as updated,
    'double_opt_in' as opt_in_process, {FIRST} as _seen_at;

create table raw_klaviyo.segments as
select 'S1' as id, 'VIP' as name, cast('{{}}' as json) as definition,
    timestamptz '2024-01-01 00:00:00+00' as created,
    timestamptz '2024-01-02 00:00:00+00' as updated,
    true as is_active, false as is_processing, true as is_starred,
    {FIRST} as _seen_at;

create table raw_klaviyo.list_members as
select list_id, profile_id, timestamptz '2026-01-02 00:00:00+00'
    as joined_group_at, seen as _seen_at
from (
    values ('L1', 'P1', {SECOND}), ('L1', 'P2', {FIRST})
) as rows(list_id, profile_id, seen);

create table raw_klaviyo.segment_members as
select 'S1' as segment_id, 'P1' as profile_id,
    cast(null as timestamptz) as joined_group_at, {FIRST} as _seen_at;

create table raw_klaviyo.campaign_values as
select 'C1' as campaign_id, 'CM1' as campaign_message_id,
    'email' as send_channel, 100.0 as recipients, 98.0 as delivered,
    2.0 as bounced, 0.0 as failed, 60.0 as opens, 50.0 as opens_unique,
    10.0 as clicks, 8.0 as clicks_unique, 3.0 as conversions,
    3.0 as conversion_uniques, 129.5 as conversion_value,
    1.0 as unsubscribes, 1.0 as unsubscribe_uniques,
    0.0 as spam_complaints, {FIRST} as _seen_at;

create table raw_klaviyo.flow_daily as
select 'F1' as flow_id, 'FM1' as flow_message_id, 'email' as send_channel,
    date '2026-11-10' as day, 10.0 as recipients, 10.0 as delivered,
    0.0 as bounced, 0.0 as failed, 5.0 as opens, 4.0 as opens_unique,
    1.0 as clicks, 1.0 as clicks_unique, 1.0 as conversions,
    1.0 as conversion_uniques, 42.5 as conversion_value,
    0.0 as unsubscribes, 0.0 as unsubscribe_uniques, 0.0 as spam_complaints;

create table raw_klaviyo.events as
select 'E1' as id, timestamptz '2026-11-10 07:00:00-05' as datetime,
    'uuid-1' as uuid, cast('{{"OrderId": "1001"}}' as json) as event_properties,
    'M2' as metric_id, 'P1' as profile_id;

create table raw_klaviyo.event_attributions as
select 'E1' as event_id, 'AT1' as id, 'E0' as attributed_event_id,
    cast(null as varchar) as campaign_id,
    cast(null as varchar) as campaign_message_id, 'F1' as flow_id,
    'FM1' as flow_message_id, cast(null as varchar) as flow_message_variation_id;

create table raw_klaviyo.profiles as
select 'P1' as id, 'a@example.com' as email, cast(null as varchar)
    as phone_number, cast(null as varchar) as external_id,
    'Ada' as first_name, 'Lovelace' as last_name,
    cast(null as varchar) as organization, 'en-US' as locale,
    cast(null as varchar) as title, cast(null as varchar) as image,
    timestamptz '2025-01-01 00:00:00+00' as created,
    timestamptz '2026-11-10 13:00:00+00' as updated,
    timestamptz '2026-11-10 12:00:00+00' as last_event_date,
    cast('{{"country": "US"}}' as json) as location,
    cast('{{"Tier": "Gold"}}' as json) as properties,
    cast('{{"email": {{}}}}' as json) as subscriptions;

create table raw_klaviyo.klaviyo_batch_evidence as
select run_id, entity, seen_at, cast(row_count as bigint) as row_count
from (
    values
    ('run-1', 'account', {FIRST}, 1),
    ('run-1', 'metrics', {FIRST}, 3),
    ('run-1', 'custom_metrics', {FIRST}, 1),
    ('run-1', 'mapped_metrics', {FIRST}, 2),
    ('run-1', 'campaigns', {FIRST}, 1),
    ('run-1', 'campaign_messages', {FIRST}, 1),
    ('run-1', 'flows', {FIRST}, 1),
    ('run-1', 'flow_actions', {FIRST}, 1),
    ('run-1', 'flow_messages', {FIRST}, 1),
    ('run-1', 'lists', {FIRST}, 1),
    ('run-1', 'segments', {FIRST}, 1),
    ('run-1', 'list_members', {FIRST}, 2),
    ('run-1', 'segment_members', {FIRST}, 1),
    ('run-2', 'metrics', {SECOND}, 2),
    ('run-2', 'list_members', {SECOND}, 1)
) as rows(run_id, entity, seen_at, row_count);
"""
NOON = datetime(2026, 11, 13, 12)  # noqa: DTZ001  # staging stores UTC instants without a zone
ONE = datetime(2026, 11, 13, 13)  # noqa: DTZ001  # staging stores UTC instants without a zone


def build(raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Build through the model gates: the manifest checks, every test, and
    declared column types against the built ones."""
    _ = build_sources(monkeypatch, raw, "klaviyo", namespace="klaviyo")


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)


def test_definitions_are_renamed_typed_and_flagged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "klaviyo.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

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
    ]
    assert rows(raw, "select * from klaviyo_staging.stg_klaviyo__accounts") == [
        ("AbC123", False, "Apparel", "America/Denver", "USD", "en-US", "AbC123")
        + (NOON,)
    ]
    # The integration is unpacked; a metric sent through the API has none. M2
    # was not in the later sweep of metrics, so Klaviyo no longer returns it
    # and staging leaves it out. Raw keeps it.
    assert rows(
        raw,
        "select metric_id, metric_name, created_at, updated_at, integration_id, "
        "integration_name, integration_category, source_last_seen_at "
        "from klaviyo_staging.stg_klaviyo__metrics order by metric_id",
    ) == [
        ("M1", "Opened Email", datetime(2024, 5, 1, 10), datetime(2024, 5, 2, 10))  # noqa: DTZ001  # staging stores UTC instants without a zone
        + ("0rG4eQ", "Klaviyo", "Internal", ONE),
        ("M3", "Custom Event", datetime(2024, 5, 1, 10), datetime(2024, 5, 2, 10))  # noqa: DTZ001  # staging stores UTC instants without a zone
        + (None, None, None, ONE),
    ]
    assert rows(raw, "select count(*) from raw_klaviyo.metrics") == [(3,)]
    # The definition is passed on as Klaviyo's JSON.
    assert rows(
        raw,
        "select custom_metric_id, custom_metric_name, "
        "definition ->> 'aggregation_method' "
        "from klaviyo_staging.stg_klaviyo__custom_metrics",
    ) == [("C1", "Net revenue", "value")]
    assert rows(
        raw,
        "select mapped_metric_id, metric_id, custom_metric_id, updated_at "
        "from klaviyo_staging.stg_klaviyo__mapped_metrics "
        "order by mapped_metric_id",
    ) == [
        ("added_to_cart", "M2", None, datetime(2025, 1, 3)),  # noqa: DTZ001  # staging stores UTC instants without a zone
        ("revenue", None, "C1", datetime(2025, 1, 3)),  # noqa: DTZ001  # staging stores UTC instants without a zone
    ]


def test_activity_membership_and_performance_are_staged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "klaviyo.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select campaign_id, campaign_name, is_archived, builder "
        "from klaviyo_staging.stg_klaviyo__campaigns",
    ) == [("C1", "Launch", False, "canvas")]
    assert rows(
        raw,
        "select campaign_message_id, campaign_id, message_name, message_status "
        "from klaviyo_staging.stg_klaviyo__campaign_messages",
    ) == [("CM1", "C1", "Launch email", "sent")]
    assert rows(
        raw,
        "select flow_action_id, flow_id, action_type "
        "from klaviyo_staging.stg_klaviyo__flow_actions",
    ) == [("A1", "F1", "send-email")]
    # P2 was not in the later membership sweep: it left the list.
    assert rows(
        raw, "select list_id, profile_id from klaviyo_staging.stg_klaviyo__list_members"
    ) == [("L1", "P1")]
    assert rows(
        raw,
        "select recipients, conversions, conversion_value "
        "from klaviyo_staging.stg_klaviyo__campaign_values",
    ) == [(100, 3, Decimal("129.5"))]
    assert rows(
        raw,
        "select flow_message_id, report_date, recipients "
        "from klaviyo_staging.stg_klaviyo__flow_daily",
    ) == [("FM1", date(2026, 11, 10), 10)]
    assert rows(
        raw,
        "select event_id, metric_id, occurred_at, event_properties ->> 'OrderId' "
        "from klaviyo_staging.stg_klaviyo__events",
    ) == [("E1", "M2", NOON.replace(day=10), "1001")]
    # A Placed Order joins to the flow message credited with it.
    assert rows(
        raw,
        "select e.event_id, a.flow_message_id "
        "from klaviyo_staging.stg_klaviyo__events as e "
        "join klaviyo_staging.stg_klaviyo__event_attributions as a "
        "on a.event_id = e.event_id",
    ) == [("E1", "FM1")]
    assert rows(
        raw,
        "select profile_id, email, properties ->> 'Tier' "
        "from klaviyo_staging.stg_klaviyo__profiles",
    ) == [("P1", "a@example.com", "Gold")]


def test_an_entity_never_swept_leaves_nothing_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "klaviyo.duckdb"
    write_raw(
        raw, "delete from raw_klaviyo.klaviyo_batch_evidence where entity = 'account';"
    )

    build(raw, monkeypatch)

    assert rows(
        raw, "select account_id from klaviyo_staging.stg_klaviyo__accounts"
    ) == [("AbC123",)]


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
        build(raw, monkeypatch)
