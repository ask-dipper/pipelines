"""Roster comes through staging renamed, typed and keyed. The loader keeps
Roster's values as text; staging gives each its real type and leaves out the rows
Roster's delete events name."""

from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_roster__attributions",
    "+stg_roster__referral_rewards",
    "+stg_roster__clicks",
    "+stg_roster__contacts",
)
AMBASSADOR = (
    "'7' as ambassador__contact_id, 'ada@example.com' as ambassador__email_address, "
    "'Ada' as ambassador__first_name, 'Fixture' as ambassador__last_name"
)
STAMPS = (
    "'2026-01-01T08:30:00.000Z' as created_at, '2026-01-02T09:00:00.250Z' as updated_at"
)
READ = "timestamptz '2026-01-11 12:00:00+00' as _synced_at"
RAW = f"""
create schema raw_roster;
create table raw_roster.attributions as
select key as attribution_id, 'discountCode' as attribution_method,
    'ADA10' as attribution_source, 'active' as attribution_status,
    'referral' as attribution_type, {AMBASSADOR}, '101' as order__order_id,
    '5550000000001' as order__external_order_id,
    '#1001' as order__external_order_number, 'shopify' as order__external_order_source,
    '2026-01-01T08:00:00.000Z' as order__order_date, '17.5' as order__subtotal_price,
    '19.99' as order__total_price, 'USD' as order__currency,
    'paid' as order__financial_status, 'fulfilled' as order__fulfillment_status,
    'fulfilled' as order__status, cast(null as varchar) as order__cancelled_at,
    cast('["ADA10"]' as json) as order__discount_codes,
    'link-1' as order__referral_link_id, 'true' as new_customer, {STAMPS}, {READ}
from (values (cast(1 as bigint)), (2), (3)) as keys(key);

create table raw_roster.referral_rewards as
select cast(21 as bigint) as referral_reward_id, '1' as attribution_id, {AMBASSADOR},
    'commission' as reward_type, '5.25' as reward_value, 'pending' as status,
    cast(null as varchar) as internal_note, '101' as order_details__order_id,
    '5550000000001' as order_details__external_order_id,
    '#1001' as order_details__external_order_number,
    '2026-01-01T08:00:00.000Z' as order_details__order_date,
    '52.5' as order_details__order_subtotal,
    '4' as reward_settings__reward_setting_id, '3' as reward_settings__program_id,
    'percentage' as reward_settings__type, '10' as reward_settings__amount,
    'Manual' as reward_settings__approval_method,
    'false' as reward_settings__recurrence,
    '2025-06-01T00:00:00.000Z' as reward_settings__start_date,
    cast(null as varchar) as reward_settings__end_date, {STAMPS}, {READ};

create table raw_roster.clicks as
select cast(31 as bigint) as click_id, {AMBASSADOR}, 'link-1' as referral_link_id,
    'https://example.com/' as landing_page_url,
    cast(null as varchar) as referrer_url, 'Mozilla/5.0' as user_agent,
    cast(null as varchar) as query_params,
    '{{"utm_source": "roster"}}' as utm_params,
    '2026-01-03T10:00:00.000Z' as created_at, {READ};

create table raw_roster.contacts as
select cast(7 as bigint) as contact_id, 'Ada' as first_name, 'Fixture' as last_name,
    'ada@example.com' as email_address, cast(null as varchar) as phone_number,
    '3' as program__program_id, 'amb' as program__program_key,
    'Ambassadors' as program__program_name,
    '2025-06-01T00:00:00.000Z' as program__date_added,
    'https://example.com/r/ada' as referral_link, 'link-1' as referral_link_ids,
    'ADA10' as sharable_codes, cast(null as varchar) as magic_code,
    '@ada' as instagram_handles, cast(null as varchar) as tiktok_handles,
    cast(null as varchar) as facebook_handles,
    cast(null as varchar) as twitter_handles, 'Provo' as shipping_address__city,
    'UT' as shipping_address__province, 'US' as shipping_address__country,
    '84601' as shipping_address__postal_code,
    '1 Main St' as shipping_address__street,
    cast(null as varchar) as shipping_address__street2,
    cast(null as varchar) as contact_owner_email, 'vip' as tags,
    cast(null as varchar) as date_of_birth, '120' as life_time_points,
    'last week' as last_accessed_portal_date,
    cast(null as varchar) as terms_agreement_date,
    '2025-05-30' as date_added, {READ};

-- Attribution 2 was deleted. Reward 21's number belongs to a deleted
-- attribution too, which must not hide the reward.
create table raw_roster.delete_events as
select key as event_id, kind as subject_type, subject as subject_id,
    'deleted' as message, '2026-01-12T00:00:00.000Z' as created_at, {READ}
from (values (cast(1 as bigint), 'attribution', cast(2 as bigint)),
    (2, 'attribution', 21)) as events(key, kind, subject);
"""


def build(raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _ = build_sources(monkeypatch, raw, "roster", namespace="roster")


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)


def test_text_becomes_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "roster.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select attribution_id, ambassador_contact_id, roster_order_id, "
        "external_order_id, order_total_amount, typeof(order_total_amount), "
        "is_new_customer, cast(ordered_at as varchar), cancelled_at, "
        "cast(updated_at as varchar), discount_codes->>0, "
        "cast(source_last_seen_at as varchar), typeof(source_last_seen_at) "
        "from roster_staging.stg_roster__attributions where attribution_id = 1",
    ) == [
        (1, 7, 101, "5550000000001", Decimal("19.99"), "DECIMAL(38,9)", True)
        + ("2026-01-01 08:00:00", None, "2026-01-02 09:00:00.25")
        + ("ADA10", "2026-01-11 12:00:00", "TIMESTAMP")
    ]
    assert rows(
        raw,
        "select referral_reward_id, attribution_id, reward_value, reward_status, "
        "order_subtotal_amount, reward_setting_id, program_id, reward_rate, "
        "cast(reward_setting_started_at as varchar), reward_setting_ended_at "
        "from roster_staging.stg_roster__referral_rewards",
    ) == [
        (21, 1, Decimal("5.25"), "pending", Decimal("52.5"), 4, 3, Decimal(10))
        + ("2025-06-01 00:00:00", None)
    ]
    assert rows(
        raw,
        "select click_id, ambassador_contact_id, cast(clicked_at as varchar), "
        "utm_params "
        "from roster_staging.stg_roster__clicks",
    ) == [(31, 7, "2026-01-03 10:00:00", '{"utm_source": "roster"}')]
    # A contact date that is not a time is unknown, not an error.
    assert rows(
        raw,
        "select contact_id, email, program_id, shipping_state, lifetime_points, "
        "cast(program_added_at as varchar), cast(added_at as varchar), "
        "last_portal_access_at, terms_agreed_at "
        "from roster_staging.stg_roster__contacts",
    ) == [
        (7, "ada@example.com", "3", "UT", "120")
        + ("2025-06-01 00:00:00", "2025-05-30 00:00:00", None, None)
    ]


def test_a_row_roster_deleted_is_left_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "roster.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select attribution_id from roster_staging.stg_roster__attributions order by 1",
    ) == [(1,), (3,)]
    assert rows(
        raw,
        "select referral_reward_id from roster_staging.stg_roster__referral_rewards",
    ) == [(21,)]
    # Raw keeps the deleted row.
    assert rows(raw, "select count(*) from raw_roster.attributions") == [(3,)]


def test_a_repeated_key_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "roster.duckdb"
    write_raw(raw, "insert into raw_roster.clicks select * from raw_roster.clicks;")

    with pytest.raises(RuntimeError, match="unique_stg_roster__clicks_click_id"):
        build(raw, monkeypatch)


def test_an_amount_that_is_not_a_number_is_refused_not_emptied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Staging is views, so the cast runs when the column is read."""
    raw = tmp_path / "roster.duckdb"
    write_raw(raw, "update raw_roster.referral_rewards set reward_value = 'n/a';")
    build(raw, monkeypatch)

    with pytest.raises(duckdb.ConversionException, match="n/a"):
        _ = rows(
            raw, "select reward_value from roster_staging.stg_roster__referral_rewards"
        )
