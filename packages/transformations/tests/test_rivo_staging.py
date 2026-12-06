"""Rivo's points ledger, customers, redemptions and settings come through
staging renamed, typed and keyed; a deleted customer's events leave."""

from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("source:rivo+")
ROOT = Path(__file__).parents[1]
# Every raw table, empty, with the loader's column types.
TABLES = {
    "customers": (
        "accepts_marketing boolean, completed_earning_rule_ids json, "
        "credits_tally varchar, dob varchar, "
        "dob_last_updated_at timestamptz, email varchar, "
        "first_name varchar, id bigint, last_name varchar, "
        ""
        "loyalty_status varchar, "
        "loyalty_status_last_changed_at timestamptz, "
        "orders_count bigint, "
        "points_expire_at date, points_tally bigint, "
        "referral_code varchar, referral_url varchar, "
        "remote_updated_at timestamptz, shopify_tags json, "
        "total_spent decimal(38, 9), verified_email boolean, "
        "vip_tier json"
    ),
    "earning_rules": (
        "balance_amount bigint, button_text varchar, "
        "card_click_method varchar, creation_source varchar, "
        "credits_amount decimal(38, 9), currency_base_amount bigint, "
        "description varchar, hidden_from_ui boolean, id bigint, "
        "multi_balance_settings_by_tiers json, multipliers json, "
        "name varchar, points_amount bigint, points_type varchar, "
        "pretty_earnings_text varchar, status varchar, title varchar, "
        "translations json, trigger varchar, url varchar"
    ),
    "metrics": (
        "created_at timestamptz, id bigint, metric_type varchar, "
        "score varchar, started_at timestamptz, "
        "time_threshold varchar, updated_at timestamptz"
    ),
    "points_events": (
        "applied_at timestamptz, approved_at timestamptz, "
        "credits_amount varchar, custom_action_name varchar, "
        "customer__id bigint, earning_rule_id bigint, "
        "external_note varchar, hidden boolean, id bigint, "
        "internal_note varchar, order_id bigint, "
        "per_event_expiration_at timestamptz, points_amount bigint, "
        "points_diff bigint, points_purchases_id bigint, "
        "revoked_at timestamptz, source varchar, sourceable_id bigint, "
        "title varchar"
    ),
    "points_redemptions": (
        "applied_at timestamptz, code varchar, credits_amount varchar, "
        "customer__id bigint, expires_at timestamptz, id bigint, "
        "name varchar, points_amount bigint, refunded_at timestamptz, "
        "revoked_at timestamptz, reward__id bigint, "
        "used_at timestamptz"
    ),
    "referral_campaigns": (
        "advocate_reward_id bigint, "
        "completion_minimum_spend_in_cents bigint, "
        "created_at timestamptz, display_type varchar, "
        "expires_at timestamptz, friend_reward_id bigint, id bigint, "
        "name varchar, status varchar, updated_at timestamptz"
    ),
    "referrals": (
        "additional_details json, advocate_reward_status varchar, "
        "advocate_reward_status_last_updated_at timestamptz, "
        "block_reason varchar, claimed_at timestamptz, "
        "created_at timestamptz, id bigint, "
        "referral_campaign_id bigint, referred_customer_id bigint, "
        "referred_discount_code varchar, "
        "referred_discount_code_used_at timestamptz, "
        "referred_email varchar, referred_order_id bigint, "
        "referrer_customer_id bigint, referrer_discount_code varchar, "
        "referrer_discount_code_used_at timestamptz, "
        "referrer_order_id bigint, signup_ip varchar, status varchar, "
        "status_last_changed_at timestamptz, updated_at timestamptz, "
        "visitor_token varchar"
    ),
    "rewards": (
        "created_at timestamptz, customer_points_get decimal(38, 9), "
        "enabled boolean, expiry_months bigint, icon_url varchar, "
        "id bigint, increment_points_value bigint, "
        "max_points_to_spend_value bigint, min_order_quantity bigint, "
        "min_order_value_in_cents bigint, "
        "min_points_to_redeem_value bigint, min_vip_tier_id bigint, "
        "name varchar, points_amount bigint, points_type varchar, "
        "pretty_display_rewards varchar, product_id bigint, "
        "purchase_type varchar, recurring_cycle_limit bigint, "
        "redeemed_count bigint, reward_type varchar, "
        "reward_value decimal(38, 9), source varchar, "
        "terms_of_service__applies_to varchar, "
        "terms_of_service__reward_type varchar, "
        "terms_of_service__show_tos boolean, updated_at timestamptz, "
        "variant_ids json"
    ),
    "vip_tier_memberships": (
        "customer_id bigint, ended_at timestamptz, "
        "external_note varchar, id bigint, revoked_at timestamptz, "
        "source varchar, started_at timestamptz, vip_tier_id bigint"
    ),
    "vip_tiers": (
        "created_at timestamptz, icon_url varchar, id bigint, "
        "name varchar, perks json, threshold bigint, "
        "updated_at timestamptz"
    ),
    "widget_events": (
        "action_type varchar, app_widget_type varchar, "
        "customer_id bigint, id varchar, properties json, "
        "shop_id bigint, source varchar, time_at timestamptz, "
        "uid varchar, url_path varchar, visitor_token varchar"
    ),
}
ROWS = """
insert into raw_rivo.customers by name
select 5550001 as id, 'member' as loyalty_status, 120 as points_tally,
    '2.5' as credits_tally, date '2027-10-06' as points_expire_at,
    cast('["vip"]' as json) as shopify_tags,
    timestamptz '2026-10-06 20:31:20+00' as remote_updated_at;
insert into raw_rivo.points_events by name
select * from (values
    (11, 5550001, 50, 'order_placed', null),
    (12, 5550001, -50, 'points_purchase', timestamptz '2026-11-25 00:00:00+00'),
    (13, 5550002, 25, 'order_placed', null),
    (14, null, 10, 'manual', null)
) as e(id, customer__id, points_diff, source, revoked_at);
update raw_rivo.points_events set credits_amount = '0.0',
    applied_at = timestamptz '2026-11-18 10:00:00+00';
insert into raw_rivo.metrics by name
select 445989430 as id, 'participation_rate' as metric_type, '0.21' as score,
    'day' as time_threshold, timestamptz '2026-11-18 07:00:00+00' as started_at;
insert into raw_rivo.earning_rules by name select 21 as id, 'Place an order' as name;
insert into raw_rivo.points_redemptions by name
select 31 as id, 5550001 as customer__id, 100 as points_amount;
insert into raw_rivo.referral_campaigns by name select 41 as id, 'Friends' as name;
insert into raw_rivo.referrals by name
select 51 as id, 41 as referral_campaign_id, 'complete' as status;
insert into raw_rivo.rewards by name select 61 as id, '$5 off' as name;
insert into raw_rivo.vip_tier_memberships by name
select 71 as id, 5550001 as customer_id, 81 as vip_tier_id;
insert into raw_rivo.vip_tiers by name select 81 as id, 'Gold' as name;
insert into raw_rivo.widget_events by name
select 'w-91' as id, 'view' as action_type,
    timestamptz '2026-11-18 08:00:00+00' as time_at;
"""


def build(raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute("create schema raw_rivo")
        for table, columns in TABLES.items():
            _ = db.execute(
                f"create table raw_rivo.{table} ({columns}, "
                "_dlt_load_id varchar, _dlt_id varchar)"
            )
        _ = db.execute(ROWS)
    _ = build_sources(monkeypatch, raw, "rivo", namespace="rivo")


def test_events_keep_revocations_and_drop_customers_rivo_no_longer_lists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "rivo.duckdb"

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select points_event_id, customer_id, points_change, event_source, "
        "is_revoked, cast(applied_at as varchar) "
        "from rivo_staging.stg_rivo__points_events order by 1",
    ) == [
        (11, 5550001, 50, "order_placed", False, "2026-11-18 10:00:00"),
        (12, 5550001, -50, "points_purchase", True, "2026-11-18 10:00:00"),
        (14, None, 10, "manual", False, "2026-11-18 10:00:00"),
    ]
    assert rows(
        raw,
        "select customer_id, loyalty_status, points_balance, credits_balance, "
        "shopify_tags ->> 0, cast(points_expire_on as varchar) "
        "from rivo_staging.stg_rivo__customers",
    ) == [(5550001, "member", 120, Decimal("2.5"), "vip", "2027-10-06")]
    assert rows(
        raw,
        "select metric_type, period, metric_value, "
        "cast(period_started_at as varchar) from rivo_staging.stg_rivo__metrics",
    ) == [("participation_rate", "day", Decimal("0.21"), "2026-11-18 07:00:00")]


def test_every_rivo_table_stages_its_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each raw table's row reaches its staging model, so a filter or join
    that drops every row fails here."""
    raw = tmp_path / "rivo.duckdb"
    build(raw, monkeypatch)

    models = sorted(
        path.stem for path in (ROOT / "dbt/models/staging/rivo").glob("stg_*.sql")
    )
    assert len(models) == len(TABLES)
    assert [
        model
        for model in models
        if rows(raw, f"select count(*) from rivo_staging.{model}") == [(0,)]
    ] == []
