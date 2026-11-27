"""Postscript subscribers and keywords come through staging renamed, typed
and keyed."""

from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_postscript__subscribers", "+stg_postscript__keywords"
)
RAW = """
create schema raw_postscript;
create table raw_postscript.subscribers as
select key as id, cast(991 as bigint) as ps_id, 'buyer@example.com' as email,
    '+15555550100' as phone_number, customer as shopify_customer_id,
    timestamptz '2026-10-01 09:00:00+00' as created_at,
    timestamptz '2026-11-01 10:00:00.250+00' as updated_at,
    promotional as subscriptions__promotional__can_send,
    true as subscriptions__transactional__can_send,
    cast('{"has_purchased": true}' as json) as properties,
    cast('{}' as json) as data, cast('["vip"]' as json) as tags,
    '1795669866.9396026' as _dlt_load_id, key as _dlt_id
from (values ('s_1', cast(5550001 as bigint), true),
    ('s_2', cast(0 as bigint), false)) as subscribers(key, customer, promotional);
create table raw_postscript.keywords as
select 'kw_1' as id, 'COZY' as keyword, cast(12 as bigint) as triggered_count,
    timestamptz '2025-01-01 00:00:00+00' as created_at,
    timestamptz '2025-01-02 00:00:00+00' as updated_at,
    '1795669866.9396026' as _dlt_load_id, 'kw_1' as _dlt_id;
"""


def build(raw: Path, monkeypatch: pytest.MonkeyPatch, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)
    _ = build_sources(monkeypatch, raw, "postscript", namespace="postscript")


def test_subscribers_keep_opt_outs_and_link_only_real_shopify_customers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "postscript.duckdb"

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select subscriber_id, shopify_customer_id, can_send_promotional, "
        "can_send_transactional, cast(updated_at as varchar), "
        "properties ->> 'has_purchased', tags ->> 0 "
        "from postscript_staging.stg_postscript__subscribers order by 1",
    ) == [
        ("s_1", 5550001, True, True, "2026-11-01 10:00:00.25", "true", "vip"),
        ("s_2", None, False, True, "2026-11-01 10:00:00.25", "true", "vip"),
    ]
    assert rows(
        raw,
        "select keyword_id, keyword, triggered_count, cast(created_at as varchar) "
        "from postscript_staging.stg_postscript__keywords",
    ) == [("kw_1", "COZY", 12, "2025-01-01 00:00:00")]


def test_a_repeated_subscriber_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "postscript.duckdb"

    with pytest.raises(
        RuntimeError, match="unique_stg_postscript__subscribers_subscriber_id"
    ):
        build(
            raw,
            monkeypatch,
            "insert into raw_postscript.subscribers "
            "select * from raw_postscript.subscribers where id = 's_1';",
        )
