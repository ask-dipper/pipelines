"""Customers read by update window, every customer's summaries, and deleted
customers pruned from raw, against the offline Admin GraphQL fake."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import Metadata, load
from analytics_ingestion.shopify.customer_model import FIELD_GROUPS, NESTED_TABLES
from analytics_ingestion.shopify.customer_source import TABLES, windowed
from analytics_ingestion.shopify.errors import SourceError
from tests.customer_fakes import (
    FakeCustomerShop,
    address,
    contact,
    customer,
    metafield,
)
from tests.duckdb_reads import raw_count, raw_rows
from tests.no_sleep import no_sleep
from tests.shopify_fakes import at
from tests.source_environment import write_settings

START = at("2026-10-01T00:00:00Z")
END = at("2026-10-01T01:00:00Z")
DATABASE = "state/shopify_customers/local/shopify_customers.duckdb"
FIRST = "gid://shopify/Customer/1"
APPROVED = frozenset(
    {("custom", "birthday"), *(("custom", f"k{n}") for n in range(1, 131))}
)


def run(
    root: Path,
    shop: FakeCustomerShop,
    tables: list[str] | None = None,
    window: tuple[datetime, datetime] = (START, END),
    collect_tax_id: bool = True,
) -> Metadata:
    source = windowed(collect_tax_id, APPROVED, transport=shop, sleeper=no_sleep)
    return load(source, write_settings(root), window, tables)


def query(root: Path, sql: str, *args: object) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql, *args)


def ids(root: Path) -> list[tuple[object, ...]]:
    return query(root, "select customer_id from shopify_customers_raw.customers")


def count(root: Path, table: str) -> int:
    return raw_count(root / DATABASE, f"shopify_customers_raw.{table}")


def test_the_manifest_is_customers_and_two_snapshots() -> None:
    assert [(t.name, t.primary_key, t.window_field, t.prunes) for t in TABLES] == [
        ("customers", ("shop_id", "customer_id"), "updated_at", None),
        ("customer_summaries", ("shop_id", "customer_id"), None, "customers"),
        ("customer_field_access", ("shop_id", "field_group"), None, None),
    ]


def test_a_load_keeps_each_profile_with_every_child(tmp_path: Path) -> None:
    shop = FakeCustomerShop(page_size=2)
    shop.add(
        customer(
            1,
            addresses=[address(n) for n in range(11, 36)],
            metafields=[
                *[metafield(n, key=f"k{n}") for n in range(1, 131)],
                metafield(200, namespace="Secret_vault", key="x"),
            ],
            contacts=[contact(5, list(range(1, 61)))],
        )
    )
    shop.add(customer(2, addresses=[]))
    shop.add(customer(3))
    # Updated before the window: summarised, not read.
    shop.add(customer(4, updated="2020-01-01T00:00:00Z"))

    report = run(tmp_path, shop)

    assert (
        report["customers_rows"],
        report["customer_summaries_rows"],
        report["customer_field_access_rows"],
    ) == (3, 4, len(FIELD_GROUPS) + 1)
    [row] = query(
        tmp_path,
        "select first_name, email_address, is_email_format_valid, sms_marketing_state,"
        " whatsapp_marketing_state, tax_id from shopify_customers_raw.customers"
        " where customer_id = ?",
        FIRST,
    )
    # A missing channel object is never an explicit state.
    assert row == ("Ada", "ada1@example.invalid", True, "SUBSCRIBED", None, "TAX-1")
    assert query(
        tmp_path,
        "select shopify_order_count, shopify_lifetime_spent_amount::varchar,"
        " shopify_last_order_id, shopify_rfm_group"
        " from shopify_customers_raw.customer_summaries where customer_id = ?",
        FIRST,
    ) == [(3, "123.456789012", "gid://shopify/Order/9", "CHAMPIONS")]
    assert query(
        tmp_path,
        "select count(*), sum(case when is_default_address then 1 else 0 end)"
        " from shopify_customers_raw.customers__addresses where customer_id = ?",
        FIRST,
    ) == [(25, 1)]
    # Secret-capable metafields never reach the destination.
    assert query(
        tmp_path,
        "select distinct namespace from shopify_customers_raw.customers__metafields",
    ) == [("custom",)]
    assert count(tmp_path, "customers__metafields") == 130
    assert count(tmp_path, "customers__company_contacts") == 60


def test_a_later_load_replaces_a_changed_customer_and_its_children(
    tmp_path: Path,
) -> None:
    shop = FakeCustomerShop()
    shop.add(customer(1, addresses=[address(1), address(2)], tags=["a", "b"]))
    _ = run(tmp_path, shop)

    shop.add(
        customer(
            1,
            updated="2026-10-01T01:30:00Z",
            addresses=[address(2, city="Salem")],
            tags=[],
        )
    )
    _ = run(tmp_path, shop, window=(END, at("2026-10-01T02:00:00Z")))

    assert query(
        tmp_path, "select city from shopify_customers_raw.customers__addresses"
    ) == [("Salem",)]
    assert count(tmp_path, "customers__tags") == 0
    assert query(
        tmp_path, "select updated_at from shopify_customers_raw.customers"
    ) == [(at("2026-10-01T01:30:00Z"),)]


def test_a_deleted_customer_leaves_raw_with_its_children(tmp_path: Path) -> None:
    shop = FakeCustomerShop(page_size=1)
    shop.add(customer(1, tags=["vip"]))
    shop.add(customer(2, tags=["new"]))
    _ = run(tmp_path, shop)

    del shop.customers[FIRST]
    _ = run(tmp_path, shop, ["customer_summaries"])

    assert ids(tmp_path) == [("gid://shopify/Customer/2",)]
    assert query(tmp_path, "select tag from shopify_customers_raw.customers__tags") == [
        ("new",)
    ]
    assert count(tmp_path, "customers__addresses") == 1
    assert count(tmp_path, "customer_summaries") == 1


def test_a_customer_changed_after_the_listing_began_is_kept(tmp_path: Path) -> None:
    shop = FakeCustomerShop()
    # Updated after the load starts, as one created mid-load would be.
    shop.add(customer(1, updated="2999-01-01T00:00:00Z"))
    _ = run(tmp_path, shop, window=(START, at("3000-01-01T00:00:00Z")))
    shop.hidden = {FIRST}

    _ = run(tmp_path, shop, ["customer_summaries"])

    assert count(tmp_path, "customers") == 1


def test_a_customer_deleted_during_the_read_is_left_out(tmp_path: Path) -> None:
    shop = FakeCustomerShop()
    shop.add(customer(1, addresses=[address(n) for n in range(11, 36)]))
    shop.add(customer(2))

    def delete(fake: FakeCustomerShop) -> None:
        _ = fake.customers.pop(FIRST, None)

    shop.on_follow = delete

    _ = run(tmp_path, shop, ["customers"])

    assert ids(tmp_path) == [("gid://shopify/Customer/2",)]


def test_a_denied_group_is_null_and_recorded(tmp_path: Path) -> None:
    shop = FakeCustomerShop()
    shop.denied = {"names", "email", "statistics"}
    shop.unsupported = {"tax_id", "whatsapp_consent"}
    shop.add(customer(1))

    _ = run(tmp_path, shop)

    assert query(
        tmp_path,
        "select first_name, email_address, phone_number, tax_id"
        " from shopify_customers_raw.customers",
    ) == [(None, None, "+15550100", None)]
    assert query(
        tmp_path,
        "select shopify_order_count, shopify_rfm_group"
        " from shopify_customers_raw.customer_summaries",
    ) == [(3, None)]
    statuses = {
        str(group): str(status)
        for group, status in query(
            tmp_path,
            "select field_group, status"
            " from shopify_customers_raw.customer_field_access",
        )
    }
    assert set(statuses) == {*FIELD_GROUPS, "whatsapp_consent"}
    assert statuses["names"] == "access_denied"
    assert statuses["tax_id"] == "unsupported"
    assert statuses["external_identities"] == "excluded"
    assert statuses["tags"] == "available"


def test_tax_ids_need_an_explicit_collection_decision(tmp_path: Path) -> None:
    shop = FakeCustomerShop()
    shop.add(customer(1))

    _ = run(tmp_path, shop, collect_tax_id=False)

    assert query(tmp_path, "select tax_id from shopify_customers_raw.customers") == [
        (None,)
    ]
    assert query(
        tmp_path,
        "select status from shopify_customers_raw.customer_field_access"
        " where field_group = 'tax_id'",
    ) == [("excluded",)]


def test_child_tables_exist_for_a_store_without_children(tmp_path: Path) -> None:
    shop = FakeCustomerShop()
    shop.add(customer(1, addresses=[], tags=[], contacts=[contact(2, [])]))

    _ = run(tmp_path, shop)

    for path in NESTED_TABLES:
        name = "customers__" + "__".join(path)
        expected = 1 if path in {("tax_exemptions",), ("company_contacts",)} else 0
        assert count(tmp_path, name) == expected, name
    # A contact without a role assignment has an empty location, never NULL.
    assert query(
        tmp_path,
        "select company_location_id from"
        " shopify_customers_raw.customers__company_contacts",
    ) == [("",)]


def test_a_missing_scope_fails_the_load(tmp_path: Path) -> None:
    shop = FakeCustomerShop(scopes=["read_orders"])

    # Checked before the read, with the field groups' access.
    with pytest.raises(SourceError, match="read_customers"):
        _ = run(tmp_path, shop)


def test_a_contract_break_fails_the_load_without_customer_values(
    tmp_path: Path,
) -> None:
    shop = FakeCustomerShop()
    broken = customer(1)
    broken["defaultAddress"] = {"id": "gid://shopify/MailingAddress/999"}
    shop.add(broken)

    with pytest.raises(PipelineStepFailed, match="Default address") as failure:
        _ = run(tmp_path, shop)

    assert "Lovelace" not in str(failure.value)
    assert "Main St" not in str(failure.value)
