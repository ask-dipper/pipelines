"""Shopify company contacts stage one row per contact and company location,
the grain ingestion designs, so a pair read twice fails its key test."""

from pathlib import Path

import pytest

from tests.customer_fixtures import write_customers
from tests.model_build import Staging, rows, utc

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("+path:models/staging/shopify_customers")
ROOT = Path(__file__).parents[1]
CONTACTS = "raw_shopify_customers.customers__company_contacts"
STAGING = Staging(("shopify_customers",), namespace="customers")


def contact(location: str) -> str:
    """Insert customer-1's contact-1 at ``location``."""
    return (
        f"insert into {CONTACTS} values ('shop-1', 'customer-1', "
        f"'contact-1', 'company-1', '{location}', false, 'Buyer');"
    )


def test_a_contact_has_a_row_for_each_of_its_locations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "customers.duckdb"
    write_customers(raw)

    _ = STAGING.build(monkeypatch, raw, contact(""))

    # A contact without a location has an empty one, so the key holds no NULL.
    assert rows(
        raw,
        "select company_contact_id, company_location_id "
        "from customers_staging.stg_shopify_customers__company_contacts "
        "where shop_id = 'shop-1' and customer_id = 'customer-1' order by 2",
    ) == [("contact-1", ""), ("contact-1", "location-1")]
    # Instants are UTC without a zone; contact details pass through as read.
    assert rows(
        raw,
        "select shop_id, customer_id, email_address, created_at, updated_at "
        "from customers_staging.stg_shopify_customers__customers order by 1, 2",
    ) == [
        (shop, customer, "fixture@example.com", utc(2026, 10, 1), utc(2026, 10, 17))
        for shop, customer in (
            ("shop-1", "customer-1"),
            ("shop-1", "customer-2"),
            ("shop-2", "customer-1"),
        )
    ]
    # Each shop's field-group access becomes one row per shop.
    assert rows(
        raw,
        "select shop_id, email_access_status, external_identities_access_status "
        "from customers_staging.stg_shopify_customers__profile_access order by 1",
    ) == [("shop-1", "available", "available"), ("shop-2", "available", "available")]
    # Every model stages the fixture's rows, so a filter or join that drops
    # them all fails here.
    models = sorted(
        path.stem
        for path in (ROOT / "dbt/models/staging/shopify_customers").glob("stg_*.sql")
    )
    assert len(models) == 8
    assert [
        model
        for model in models
        if rows(raw, f"select count(*) from customers_staging.{model}") == [(0,)]
    ] == []


def test_a_contact_read_twice_for_one_location_fails_its_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "customers.duckdb"
    write_customers(raw)

    with pytest.raises(
        RuntimeError, match="shopify_customers_company_contacts_unique_key"
    ):
        _ = STAGING.build(monkeypatch, raw, contact("location-1"))
