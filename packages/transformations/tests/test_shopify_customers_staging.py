"""Shopify company contacts stage one row per contact and company location,
the grain ingestion designs, so a pair read twice fails its key test."""

from pathlib import Path

import duckdb
import pytest

from tests.customer_fixtures import write_customers
from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("+path:models/staging/shopify_customers")
CONTACTS = "raw_shopify_customers.customers__company_contacts"


def add_contact(raw: Path, location: str) -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(
            f"insert into {CONTACTS} values ('shop-1', 'customer-1', "
            "'contact-1', 'company-1', ?, false, 'Buyer')",
            [location],
        )


def build(raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _ = build_sources(monkeypatch, raw, "shopify_customers", namespace="customers")


def test_a_contact_has_a_row_for_each_of_its_locations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "customers.duckdb"
    write_customers(raw)
    add_contact(raw, "")

    build(raw, monkeypatch)

    # A contact without a location has an empty one, so the key holds no NULL.
    assert rows(
        raw,
        "select company_contact_id, company_location_id "
        "from customers_staging.stg_shopify_customers__company_contacts "
        "where shop_id = 'shop-1' and customer_id = 'customer-1' order by 2",
    ) == [("contact-1", ""), ("contact-1", "location-1")]


def test_a_contact_read_twice_for_one_location_fails_its_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "customers.duckdb"
    write_customers(raw)
    add_contact(raw, "location-1")

    with pytest.raises(
        RuntimeError, match="shopify_customers_company_contacts_unique_key"
    ):
        build(raw, monkeypatch)
