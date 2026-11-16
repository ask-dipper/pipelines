"""Customer raw contract rules beyond the schema snapshot."""

from __future__ import annotations

from analytics_ingestion.shopify import customer_model as model


def test_every_approved_group_is_declared() -> None:
    assert set(model.FIELD_GROUPS) >= {
        "names",
        "email",
        "phone",
        "addresses",
        "summaries",
        "statistics",
        "tags",
        "metafields",
        "tax_id",
        "company_contacts",
        "external_identities",
    }
    assert "external_identities" in model.EXCLUDED_GROUPS


def test_child_tables_key_on_shop_and_customer() -> None:
    for columns in model.NESTED_TABLES.values():
        names = [c.name for c in columns[:2]]
        assert names == ["shop_id", "customer_id"]
