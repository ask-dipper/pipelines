"""A history trim cannot leave retained copies in downstream dbt relations."""

import pytest

from analytics_transformations.defs.dbt_history_trim_check import check_manifest


def manifest(kind: str, materialized: str) -> dict[str, object]:
    return {
        "sources": {
            "source.toolkit.orders.orders": {
                "source_name": "shopify_orders",
                "schema": "custom_orders",
            }
        },
        "child_map": {
            "source.toolkit.orders.orders": ["model.toolkit.staging"],
            "model.toolkit.staging": ["model.client.sales"],
        },
        "nodes": {
            "model.toolkit.staging": {
                "resource_type": "model",
                "config": {"materialized": "view"},
            },
            "model.client.sales": {
                "resource_type": kind,
                "config": {"materialized": materialized},
            },
            "model.client.unrelated": {
                "resource_type": "snapshot",
                "config": {"materialized": "snapshot"},
            },
        },
    }


def test_trim_refuses_when_the_project_does_not_identify_the_trimmed_source() -> None:
    with pytest.raises(ValueError, match="does not declare a dbt source"):
        check_manifest(manifest("model", "table"), "shopify_sessions", "sessions_raw")


def test_rebuilt_tables_and_views_can_follow_a_trim() -> None:
    check_manifest(manifest("model", "table"), "shopify_orders", "custom_orders")


@pytest.mark.parametrize(
    ("kind", "materialized"), [("model", "incremental"), ("snapshot", "snapshot")]
)
def test_trim_refuses_a_downstream_relation_that_keeps_its_own_history(
    kind: str, materialized: str
) -> None:
    with pytest.raises(ValueError, match=r"model\.client\.sales"):
        check_manifest(manifest(kind, materialized), "shopify_orders", "custom_orders")
