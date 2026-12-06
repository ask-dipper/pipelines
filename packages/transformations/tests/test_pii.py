"""Explicit classification is required; lineage never supplies a default."""

import re
from pathlib import Path
from typing import cast

import pytest

from analytics_transformations import pii
from analytics_transformations.manifest_values import (
    mapping,
    read_json,
    sequence,
    text,
)
from analytics_transformations.pii import pii_problems, source_inventory
from tests.problems import messages

TOOLKIT = "analytics_toolkit"


def manifest(value: object) -> dict[str, object]:
    return {
        "metadata": {"project_name": "pii_fixture"},
        "nodes": {
            "model.pii_fixture.derived": {
                "resource_type": "model",
                "package_name": "pii_fixture",
                "name": "derived",
                "columns": {"customer_count": {"config": {"meta": {"pii": value}}}},
                "depends_on": {"nodes": ["source.pii_fixture.customers"]},
            }
        },
        "sources": {
            "source.pii_fixture.customers": {
                "resource_type": "source",
                "package_name": "pii_fixture",
                "columns": {"email": {"config": {"meta": {"pii": True}}}},
            }
        },
    }


@pytest.mark.parametrize("value", [None, "false", "true", 0, 1, [], {}])
def test_missing_or_non_boolean_declaration_fails(value: object) -> None:
    assert re.search(
        "derived.customer_count.*boolean", messages(pii_problems(manifest(value)))
    )


def test_only_dbt_column_config_meta_declares_pii() -> None:
    data = manifest(False)
    model = cast(dict[str, dict[str, object]], data["nodes"])[
        "model.pii_fixture.derived"
    ]
    model["columns"] = {"customer_count": {"meta": {"pii": False}}}
    assert re.search("customer_count.*boolean", messages(pii_problems(data)))


@pytest.mark.parametrize("value", [False, True])
def test_explicit_decision_is_not_inferred_from_upstream(value: bool) -> None:
    assert not pii_problems(manifest(value))


def test_disabled_sources_are_not_a_classification_escape() -> None:
    data = manifest(False)
    data["disabled"] = {
        "source.pii_fixture.disabled": [
            {
                "resource_type": "source",
                "package_name": "pii_fixture",
                "columns": {"email": {"description": "Email"}},
            }
        ]
    }
    assert re.search("disabled.email", messages(pii_problems(data)))


def test_empty_column_inventory_fails() -> None:
    data = manifest(False)
    data["sources"] = {
        "source.pii_fixture.empty": {
            "resource_type": "source",
            "package_name": "pii_fixture",
            "columns": {},
        }
    }
    assert re.search("empty.*columns", messages(pii_problems(data)))


def _toolkit_sources() -> dict[str, object]:
    """Every reviewed toolkit source, as the toolkit package declares it."""
    inventory = mapping(read_json(Path(pii.__file__).with_name("source_fields.json")))
    return {
        key: {
            "resource_type": "source",
            "package_name": TOOLKIT,
            "columns": {
                text(name): {"config": {"meta": {"pii": False}}}
                for name in sequence(columns)
            },
        }
        for key, columns in inventory.items()
    }


# The toolkit's own project, and a client project that installs it.
ROOTS = pytest.mark.parametrize("root", [TOOLKIT, "client"])


@ROOTS
def test_source_declaration_removal_cannot_reduce_reviewed_coverage(
    root: str,
) -> None:
    sources = _toolkit_sources()
    data: dict[str, object] = {"metadata": {"project_name": root}, "sources": sources}
    assert not pii_problems(data)
    key = "source.analytics_toolkit.shopify_orders.orders"
    source = mapping(sources[key])
    columns = mapping(source["columns"])
    del columns["email"]
    sources[key] = {**source, "columns": columns}
    assert re.search("orders.*email.*inventory", messages(pii_problems(data)))
    del sources[key]
    assert re.search("orders.*inventory", messages(pii_problems(data)))


@ROOTS
def test_new_source_fields_must_join_reviewed_inventory(root: str) -> None:
    sources = _toolkit_sources()
    key = "source.analytics_toolkit.new_source.new_table"
    sources[key] = {
        "resource_type": "source",
        "package_name": TOOLKIT,
        "columns": {"new_field": {"config": {"meta": {"pii": False}}}},
    }
    assert re.search(
        "new_field.*source_fields.json",
        messages(
            pii_problems({"metadata": {"project_name": root}, "sources": sources})
        ),
    )


def test_client_sources_declare_pii_per_column_outside_the_inventory() -> None:
    # The inventory reviews toolkit sources. A client's own source needs a
    # boolean decision on every declared column, reviewed in its repository.
    sources = _toolkit_sources()
    columns: dict[str, object] = {"target": {"config": {"meta": {"pii": False}}}}
    sources["source.client.sheets.targets"] = {
        "resource_type": "source",
        "package_name": "client",
        "columns": columns,
    }
    data = {"metadata": {"project_name": "client"}, "sources": sources}
    assert not pii_problems(data)
    columns["owner_email"] = {"description": "Owner"}
    assert re.search("targets.owner_email.*boolean", messages(pii_problems(data)))
    columns.clear()
    assert re.search("targets.*declare columns", messages(pii_problems(data)))


def test_client_models_declare_pii_beside_toolkit_models() -> None:
    data = manifest(None)
    data["metadata"] = {"project_name": "client"}
    model = cast(dict[str, dict[str, object]], data["nodes"])[
        "model.pii_fixture.derived"
    ]
    model["package_name"] = "client"
    data["sources"] = _toolkit_sources()
    assert re.search("derived.customer_count.*boolean", messages(pii_problems(data)))


def test_source_inventory_proposes_toolkit_sources_including_disabled() -> None:
    data = manifest(None)
    data["metadata"] = {"project_name": "client"}
    data["disabled"] = {
        "source.analytics_toolkit.shop.retired": [
            {
                "resource_type": "source",
                "package_name": TOOLKIT,
                "columns": {"phone": {}, "address": {}},
            }
        ],
        "source.client.sheets.ignored": [
            {
                "resource_type": "source",
                "package_name": "client",
                "columns": {"x": {}},
            }
        ],
    }
    assert source_inventory(data) == {
        "source.analytics_toolkit.shop.retired": ["address", "phone"],
    }
