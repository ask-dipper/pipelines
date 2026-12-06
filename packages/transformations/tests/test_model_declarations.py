"""Model declarations for every model, and test blocking."""

import re
from typing import cast

import pytest

from analytics_transformations.model_declarations import (
    declaration_problems,
    documentation_problems,
)
from tests.problems import messages

MODEL = "model.fixture.stg_shop__orders"


def _test(
    name: str,
    kind: str | None,
    column: str | None = None,
    *,
    severity: str = "ERROR",
    blocking: object = True,
    model: str = MODEL,
) -> dict[str, object]:
    meta: dict[str, object] = {} if blocking is None else {"blocking": blocking}
    node: dict[str, object] = {
        "resource_type": "test",
        "package_name": "fixture",
        "name": name,
        "depends_on": {"nodes": [model]},
        "config": {"severity": severity, "meta": meta},
    }
    if kind is not None:
        node["test_metadata"] = {"name": kind, "kwargs": {"column_name": column}}
    return node


def manifest(
    meta: dict[str, object] | None = None, *tests: dict[str, object]
) -> dict[str, object]:
    declared: dict[str, object] = (
        {
            "owner": "Analytics Platform",
            "grain": "One row per order",
            "key": ["order_id"],
        }
        if meta is None
        else meta
    )
    if not tests:
        tests = (
            _test("not_null_order_id", "not_null", "order_id"),
            _test("unique_order_id", "unique", "order_id"),
        )
    return {
        "metadata": {"project_name": "fixture"},
        "nodes": {
            MODEL: {
                "resource_type": "model",
                "package_name": "fixture",
                "name": "stg_shop__orders",
                "original_file_path": "models/staging/shop/stg_shop__orders.sql",
                "description": "Shop orders, one row per order.",
                "config": {"meta": declared},
                "columns": {
                    "order_id": {"description": "Order identity."},
                    "shop_id": {"description": "Shop identity."},
                },
            },
            **{f"test.fixture.{t['name']}": t for t in tests},
        },
    }


def test_declared_single_key_with_blocking_tests_passes() -> None:
    assert not declaration_problems(manifest())


def _unique_combination(name: str, *columns: str) -> dict[str, object]:
    node = _test(name, None)
    node["test_metadata"] = {
        "name": "unique_combination",
        "kwargs": {"columns": list(columns)},
    }
    return node


def test_composite_key_requires_unique_check_over_the_key() -> None:
    meta: dict[str, object] = {
        "owner": "Analytics Platform",
        "grain": "One row per order",
        "key": ["shop_id", "order_id"],
    }
    tests = (
        _test("not_null_shop_id", "not_null", "shop_id"),
        _test("not_null_order_id", "not_null", "order_id"),
    )
    for unique_check in (
        None,
        _test("orders_unique", "not_null", "order_id"),
        _test("orders_unique", None),
        _unique_combination("orders_unique", "order_id"),
    ):
        extra = () if unique_check is None else (unique_check,)
        assert re.search(
            "unique", messages(declaration_problems(manifest(meta, *tests, *extra)))
        )
    assert not declaration_problems(
        manifest(
            meta, *tests, _unique_combination("orders_unique", "order_id", "shop_id")
        )
    )


def test_reason_replaces_key_and_its_tests() -> None:
    meta: dict[str, object] = {
        "owner": "Analytics Platform",
        "grain": "One row per order observation",
        "no_unique_key_reason": "Observations repeat until deduplicated downstream.",
    }
    assert not declaration_problems(manifest(meta, _test("any_check", None)))


@pytest.mark.parametrize(
    "meta",
    [
        {"grain": "One row per order", "key": ["order_id"]},
        {"owner": "Analytics Platform", "key": ["order_id"]},
        {"owner": "Analytics Platform", "grain": "One row per order"},
        {
            "owner": "Analytics Platform",
            "grain": "One row per order",
            "key": ["order_id"],
            "no_unique_key_reason": "Both is ambiguous.",
        },
        {
            "owner": "Analytics Platform",
            "grain": "One row per order",
            "key": ["missing"],
        },
    ],
)
def test_incomplete_declaration_fails(meta: dict[str, object]) -> None:
    assert declaration_problems(manifest(meta))


def test_declared_key_requires_blocking_key_tests() -> None:
    assert re.search(
        "not-null",
        messages(
            declaration_problems(
                manifest(None, _test("unique_order_id", "unique", "order_id"))
            )
        ),
    )
    assert re.search(
        "unique",
        messages(
            declaration_problems(
                manifest(None, _test("not_null_order_id", "not_null", "order_id"))
            )
        ),
    )
    warned = _test(
        "unique_order_id", "unique", "order_id", severity="WARN", blocking=False
    )
    assert re.search(
        "unique",
        messages(
            declaration_problems(
                manifest(
                    None, _test("not_null_order_id", "not_null", "order_id"), warned
                )
            )
        ),
    )


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        ("where", "1=0"),
        ("limit", 0),
        ("error_if", ">1000000000"),
        ("fail_calc", "0"),
    ],
)
def test_a_key_test_that_may_not_fail_does_not_block(
    setting: str, value: object
) -> None:
    for kind, message in (("not_null", "not-null"), ("unique", "unique test")):
        tests = {
            name: _test(f"{name}_order_id", name, "order_id")
            for name in ("not_null", "unique")
        }
        config = cast(dict[str, object], tests[kind]["config"])
        config[setting] = value

        found = messages(declaration_problems(manifest(None, *tests.values())))

        assert re.search(message, found), (setting, kind)
        assert setting in found, (setting, kind)


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        ("warn_if", "!=0"),
        ("error_if", " != 0 "),
        ("where", None),
        ("limit", None),
        # An error test fails on error_if alone, and one failing row fails it.
        ("warn_if", ">1000000000"),
        ("limit", 1),
    ],
)
def test_dbt_defaults_still_block(setting: str, value: object) -> None:
    tests = (
        _test("not_null_order_id", "not_null", "order_id"),
        _test("unique_order_id", "unique", "order_id"),
    )
    for test in tests:
        cast(dict[str, object], test["config"])[setting] = value

    assert not declaration_problems(manifest(None, *tests))


@pytest.mark.parametrize(
    ("severity", "blocking"),
    [("ERROR", None), ("ERROR", False), ("WARN", True), ("WARN", None)],
)
def test_obsolete_blocking_metadata_does_not_override_severity(
    severity: str, blocking: object
) -> None:
    extra = _test("other_check", None, severity=severity, blocking=blocking)
    assert not declaration_problems(manifest(None, *manifest_tests(), extra))


def test_warning_that_does_not_block_is_allowed() -> None:
    extra = _test("advisory_check", None, severity="WARN", blocking=False)
    assert not declaration_problems(manifest(None, *manifest_tests(), extra))


def test_marts_need_declarations() -> None:
    value = manifest()
    nodes = cast(dict[str, dict[str, object]], value["nodes"])
    nodes["model.fixture.fct_orders"] = {
        "resource_type": "model",
        "package_name": "fixture",
        "original_file_path": "models/marts/fct_orders.sql",
        "config": {"meta": {}},
    }
    assert re.search(
        "fct_orders: declare meta owner and grain",
        messages(declaration_problems(value)),
    )


def test_package_resources_are_out_of_scope() -> None:
    value = manifest()
    nodes = cast(dict[str, dict[str, object]], value["nodes"])
    nodes["model.other.stg_other__rows"] = {
        "resource_type": "model",
        "package_name": "other",
        "original_file_path": "models/staging/stg_other__rows.sql",
        "config": {"meta": {}},
    }
    nodes["test.other.check"] = _test("check", None, blocking=None, model="x")
    nodes["test.other.check"]["package_name"] = "other"
    assert not declaration_problems(value)


def test_client_root_governs_toolkit_package_models() -> None:
    value = manifest()
    value["metadata"] = {"project_name": "client"}
    nodes = cast(dict[str, dict[str, object]], value["nodes"])
    nodes["model.analytics_toolkit.stg_shop__lines"] = {
        "resource_type": "model",
        "package_name": "analytics_toolkit",
        "original_file_path": "models/staging/shop/stg_shop__lines.sql",
        "config": {"meta": {}},
    }
    assert re.search(
        "stg_shop__lines: declare meta owner", messages(declaration_problems(value))
    )
    # The fixture's own package is now an ungoverned installed package.
    del nodes["model.analytics_toolkit.stg_shop__lines"]
    assert not declaration_problems(value)


def manifest_tests() -> tuple[dict[str, object], ...]:
    return (
        _test("not_null_order_id", "not_null", "order_id"),
        _test("unique_order_id", "unique", "order_id"),
    )


def documented() -> dict[str, object]:
    value = manifest()
    nodes = cast(dict[str, dict[str, object]], value["nodes"])
    nodes[MODEL]["config"] = {
        "schema": "staging",
        "meta": {"schema_description": "Source-shaped staging views."},
    }
    value["sources"] = {
        "source.fixture.shop.orders": {
            "resource_type": "source",
            "package_name": "fixture",
            "source_description": "Raw shop data loaded by ingestion.",
            "description": "One row per raw order.",
        },
        "source.other.shop.orders": {"package_name": "other"},
    }
    return value


def test_documented_models_and_sources_pass() -> None:
    assert not documentation_problems(documented())


@pytest.mark.parametrize(
    ("path", "message"),
    [
        (("nodes", MODEL, "description"), "model description"),
        (("nodes", MODEL, "config", "meta", "schema_description"), "schema"),
        (
            ("sources", "source.fixture.shop.orders", "source_description"),
            "source description",
        ),
        (("sources", "source.fixture.shop.orders", "description"), "table"),
    ],
)
@pytest.mark.parametrize("blank", [None, " "])
def test_missing_documentation_fails(
    path: tuple[str, ...], message: str, blank: str | None
) -> None:
    value = documented()
    parent = value
    for key in path[:-1]:
        parent = cast(dict[str, object], parent[key])
    if blank is None:
        del parent[path[-1]]
    else:
        parent[path[-1]] = blank
    assert re.search(message, messages(documentation_problems(value)))


def test_one_description_per_schema() -> None:
    value = documented()
    nodes = cast(dict[str, dict[str, object]], value["nodes"])
    other = dict(nodes[MODEL])
    other["config"] = {
        "schema": "staging",
        "meta": {"schema_description": "A different meaning."},
    }
    nodes["model.fixture.stg_shop__lines"] = other
    assert re.search("one schema_description", messages(documentation_problems(value)))
