"""Compiled model SQL reads only what ``ref()`` and ``source()`` declare."""

import pytest

from analytics_transformations.compiled_reads import (
    compiled_read_problems,
    undeclared_reads,
)
from analytics_transformations.manifest_values import Problem

ORDERS = '"warehouse"."ci_staging"."stg_shopify__orders"'
DECLARED = frozenset(
    {
        ("warehouse", "ci_staging", "stg_shopify__orders"),
        ("warehouse", "raw_shopify", "orders"),
    }
)


def reads(sql: str, dialect: str = "duckdb") -> list[str]:
    return undeclared_reads(sql, DECLARED, dialect=dialect)


@pytest.mark.parametrize(
    "sql",
    [
        f'select * from {ORDERS} join "warehouse"."raw_shopify"."orders" as t on true',
        "with a as (select 1 as x), b (x) as (select x from a) select * from b, a",
        # #276: FROM inside a value function or a comparison reads nothing.
        f"select extract(year from cast(o.created_at as date)) from {ORDERS} as o",
        f"select trim(leading '0' from coalesce(a, b)) from {ORDERS}",
        f"select * from {ORDERS} where a is not distinct\nfrom b.x",
        f"select * from {ORDERS} cross join range(3) as r (n)",
        "select * from (select 1) as one cross join unnest([1, 2]) as n (value)",
        "with a as (with b as (select 1) select * from b) select * from a",
        "with recursive t as (select 1 as n union all select n from t) select * from t",
        f"select * from {ORDERS} where id in (select id from {ORDERS})",
        # dbt inlines an ephemeral model as a CTE.
        "with __dbt__cte__int_x as (select 1 as n) select * from __dbt__cte__int_x",
        "-- select * from raw.orders\nselect 'from raw.orders' as note",
    ],
)
def test_declared_and_local_relations_pass(sql: str) -> None:
    assert reads(sql) == []


@pytest.mark.parametrize(
    "sql",
    [
        "select * from o, lateral flatten(input => o.tags) as tag",
        "select * from table(flatten(input => parse_json('[]')))",
        "select * from table(generator(rowcount => 3))",
        "select * from table(split_to_table('a,b', ','))",
    ],
)
def test_snowflake_row_functions_pass(sql: str) -> None:
    sql = sql.replace("from o,", f"from {ORDERS} as o,")
    assert reads(sql, "snowflake") == []


@pytest.mark.parametrize(
    ("sql", "found"),
    [
        # #276: a macro that renders the FROM, a second relation in a FROM
        # list, a parenthesized relation, and a conditional ref().
        ("select * from raw_shopify.orders", "raw_shopify.orders"),
        (
            f"select * from {ORDERS} as a, raw_shopify.orders as o",
            "raw_shopify.orders",
        ),
        ("select * from (raw_shopify.orders)", "raw_shopify.orders"),
        ("select * from analytics.main.fct_x as x", "analytics.main.fct_x"),
        ("with a as (select * from raw.orders) select * from a", "raw.orders"),
        ("select * from orders", "orders"),
        ("select * from 'b.csv'", '"b.csv"'),
        ("select * from read_parquet('s3://raw/orders.parquet')", "read_parquet(...)"),
        # #276: SQL the parser cannot read fails rather than passing unread.
        (
            "select 1 where exists (table raw_shopify.orders)",
            "SQL the check cannot parse (Expecting ). Line 1, Col: 40.)",
        ),
    ],
)
def test_undeclared_reads_are_reported(sql: str, found: str) -> None:
    assert reads(sql) == [found]


@pytest.mark.parametrize(
    ("sql", "found"),
    [
        ("select * from identifier('raw.shop.orders')", "identifier(...)"),
        ("select * from table('raw.shop.orders')", "table(...)"),
        ("select * from table(my_udtf(1))", "table(...)"),
        ("select * from @raw_stage/orders.csv", "a stage"),
    ],
)
def test_undeclared_snowflake_reads_are_reported(sql: str, found: str) -> None:
    assert reads(sql, "snowflake") == [found]


def _manifest(sql: str, *, connections: bool = False) -> dict[str, object]:
    return {
        "metadata": {"project_name": "client", "adapter_type": "duckdb"},
        "nodes": {
            "model.client.fct_orders": {
                "resource_type": "model",
                "package_name": "client",
                "name": "fct_orders",
                "language": "sql",
                "relation_name": '"warehouse"."ci_marts"."fct_orders"',
                "depends_on": {
                    "nodes": [
                        "model.analytics_toolkit.int_x",
                        "source.analytics_toolkit.veracore.packages",
                    ]
                },
                "compiled_code": sql,
            },
            "model.analytics_toolkit.int_x": {
                "resource_type": "model",
                "package_name": "analytics_toolkit",
                "name": "int_x",
                "language": "sql",
                "relation_name": None,
                "depends_on": {"nodes": ["model.analytics_toolkit.stg_z"]},
            },
            "model.analytics_toolkit.stg_z": {
                "resource_type": "model",
                "package_name": "analytics_toolkit",
                "name": "stg_z",
                "language": "sql",
                "relation_name": '"warehouse"."ci_staging"."stg_z"',
                "depends_on": {"nodes": ["model.other.stg_y"]},
            },
            "model.other.stg_y": {
                "resource_type": "model",
                "package_name": "other",
                "name": "stg_y",
                "language": "sql",
                "relation_name": '"warehouse"."main"."stg_y"',
                "compiled_code": "select * from raw.anything",
            },
        },
        "sources": {
            "source.analytics_toolkit.veracore.packages": {
                "source_name": "veracore",
                "relation_name": '"warehouse"."raw_veracore"."packages"',
                "meta": {"connections": True} if connections else {},
            }
        },
    }


def test_a_manifest_reports_each_governed_model_once_per_read() -> None:
    sql = (
        'select * from "warehouse"."ci_marts"."fct_orders" '
        'join "warehouse"."raw_veracore"."packages" on true '
        "join raw_veracore_west.packages on true"
    )

    assert compiled_read_problems(_manifest(sql)) == [
        Problem(
            "compiled_reads",
            "model.client.fct_orders",
            "fct_orders reads raw_veracore_west.packages without ref() or source()",
        )
    ]


def test_a_connection_source_is_declared_in_each_connections_schema() -> None:
    sql = (
        'select * from "warehouse"."raw_veracore_west"."packages" union all '
        "select * from raw_veracore_east.packages"
    )

    assert compiled_read_problems(_manifest(sql, connections=True)) == []
    assert compiled_read_problems(
        _manifest("select * from raw_veracore_west.orders", connections=True)
    ) == [
        Problem(
            "compiled_reads",
            "model.client.fct_orders",
            "fct_orders reads raw_veracore_west.orders without ref() or source()",
        )
    ]


def test_an_ephemeral_models_reads_are_declared() -> None:
    # int_x is ephemeral: dbt inlines it, so its ref to stg_z is in the SQL.
    sql = (
        'with __dbt__cte__int_x as (select * from "warehouse"."ci_staging"."stg_z") '
        "select * from __dbt__cte__int_x"
    )

    assert compiled_read_problems(_manifest(sql)) == []
    # A relation stg_z itself reads is not one fct_orders may name.
    assert compiled_read_problems(
        _manifest('select * from "warehouse"."main"."stg_y"')
    ) == [
        Problem(
            "compiled_reads",
            "model.client.fct_orders",
            'fct_orders reads "warehouse"."main"."stg_y" without ref() or source()',
        )
    ]


def test_a_deferring_build_may_read_a_dependency_where_the_state_built_it() -> None:
    sql = 'select * from "warehouse"."main_staging"."stg_z"'
    state = {
        "nodes": {
            "model.analytics_toolkit.stg_z": {
                "relation_name": '"warehouse"."main_staging"."stg_z"'
            },
            "model.other.stg_y": {"relation_name": '"warehouse"."main"."stg_y"'},
        }
    }

    assert compiled_read_problems(_manifest(sql), state=state) == []
    assert len(compiled_read_problems(_manifest(sql))) == 1
    # Only a dependency's state relation: stg_y is no dependency of fct_orders.
    unrelated = _manifest('select * from "warehouse"."main"."stg_y"')
    assert len(compiled_read_problems(unrelated, state=state)) == 1
