"""BigQuery and Snowflake connections in client.yaml: each a named block of
tables, parsed into a typed connection or refused with the setting's path."""

from datetime import date

import pytest

from analytics_client_config import (
    BigQueryConnection,
    ConfigError,
    Refresh,
    SnowflakeConnection,
    SqlTable,
    parse,
)
from tests.test_config import FULL, MINIMAL

CONNECTION = """sources:
  bigquery:
    vendor:
      project: p
      dataset: d
      billing_project: b
      location: US
      history_start: 2024-01-01
"""
# A Snowflake connection named like CONNECTION's BigQuery one.
SNOWFLAKE = (
    CONNECTION
    + "      tables: {t: {}}\n"
    + """  snowflake:
    vendor:
      database: HEAP
      schema: main
      warehouse: LOADING
      history_start: 2024-01-01
"""
)


def test_each_connection_parses_its_tables() -> None:
    config = parse(FULL)

    assert config.enabled("bigquery.goodday")
    assert config.enabled("snowflake.heap")
    assert config.sources.bigquery == {
        "goodday": BigQueryConnection(
            project="vendor-project",
            dataset="exports",
            billing_project="billing-project",
            location="US",
            history_start=date(2024, 1, 1),
            schedule=Refresh("weekly"),
            tables={
                "inventory_by_item": SqlTable(keep_history=True),
                "orders": SqlTable("updated_at", ("order_id",)),
            },
        )
    }
    assert config.sources.snowflake == {
        "heap": SnowflakeConnection(
            database="HEAP_SHARE",
            schema="main",
            warehouse="LOADING",
            history_start=date(2024, 1, 1),
            schedule=Refresh("daily"),
            tables={
                "users": SqlTable(),
                "all_events": SqlTable("time", ("event_id",)),
            },
        )
    }


def test_a_windowed_table_may_skip_its_keys_read() -> None:
    config = parse(
        MINIMAL
        + SNOWFLAKE.replace("  snowflake:\n    vendor:", "  snowflake:\n    other:")
        + "      tables:\n"
        + "        sessions: {window_column: time, primary_key: [user_id, session_id],"
        + " prune_deletes: false}\n"
        + "        events: {window_column: time, primary_key: [event_id],"
        + " prune_deletes: true}\n"
    )

    assert config.sources.snowflake["other"].tables == {
        "sessions": SqlTable("time", ("user_id", "session_id"), prune_deletes=False),
        "events": SqlTable("time", ("event_id",)),
    }


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        (
            "sources:\n  bigquery:\n    shopify_orders: {}\n",
            r"bigquery\.shopify_orders must not reuse a source name",
        ),
        (
            "sources:\n  bigquery:\n    Vendor: {}\n",
            r"bigquery\.Vendor must match",
        ),
        (
            CONNECTION,
            r"bigquery\.vendor\.tables must be a nonempty mapping",
        ),
        (
            CONNECTION + "      tables: {t: {mode: snapshot}}\n",
            r"tables\.t\.mode is not a setting",
        ),
        (
            CONNECTION + "      tables: {t: {window_column: updated_at}}\n",
            r"tables\.t\.primary_key must be a nonempty list",
        ),
        (
            CONNECTION + "      tables: {t: {primary_key: [id]}}\n",
            r"tables\.t\.window_column must be nonempty text",
        ),
        (
            CONNECTION + "      tables: {t: {window_column: at, primary_key: []}}\n",
            r"tables\.t\.primary_key must be a nonempty list",
        ),
        (
            CONNECTION + "      tables: {t: {window_column: at, primary_key: [id], "
            "keep_history: true}}\n",
            r"tables\.t\.window_column is not a setting",
        ),
        (
            CONNECTION
            + "      tables: {t: {keep_history: true, prune_deletes: false}}\n",
            r"tables\.t\.prune_deletes is not a setting",
        ),
        (
            CONNECTION + "      tables: {t: {prune_deletes: false}}\n",
            r"tables\.t\.window_column must be nonempty text",
        ),
        (
            CONNECTION + "      tables: {t: {window_column: at, primary_key: [id], "
            "prune_deletes: 0}}\n",
            r"tables\.t\.prune_deletes must be true or false",
        ),
        (
            CONNECTION + "      tables: {T: {}}\n",
            r"tables\.T must match",
        ),
        (
            CONNECTION.replace("      history_start: 2024-01-01\n", "")
            + "      tables: {t: {}}\n",
            r"bigquery\.vendor\.history_start must be a date",
        ),
        (
            CONNECTION
            + "      schedule: {start: '2024-01-01T00:00:00Z', refresh: daily}"
            "\n      tables: {t: {}}\n",
            r"bigquery\.vendor\.schedule\.start is not a setting",
        ),
        (
            CONNECTION.replace("project: p", "project: 'bad`p'")
            + "      tables: {t: {}}\n",
            r"bigquery\.vendor\.project must match",
        ),
        (
            SNOWFLAKE + "      tables: {t: {}}\n",
            r"snowflake\.vendor must not reuse a BigQuery connection's name",
        ),
        (
            "sources:\n  snowflake:\n    klaviyo: {}\n",
            r"snowflake\.klaviyo must not reuse a source name",
        ),
        (
            SNOWFLAKE.replace("database: HEAP", "database: heap-share")
            + "      tables: {t: {}}\n",
            r"snowflake\.vendor\.database must match",
        ),
        (
            SNOWFLAKE.replace("      warehouse: LOADING\n", "")
            + "      tables: {t: {}}\n",
            r"snowflake\.vendor\.warehouse must be nonempty text",
        ),
        (
            SNOWFLAKE + "      tables: {t: {window_column: time}}\n",
            r"snowflake\.vendor\.tables\.t\.primary_key must be a nonempty list",
        ),
    ],
)
def test_invalid_connections_name_the_field(extra: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(MINIMAL + extra, "client.yaml")
