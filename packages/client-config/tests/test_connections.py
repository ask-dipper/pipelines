"""Named connections in client.yaml (ADR 0067): BigQuery, Snowflake, VeraCore
and Google Sheets, each a named block parsed into a typed connection or
refused with the setting's path."""

from datetime import date
from typing import cast

import pytest
import yaml
from jsonschema import Draft202012Validator, ValidationError, validate

from analytics_client_config import (
    DEFAULT_REGISTRY,
    ConfigError,
    Refresh,
    SqlSnapshot,
    SqlWindowedTable,
    Windowed,
    parse,
)
from analytics_client_config.sources import (
    bigquery,
    google_sheets,
    snowflake,
    veracore,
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
    assert config.sources.connections_of(bigquery.SOURCE) == {
        "goodday": bigquery.BigQueryConnection(
            project="vendor-project",
            dataset="exports",
            billing_project="billing-project",
            location="US",
            history_start=date(2024, 1, 1),
            schedule=Refresh("weekly"),
            tables={
                "inventory_by_item": SqlSnapshot(keep_history=True),
                "orders": SqlWindowedTable("updated_at", ("order_id",)),
            },
        )
    }
    assert config.sources.connections_of(snowflake.SOURCE) == {
        "heap": snowflake.SnowflakeConnection(
            database="HEAP_SHARE",
            schema="main",
            warehouse="LOADING",
            history_start=date(2024, 1, 1),
            schedule=Refresh("daily"),
            tables={
                "users": SqlSnapshot(),
                "all_events": SqlWindowedTable("time", ("event_id",)),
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

    assert config.sources.connections_of(snowflake.SOURCE)["other"].tables == {
        "sessions": SqlWindowedTable(
            "time", ("user_id", "session_id"), prune_deletes=False
        ),
        "events": SqlWindowedTable("time", ("event_id",)),
    }


@pytest.mark.parametrize(
    ("extra", "message"),
    [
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


VERACORE = "  veracore:\n    {name}: {{history_start: 2025-01-01}}\n"
SHEETS = (
    "  google_sheets:\n    {name}:\n"
    "      tables: {{t: {{spreadsheet_id: s, tab_id: 0}}}}\n"
)


def test_veracore_lists_each_system_by_name() -> None:
    config = parse(
        MINIMAL
        + "sources:\n"
        + VERACORE.format(name="a")
        + "    b: {history_start: 2025-02-01, schedule: {refresh: daily}}\n"
    )

    assert config.sources.connections_of(veracore.SOURCE) == {
        "a": Windowed(date(2025, 1, 1), None),
        "b": Windowed(date(2025, 2, 1), Refresh("daily")),
    }
    assert config.enabled("veracore.a")
    assert config.enabled("veracore.b")
    assert not config.enabled("veracore")


def test_google_sheets_lists_each_group_of_tabs_by_name() -> None:
    config = parse(MINIMAL + "sources:\n" + SHEETS.format(name="c"))

    assert config.sources.connections_of(google_sheets.SOURCE) == {
        "c": google_sheets.SheetsConnection(
            None, {"t": google_sheets.SheetTab("t", "s", 0)}
        )
    }
    assert config.sources.enabled == ("google_sheets.c",)


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        (
            "sources:\n  veracore: {history_start: 2025-01-01}\n",
            (
                "^client.yaml: sources.veracore: list each connection under a "
                "connection name, such as sources.veracore.<name>.history_start$"
            ),
        ),
        (
            "sources:\n  veracore:\n    schedule: {refresh: daily}\n",
            "^client.yaml: sources.veracore: list each connection",
        ),
        (
            (
                "sources:\n  google_sheets:\n"
                "    tables: {t: {spreadsheet_id: s, tab_id: 0}}\n"
            ),
            (
                "^client.yaml: sources.google_sheets: list each connection under a "
                "connection name, such as sources.google_sheets.<name>.tables$"
            ),
        ),
    ],
)
def test_a_connection_source_set_directly_says_to_name_it(
    extra: str, message: str
) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(MINIMAL + extra, "client.yaml")


def test_connection_names_are_scoped_to_their_connector() -> None:
    """Two connectors may use the same connection name, and a connection may
    match a toolkit source or connector name (ADR 0069)."""
    config = parse(
        MINIMAL
        + CONNECTION
        + "      tables: {t: {}}\n"
        + VERACORE.format(name="vendor")
        + "    klaviyo: {history_start: 2025-01-01}\n"
        + "    shopify: {history_start: 2025-01-01}\n"
        + "pipes:\n  vendor:\n"
    )

    assert config.enabled("bigquery.vendor")
    assert config.enabled("veracore.vendor")
    assert config.enabled("veracore.klaviyo")
    assert config.enabled("veracore.shopify")
    assert "vendor" in config.pipes


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        (
            "sources:\n" + VERACORE.format(name="East"),
            r"veracore\.East must match",
        ),
        (
            "sources:\n  veracore:\n    a: {history_start: 2025-01-01, extra: 1}\n",
            r"veracore\.a\.extra is not a setting",
        ),
        (
            "sources:\n" + VERACORE.format(name="east") + "pipes:\n  veracore_east:\n",
            r"pipes\.veracore_east must not reuse the name of a source or a connection",
        ),
        (
            "sources:\n" + SHEETS.format(name="c") + "pipes:\n  google_sheets_c:\n",
            r"pipes\.google_sheets_c must not reuse the name of a source",
        ),
    ],
)
def test_connection_names_validate_and_guard_pipe_collisions(
    extra: str, message: str
) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(MINIMAL + extra, "client.yaml")


def test_two_tabs_that_would_share_a_job_name_are_refused() -> None:
    """A tab's job is ``google_sheets_<connection>_<table>_load``, and an
    underscore may join two words inside either name."""
    clash = (
        "sources:\n  google_sheets:\n"
        "    c:\n      tables: {d_products: {spreadsheet_id: s, tab_id: 0}}\n"
        "    c_d:\n      tables: {products: {spreadsheet_id: t, tab_id: 5}}\n"
    )

    with pytest.raises(
        ConfigError,
        match=(
            r"^client\.yaml: sources\.google_sheets\.c_d\.tables\.products and "
            r"sources\.google_sheets\.c\.tables\.d_products share the name "
            r"c_d_products, which names each table's job and schedule; rename one$"
        ),
    ):
        _ = parse(MINIMAL + clash, "client.yaml")


def test_two_bigquery_tables_that_would_share_a_job_name_are_refused() -> None:
    clash = (
        "sources:\n  bigquery:\n"
        "    c:\n"
        "      project: p\n      dataset: d\n      billing_project: b\n"
        "      location: US\n      history_start: 2025-01-01\n"
        "      tables: {d_orders:}\n"
        "    c_d:\n"
        "      project: p\n      dataset: d2\n      billing_project: b\n"
        "      location: US\n      history_start: 2025-01-01\n"
        "      tables: {orders:}\n"
    )

    with pytest.raises(
        ConfigError,
        match=(
            r"^client\.yaml: sources\.bigquery\.c_d\.tables\.orders and "
            r"sources\.bigquery\.c\.tables\.d_orders share the name "
            r"c_d_orders, which names each table's job and schedule; rename one$"
        ),
    ):
        _ = parse(MINIMAL + clash, "client.yaml")


def test_bigquery_table_may_set_its_own_schedule() -> None:
    raw = (
        "sources:\n  bigquery:\n"
        "    wh:\n"
        "      project: p\n      dataset: d\n      billing_project: b\n"
        "      location: US\n      history_start: 2025-01-01\n"
        "      schedule: {refresh: daily}\n"
        "      tables:\n"
        "        orders:\n"
        "          window_column: updated_at\n"
        "          primary_key: [id]\n"
        "          schedule: {refresh: hourly, audits: {daily: {at: '05:00'}}}\n"
        "        reference:\n"
        "          schedule: {refresh: weekly}\n"
    )
    config = parse(MINIMAL + raw, "client.yaml")
    conn = config.sources.connections_of(bigquery.SOURCE)["wh"]
    assert conn.tables["orders"].schedule is not None
    assert conn.tables["orders"].schedule.refresh == "hourly"
    assert conn.tables["reference"].schedule is not None
    assert conn.tables["reference"].schedule.refresh == "weekly"


def _bigquery_table(table: dict[str, object]) -> tuple[str, dict[str, object]]:
    sample = cast(dict[str, object], bigquery.SOURCE.sample["goodday"])
    body: dict[str, object] = {**sample, "tables": {"t": table}}
    text = MINIMAL + yaml.safe_dump({"sources": {"bigquery": {"goodday": body}}})
    return text, body


WINDOW: dict[str, object] = {"window_column": "updated_at", "primary_key": ["id"]}
DAILY_AUDIT = {"refresh": "hourly", "audits": {"daily": {"at": "04:00"}}}
WEEKLY_AUDIT = {"refresh": "hourly", "audits": {"weekly": {"at": "02:00"}}}


@pytest.mark.parametrize(
    "table",
    [
        {**WINDOW, "schedule": DAILY_AUDIT},
        {**WINDOW, "schedule": WEEKLY_AUDIT},
        {**WINDOW, "prune_deletes": False, "schedule": DAILY_AUDIT},
        {"schedule": {"refresh": "hourly"}},
    ],
)
def test_a_tables_schedule_times_the_audits_the_table_has(
    table: dict[str, object],
) -> None:
    text, body = _bigquery_table(table)
    block = DEFAULT_REGISTRY.blocks["sources.bigquery.<connection>"]
    validate(body, block, cls=Draft202012Validator)
    assert parse(text).sources.connections_of(bigquery.SOURCE)["goodday"].tables["t"]


@pytest.mark.parametrize(
    "table",
    [
        # A snapshot has no audit schedule of its own to time.
        {"schedule": DAILY_AUDIT},
        {"keep_history": True, "schedule": WEEKLY_AUDIT},
        # Without its keys listed, a windowed table has no weekly audit.
        {**WINDOW, "prune_deletes": False, "schedule": WEEKLY_AUDIT},
    ],
)
def test_a_tables_schedule_cannot_time_an_audit_the_table_lacks(
    table: dict[str, object],
) -> None:
    text, body = _bigquery_table(table)
    block = DEFAULT_REGISTRY.blocks["sources.bigquery.<connection>"]
    with pytest.raises(ValidationError):
        validate(body, block, cls=Draft202012Validator)
    with pytest.raises(ConfigError, match=r"tables\.t\.schedule\.audits"):
        _ = parse(text)


def test_a_windowed_sql_table_needs_a_merge_key() -> None:
    with pytest.raises(ValueError, match="primary_key"):
        _ = SqlWindowedTable("updated_at", ())
