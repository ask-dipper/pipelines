"""Each source's block schema (``blocks.py``) agrees with the parser: it names
the same settings, and the parser and the schema accept and refuse the same
blocks."""

from collections.abc import Mapping, Sequence
from typing import cast

import pytest
import yaml
from jsonschema import Draft202012Validator, ValidationError, validate

from analytics_client_config import CONNECTION_SOURCES, ConfigError, parse
from analytics_client_config.blocks import BLOCKS
from tests.test_config import MINIMAL
from tests.test_contract import EXAMPLE, settings

type Json = str | int | float | bool | Mapping[str, Json] | Sequence[Json] | None
type Block = Mapping[str, Json] | None

INSTANT = "2024-01-01T00:00:00Z"
SHEET = {"spreadsheet_id": "s", "tab_id": 0}
SHEETS = "sources.google_sheets.<connection>"
CONNECTION = {
    "project": "p",
    "dataset": "d",
    "billing_project": "b",
    "location": "US",
    "history_start": "2024-01-01",
    "tables": {"t": None},
}
SNOWFLAKE = {
    "database": "HEAP_SHARE",
    "schema": "main",
    "warehouse": "LOADING",
    "history_start": "2024-01-01",
    "tables": {"t": None},
}
CONNECTIONS = CONNECTION_SOURCES


class _TextDates(yaml.SafeLoader):
    """Leaves dates as text, as client.yaml's own reader does."""


_TextDates.add_constructor("tag:yaml.org,2002:timestamp", _TextDates.construct_scalar)


def _file(path: str, block: Block) -> str:
    """client.yaml holding ``block`` at ``path``."""
    if path == "pipes.<pipe>":
        return MINIMAL + yaml.safe_dump({"pipes": {"helpdesk": block}})
    name = path.removeprefix("sources.")
    source, _, connection = name.partition(".")
    sources: dict[str, object] = (
        {source: {"vendor": block}} if connection else {name: block}
    )
    return MINIMAL + yaml.safe_dump({"sources": sources})


def _parses(path: str, block: Block) -> bool:
    try:
        _ = parse(_file(path, block))
    except ConfigError:
        return False
    return True


def _valid(path: str, block: Block) -> bool:
    try:
        validate(block, BLOCKS[path], cls=Draft202012Validator)
    except ValidationError:
        return False
    return True


def test_every_source_has_a_block_schema() -> None:
    names = {
        path
        for path in settings()
        if path.startswith("sources.") and path.count(".") == 1
    }
    names |= {f"sources.{source}.<connection>" for source in CONNECTIONS}
    names |= {"pipes.<pipe>"}
    assert set(BLOCKS) == names - {f"sources.{source}" for source in CONNECTIONS}


def test_each_schema_names_the_settings_the_parser_accepts() -> None:
    accepted = settings()
    for path, schema in BLOCKS.items():
        properties = cast(dict[str, object], schema["properties"])
        assert set(properties) == set(accepted[path]), path


def test_the_example_blocks_are_valid() -> None:
    document = cast(dict[str, dict[str, Block]], yaml.load(EXAMPLE, Loader=_TextDates))
    for name, block in document["sources"].items():
        if name in CONNECTIONS:
            for connection in cast(dict[str, Block], block).values():
                assert _valid(f"sources.{name}.<connection>", connection)
        else:
            assert _valid(f"sources.{name}", block), name


GOOD: list[tuple[str, Block]] = [
    ("sources.klaviyo", {"history_start": "2024-01-01"}),
    (
        "sources.klaviyo",
        {"history_start": "2024-01-01", "schedule": {"refresh": "weekly"}},
    ),
    ("sources.impact_radius", {"history_start": "2024-01-01"}),
    (
        "sources.impact_radius",
        {"history_start": "2024-01-01", "schedule": {"refresh": "hourly"}},
    ),
    ("sources.gorgias", {"history_start": "2024-01-01"}),
    (
        "sources.google_search_console",
        {"history_start": "2025-08-01", "schedule": {"refresh": "daily"}},
    ),
    ("sources.northbeam", {"history_start": "2024-01-01"}),
    ("sources.roster", {"history_start": "2024-01-01"}),
    ("sources.fairing", {"history_start": "2024-01-01"}),
    ("sources.postscript", {"history_start": "2024-01-01"}),
    ("sources.rivo", {"history_start": "2024-01-01"}),
    (
        "sources.roster",
        {"history_start": "2024-01-01", "schedule": {"refresh": "daily"}},
    ),
    ("sources.okendo", None),
    ("sources.okendo", {"schedule": {"refresh": "daily"}}),
    (
        "sources.loop_returns",
        {"shop_id": "gid://shopify/Shop/1", "history_start": "2024-01-01"},
    ),
    (
        "sources.loop_returns",
        {
            "shop_id": "gid://shopify/Shop/1",
            "history_start": "2024-01-01",
            "schedule": {"refresh": "hourly"},
        },
    ),
    ("sources.google_sheets.<connection>", {"tables": {"t": SHEET}}),
    (
        "sources.google_sheets.<connection>",
        {
            "tables": {"t": SHEET | {"tab_id": 1789, "daily_snapshots": True}},
            "schedule": {"refresh": "every_5_minutes"},
        },
    ),
    ("sources.veracore.<connection>", {"history_start": "2025-01-01"}),
    (
        "sources.veracore.<connection>",
        {"history_start": "2025-01-01", "schedule": {"refresh": "daily"}},
    ),
    ("sources.bigquery.<connection>", CONNECTION),
    ("sources.snowflake.<connection>", SNOWFLAKE),
    (
        "sources.snowflake.<connection>",
        SNOWFLAKE
        | {
            "database": "heap_main$prod",
            "schedule": {"refresh": "weekly"},
            "tables": {
                "users": None,
                "all_events": {"window_column": "time", "primary_key": ["event_id"]},
                "pageviews": {
                    "window_column": "time",
                    "primary_key": ["event_id"],
                    "prune_deletes": False,
                },
                "sessions": {"keep_history": True},
            },
        },
    ),
    (
        "sources.bigquery.<connection>",
        CONNECTION
        | {
            "schedule": {"refresh": "daily"},
            "tables": {
                "inventory": {},
                "stock": {"keep_history": True},
                "orders": {"window_column": "updated_at", "primary_key": ["id"]},
            },
        },
    ),
    ("sources.shopify_sessions", {"history_start": "2024-01-01"}),
    ("pipes.<pipe>", None),
    ("pipes.<pipe>", {"schedule": {"refresh": "hourly"}}),
    ("pipes.<pipe>", {"schedule": {"refresh": "weekly"}}),
]

BAD: list[tuple[str, Block]] = [
    ("sources.klaviyo", None),
    (
        "sources.klaviyo",
        {"history_start": "2024-01-01", "schedule": {"refresh": "hourly"}},
    ),
    ("sources.klaviyo", {"schedule": {"refresh": "daily"}}),
    (
        "sources.klaviyo",
        {"history_start": "2024-01-01", "schedule": {"start": INSTANT}},
    ),
    ("sources.klaviyo", {"history_start": "2024-01-01", "api_key": "x"}),
    ("sources.impact_radius", None),
    ("sources.impact_radius", {"schedule": {"refresh": "daily"}}),
    ("sources.impact_radius", {"history_start": INSTANT}),
    (
        "sources.impact_radius",
        {"history_start": "2024-01-01", "schedule": {"refresh": "every_5_minutes"}},
    ),
    ("sources.gorgias", None),
    ("sources.northbeam", {"schedule": {"refresh": "daily"}}),
    (
        "sources.northbeam",
        {"history_start": "2024-01-01", "schedule": {"refresh": "hourly"}},
    ),
    ("sources.gorgias", {"schedule": {"refresh": "daily"}}),
    ("sources.roster", None),
    ("sources.fairing", {"schedule": {"refresh": "daily"}}),
    ("sources.postscript", {"schedule": {"refresh": "daily"}}),
    ("sources.rivo", {"schedule": {"refresh": "daily"}}),
    (
        "sources.rivo",
        {"history_start": "2024-01-01", "schedule": {"refresh": "hourly"}},
    ),
    (
        "sources.postscript",
        {"history_start": "2024-01-01", "schedule": {"refresh": "hourly"}},
    ),
    (
        "sources.fairing",
        {"history_start": "2024-01-01", "schedule": {"refresh": "hourly"}},
    ),
    ("sources.roster", {"schedule": {"refresh": "daily"}}),
    ("sources.roster", {"history_start": INSTANT}),
    (
        "sources.roster",
        {
            "history_start": "2024-01-01",
            "schedule": {"start": INSTANT, "refresh": "daily"},
        },
    ),
    ("sources.okendo", {"history_start": "2024-01-01"}),
    ("sources.okendo", {"schedule": {"refresh": "hourly"}}),
    ("sources.okendo", {"schedule": {"start": INSTANT, "refresh": "daily"}}),
    ("sources.loop_returns", None),
    ("sources.loop_returns", {"history_start": "2024-01-01"}),
    ("sources.loop_returns", {"shop_id": "123", "history_start": "2024-01-01"}),
    ("sources.loop_returns", {"shop_id": "gid://shopify/Shop/1"}),
    (
        "sources.loop_returns",
        {"shop_id": "gid://shopify/Shop/1", "history_start": INSTANT},
    ),
    (
        "sources.loop_returns",
        {
            "shop_id": "gid://shopify/Shop/1",
            "history_start": "2024-01-01",
            "schedule": {"refresh": "every_5_minutes"},
        },
    ),
    ("sources.ga4", {"schedule": {"refresh": "daily"}}),
    ("sources.google_search_console", {"site_url": "sc-domain:example.com"}),
    (
        "sources.google_search_console",
        {"history_start": "2025-08-01", "schedule": {"refresh": "hourly"}},
    ),
    ("sources.veracore.<connection>", None),
    ("sources.veracore.<connection>", {"schedule": {"refresh": "daily"}}),
    (
        "sources.veracore.<connection>",
        {"history_start": "2025-01-01", "schedule": {"refresh": "hourly"}},
    ),
    (SHEETS, None),
    (SHEETS, {"tables": {}}),
    (SHEETS, {"tables": {"T": SHEET}}),
    (SHEETS, {"tables": [SHEET]}),
    (SHEETS, {"sheets": [SHEET | {"table": "t"}]}),
    (SHEETS, {"tables": {"t": SHEET | {"table": "t"}}}),
    (SHEETS, {"tables": {"t": SHEET | {"tab": "Sheet1"}}}),
    (SHEETS, {"tables": {"t": SHEET | {"tab_id": -1}}}),
    (SHEETS, {"tables": {"t": SHEET | {"tab_id": "0"}}}),
    (SHEETS, {"tables": {"t": SHEET | {"tab_id": 1.5}}}),
    (SHEETS, {"tables": {"t": SHEET | {"tab_id": True}}}),
    (SHEETS, {"tables": {"t": SHEET | {"daily_snapshots": "yes"}}}),
    (SHEETS, {"tables": {"t": {"spreadsheet_id": "s"}}}),
    (SHEETS, {"tables": {"t": SHEET | {"spreadsheet_id": "../x"}}}),
    (SHEETS, {"tables": {"t": SHEET | {"sheet_id": 0}}}),
    (SHEETS, {"tables": {"t": None}}),
    ("sources.bigquery.<connection>", CONNECTION | {"tables": {}}),
    ("sources.snowflake.<connection>", SNOWFLAKE | {"tables": {}}),
    ("sources.snowflake.<connection>", SNOWFLAKE | {"database": "heap-share"}),
    ("sources.snowflake.<connection>", SNOWFLAKE | {"schema": "1st"}),
    ("sources.snowflake.<connection>", {"database": "D", "schema": "S"}),
    ("sources.snowflake.<connection>", SNOWFLAKE | {"project": "p"}),
    (
        "sources.snowflake.<connection>",
        SNOWFLAKE | {"tables": {"t": {"window_column": "time"}}},
    ),
    ("sources.bigquery.<connection>", CONNECTION | {"project": "my project"}),
    (
        "sources.bigquery.<connection>",
        {key: value for key, value in CONNECTION.items() if key != "location"},
    ),
    ("sources.bigquery.<connection>", CONNECTION | {"tables": {"t": {"mode": "x"}}}),
    (
        "sources.bigquery.<connection>",
        CONNECTION | {"tables": {"t": {"window_column": "updated_at"}}},
    ),
    (
        "sources.bigquery.<connection>",
        CONNECTION | {"tables": {"t": {"primary_key": ["id"]}}},
    ),
    ("sources.bigquery.<connection>", CONNECTION | {"tables": {"T": None}}),
    (
        "sources.bigquery.<connection>",
        CONNECTION | {"tables": {"t": {"keep_history": "yes"}}},
    ),
    (
        "sources.bigquery.<connection>",
        CONNECTION | {"tables": {"t": {"prune_deletes": False}}},
    ),
    (
        "sources.bigquery.<connection>",
        CONNECTION | {"tables": {"t": {"keep_history": True, "prune_deletes": False}}},
    ),
    (
        "sources.bigquery.<connection>",
        CONNECTION
        | {
            "tables": {
                "t": {"window_column": "at", "primary_key": ["id"], "prune_deletes": 0}
            }
        },
    ),
    (
        "sources.bigquery.<connection>",
        CONNECTION
        | {
            "tables": {
                "t": {
                    "window_column": "at",
                    "primary_key": ["id"],
                    "keep_history": True,
                }
            }
        },
    ),
    (
        "sources.bigquery.<connection>",
        {key: value for key, value in CONNECTION.items() if key != "history_start"},
    ),
    (
        "sources.bigquery.<connection>",
        CONNECTION | {"schedule": {"start": INSTANT, "refresh": "daily"}},
    ),
    ("sources.shopify_sessions", {"history_start": INSTANT}),
    ("sources.shopify_orders", {"history_start": INSTANT}),
    ("pipes.<pipe>", {"schedule": {"refresh": "every_15_minutes"}}),
    ("pipes.<pipe>", {"schedule": {"start": INSTANT, "refresh": "daily"}}),
    ("pipes.<pipe>", {"schedule": None}),
    ("pipes.<pipe>", {"hosts": ["api.example.com"]}),
    ("sources.shopify_products", {"schedule": {"refresh": "hourly", "at": "00:00"}}),
    ("pipes.<pipe>", {"schedule": {"refresh": "hourly", "at": "00:00"}}),
    ("sources.shopify_products", {"schedule": {"refresh": "daily", "at": "24:00"}}),
    ("sources.shopify_products", {"schedule": {"refresh": "daily", "at": "6:30"}}),
    ("sources.shopify_products", {"schedule": {"refresh": "daily", "at": 390}}),
    ("sources.shopify_products", {"at": "00:00"}),
]


@pytest.mark.parametrize(("path", "block"), GOOD)
def test_the_parser_and_the_schema_accept_a_good_block(path: str, block: Block) -> None:
    assert _parses(path, block)
    assert _valid(path, block)


@pytest.mark.parametrize(("path", "block"), BAD)
def test_the_parser_and_the_schema_refuse_a_bad_block(path: str, block: Block) -> None:
    assert not _parses(path, block)
    assert not _valid(path, block)
