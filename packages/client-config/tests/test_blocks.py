"""Each source's block schema (the registry's ``blocks``) agrees with the parser:
it names the same settings, and the parser and the schema accept and refuse the
same blocks."""

from collections.abc import Callable, Mapping, Sequence
from typing import cast

import pytest
import yaml
from jsonschema import Draft202012Validator, ValidationError, validate

from analytics_client_config import (
    CADENCES,
    CONNECTION_SOURCES,
    DEFAULT_REGISTRY,
    FASTEST,
    LANES,
    SAMPLE_SOURCES,
    SOURCE_NAMES,
    ConfigError,
    parse,
)
from tests.test_config import MINIMAL
from tests.test_windowed_sources import WINDOWED

BLOCKS = DEFAULT_REGISTRY.blocks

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
EXTENSIV = {
    "customer_id": "12",
    "facility_id": "3",
    "time_zone": "America/New_York",
    "history_start": "2025-01-01",
}
CONNECTIONS = CONNECTION_SOURCES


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
    names = {f"sources.{name}" for name in SOURCE_NAMES}
    names |= {f"sources.{source}.<connection>" for source in CONNECTIONS}
    names |= {"pipes.<pipe>"}
    assert set(BLOCKS) == names - {f"sources.{source}" for source in CONNECTIONS}


def test_each_schema_names_the_settings_the_parser_accepts() -> None:
    for path, schema in BLOCKS.items():
        properties = cast(dict[str, object], schema["properties"])
        with pytest.raises(ConfigError, match="is not a setting") as error:
            _ = parse(_file(path, {"unknown_setting": True}))
        allowed = str(error.value).split("expected one of ")[-1].split(", ")
        assert set(properties) == set(allowed), path


def test_the_example_blocks_are_valid() -> None:
    for name, block in cast(Mapping[str, Block], SAMPLE_SOURCES).items():
        if name in CONNECTIONS:
            for connection in cast(dict[str, Block], block).values():
                assert _valid(f"sources.{name}.<connection>", connection)
        else:
            assert _valid(f"sources.{name}", block), name


GOOD: list[tuple[str, Block]] = [
    ("sources.okendo", None),
    ("sources.okendo", {"schedule": {"refresh": "daily"}}),
    ("sources.okendo", {"schedule": {"refresh": "daily", "calendar": {"rules": []}}}),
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
    (
        "sources.veracore.<connection>",
        {
            "history_start": "2025-01-01",
            "schedule": {
                "refresh": "every_5_minutes",
                "audits": {"daily": {"at": "04:30"}},
            },
        },
    ),
    (
        "sources.veracore.<connection>",
        {"history_start": "2025-01-01", "schedule": {"refresh": "every_30_minutes"}},
    ),
    ("sources.bigquery.<connection>", CONNECTION),
    ("sources.extensiv.<connection>", EXTENSIV),
    ("sources.extensiv.<connection>", EXTENSIV | {"schedule": {"refresh": "weekly"}}),
    ("sources.extensiv.<connection>", EXTENSIV | {"time_zone": "EST5EDT"}),
    ("sources.extensiv.<connection>", EXTENSIV | {"time_zone": "Etc/GMT-14"}),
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
    ("pipes.<pipe>", None),
    ("pipes.<pipe>", {"schedule": {"refresh": "hourly"}}),
    ("pipes.<pipe>", {"schedule": {"refresh": "weekly"}}),
]

BAD: list[tuple[str, Block]] = [
    (
        "sources.bigquery.<connection>",
        {
            **CONNECTION,
            "schedule": {
                "refresh": "daily",
                "audits": {"weekly": {"calendar": {"after": ["items_load"]}}},
            },
        },
    ),
    ("sources.okendo", {"schedule": {"refresh": "daily", "calendar": {}}}),
    *[
        ("sources.okendo", {"schedule": {"refresh": "daily", "calendar": invalid}})
        for invalid in (
            {"pauseUntil": "2026-12-28T08:00:00-05:00"},
            {"pauseUntil": "2026-12-28T13:00:00.500Z"},
            {"rules": [{"start": "08:00", "end": "11:00"}]},
            {"rules": [{"start": "08:00", "weekdays": [1], "monthDay": 1}]},
            {"rules": [], "after": ["orders_load"]},
            {"offsetMinutes": 20},
        )
    ],
    (
        "pipes.<pipe>",
        {"schedule": {"refresh": "daily", "calendar": {"pausUntil": INSTANT}}},
    ),
    (
        "sources.shopify_orders",
        {
            "history_start": "2024-01-01",
            "schedule": {
                "refresh": "hourly",
                "audits": {"daily": {"calendar": {"rules": [{"start": "24:60"}]}}},
            },
        },
    ),
    ("sources.klaviyo", {"history_start": "2024-01-01", "api_key": "x"}),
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
    ("sources.google_search_console", {"site_url": "sc-domain:example.com"}),
    ("sources.extensiv.<connection>", None),
    ("sources.extensiv.<connection>", EXTENSIV | {"customer_id": "0"}),
    ("sources.extensiv.<connection>", EXTENSIV | {"facility_id": "3a"}),
    (
        "sources.extensiv.<connection>",
        {k: v for k, v in EXTENSIV.items() if k != "time_zone"},
    ),
    ("sources.extensiv.<connection>", EXTENSIV | {"schedule": {"refresh": "hourly"}}),
    ("sources.veracore.<connection>", None),
    ("sources.veracore.<connection>", {"schedule": {"refresh": "daily"}}),
    (
        "sources.veracore.<connection>",
        {"history_start": "2025-01-01", "schedule": {"refresh": "every_minute"}},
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

# Every source set by a first day and a refresh cadence takes the same block,
# so a new one is covered without cases of its own.
FIRST_DAY: Mapping[str, Json] = {"history_start": "2024-01-01"}


def _windowed_good(source: str) -> list[Block]:
    return [FIRST_DAY, {**FIRST_DAY, "schedule": {"refresh": FASTEST[LANES[source]]}}]


def _windowed_bad(source: str) -> list[Block]:
    fastest = FASTEST[LANES[source]]
    blocks: list[Block] = [
        None,
        {"schedule": {"refresh": fastest}},
        {"history_start": INSTANT},
        {**FIRST_DAY, "schedule": {"start": INSTANT, "refresh": fastest}},
    ]
    if fastest != CADENCES[0]:
        faster = CADENCES[CADENCES.index(fastest) - 1]
        blocks.append({**FIRST_DAY, "schedule": {"refresh": faster}})
    return blocks


def _each(blocks: Callable[[str], list[Block]]) -> list[tuple[str, Block]]:
    return [
        (f"sources.{source}", block) for source in WINDOWED for block in blocks(source)
    ]


@pytest.mark.parametrize(("path", "block"), GOOD + _each(_windowed_good))
def test_the_parser_and_the_schema_accept_a_good_block(path: str, block: Block) -> None:
    assert _parses(path, block)
    assert _valid(path, block)


@pytest.mark.parametrize(("path", "block"), BAD + _each(_windowed_bad))
def test_the_parser_and_the_schema_refuse_a_bad_block(path: str, block: Block) -> None:
    assert not _parses(path, block)
    assert not _valid(path, block)
