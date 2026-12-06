"""A Snowflake connection for one window: SQLite stands in for Snowflake and
local DuckDB is the destination, with no account or warehouse."""

import json
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
import sqlalchemy as sa
from analytics_client_config import SqlTable
from cryptography.hazmat.primitives import serialization
from dlt.extract.source import DltSource
from dlt.sources.sql_database.schema_types import TypeEngineAny

from analytics_ingestion.kit.settings_file import Value
from analytics_ingestion.kit.sql import bounds
from analytics_ingestion.kit.windowed import load
from analytics_ingestion.snowflake import source as module
from tests.duckdb_reads import raw_rows
from tests.snowflake_fakes import (
    CONNECTION,
    TABLES,
    FakeSnowflake,
    environment,
    heap,
    raw_file,
)
from tests.source_environment import SETTINGS, SNOWFLAKE_KEY

START = datetime(2026, 1, 5, tzinfo=UTC)
END = datetime(2026, 1, 6, tzinfo=UTC)
FILE = "snowflake_heap"


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(raw_file(root), sql)


def settings(**changes: str) -> dict[str, Value]:
    found = cast(dict[str, Value], dict(SETTINGS[FILE]))
    return {**found, **changes}


def test_the_manifest_lists_each_configured_table_and_its_keys() -> None:
    found = heap()

    assert found.name == "snowflake.heap"
    [users, events, keys] = found.tables
    assert (users.name, users.window_field, users.primary_key) == ("users", None, ())
    assert (events.name, events.window_field, events.primary_key) == (
        "all_events",
        "time",
        ("event_id",),
    )
    assert "HEAP_SHARE.main.all_events" in events.description
    assert (keys.name, keys.window_field, keys.prunes) == (
        "all_events_keys",
        None,
        "all_events",
    )


def test_the_connector_signs_in_with_the_key_pair_and_reads_in_utc() -> None:
    found = module.connect_arguments(FILE, settings(), CONNECTION)

    key = found.pop("private_key")
    assert found == {
        "account": "myorg-vendor",
        "user": "LOADER",
        "role": "HEAP_READER",
        "database": "HEAP_SHARE",
        "schema": "main",
        "warehouse": "LOADING",
        "session_parameters": {"TIMEZONE": "UTC", "QUERY_TAG": "analytics-ingestion"},
    }
    # The connector takes the key as unencrypted PKCS#8 DER.
    assert isinstance(key, bytes)
    _ = serialization.load_der_private_key(key, password=None)


def test_an_encrypted_key_opens_with_its_passphrase() -> None:
    plain = serialization.load_pem_private_key(SNOWFLAKE_KEY.encode(), password=None)
    locked = plain.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.BestAvailableEncryption(b"open sesame"),
    ).decode()

    found = module.connect_arguments(
        FILE,
        settings(private_key=locked, private_key_passphrase="open sesame"),
        CONNECTION,
    )

    assert isinstance(found["private_key"], bytes)
    with pytest.raises(ValueError, match="passphrase opens") as error:
        _ = module.connect_arguments(
            FILE, settings(private_key=locked, private_key_passphrase="no"), CONNECTION
        )
    assert "PRIVATE KEY" not in str(error.value)


def test_a_bad_key_is_named_without_its_contents() -> None:
    marker = "-----BEGIN PRIVATE KEY-----\nsecret-marker\n-----END PRIVATE KEY-----"

    with pytest.raises(ValueError, match="snowflake_heap.json private_key") as error:
        _ = module.connect_arguments(FILE, settings(private_key=marker), CONNECTION)

    assert "secret-marker" not in str(error.value)
    assert error.value.__cause__ is None


def test_settings_are_checked_before_any_query(tmp_path: Path) -> None:
    env = environment(tmp_path)
    file = tmp_path / "secrets" / "snowflake_heap.json"
    file.write_text(json.dumps({**SETTINGS[FILE], "account": "https://x.com"}))
    with pytest.raises(ValueError, match="account must be an account identifier"):
        _ = module.connect(env, "heap", CONNECTION)
    file.write_text(json.dumps({**SETTINGS[FILE], "private_key": "not a key"}))
    with pytest.raises(ValueError, match="private_key must be a PEM private key"):
        _ = module.connect(env, "heap", CONNECTION)
    file.unlink()
    with pytest.raises(ValueError, match="snowflake_heap.json"):
        _ = module.connect(env, "heap", CONNECTION)


# The driver's types by the name Snowflake reports, on its dialect; the base
# dialect type does not declare it.
TYPES_BY_NAME = "ischema_names"


def snowflake_type(name: str) -> TypeEngineAny:
    """A column type as the Snowflake driver reflects one named ``name``."""
    dialect = sa.create_engine("snowflake://").dialect
    names = cast(
        Mapping[str, Callable[[], TypeEngineAny]], getattr(dialect, TYPES_BY_NAME)
    )
    return names[name]()


def test_snowflake_types_load_as_generic_ones() -> None:
    def adapted(name: str) -> TypeEngineAny:
        return module.generic_type(snowflake_type(name))

    for name in ("TIMESTAMP_TZ", "TIMESTAMP_LTZ"):
        found = adapted(name)
        assert isinstance(found, sa.DateTime) and found.timezone, name
    wall_clock = adapted("TIMESTAMP_NTZ")
    assert isinstance(wall_clock, sa.DateTime) and not wall_clock.timezone
    for name in ("VARIANT", "OBJECT", "ARRAY", "GEOGRAPHY", "DECFLOAT"):
        assert isinstance(adapted(name), sa.Text), name
    number = adapted("NUMBER")
    assert isinstance(number, sa.Numeric) and not isinstance(number, sa.Text)


def test_a_window_compares_each_timestamp_kind_as_snowflake_stores_it() -> None:
    now = datetime(2026, 1, 6, 9, 30, tzinfo=UTC)

    def window(name: str) -> object:
        return bounds(module.generic_type(snowflake_type(name)), START, now, "UTC")

    assert window("TIMESTAMP_LTZ") == (START, now)
    assert window("TIMESTAMP_TZ") == (START, now)
    assert window("TIMESTAMP_NTZ") == (
        START.replace(tzinfo=None),
        now.replace(tzinfo=None),
    )
    with pytest.raises(ValueError, match="date or timestamp"):
        _ = window("VARIANT")


def test_a_window_loads_its_rows_and_the_keys_prune_deleted_ones(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeSnowflake(tmp_path).install(monkeypatch)
    # SQLite compares text, so times are written as SQLAlchemy writes its bounds.
    fake.run(
        "insert into all_events values (1, 10, '2026-01-04 23:59:59.000000'),"
        " (2, 10, '2026-01-05 00:00:00.000000'),"
        " (3, 11, '2026-01-05 12:00:00.000000'),"
        " (4, 11, '2026-01-06 00:00:00.000000')"
    )
    env = environment(tmp_path)

    report = load(heap(), env, (START, END), ["all_events"])
    assert report["all_events_rows"] == 2
    fake.run("delete from all_events where event_id = 2")
    _ = load(heap(), env, (START, END), ["all_events_keys"])

    assert rows(tmp_path, "select event_id from raw_snowflake_heap.all_events") == [
        (Decimal(3),)
    ]


def test_the_keys_list_each_key_once_when_the_source_repeats_a_row(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeSnowflake(tmp_path).install(monkeypatch)
    # Heap's exports hold some exact copies of a row.
    fake.run(
        "insert into all_events values (1, 10, '2026-01-05 01:00:00.000000'),"
        " (1, 10, '2026-01-05 01:00:00.000000'),"
        " (2, 10, '2026-01-05 02:00:00.000000')"
    )
    env = environment(tmp_path)

    _ = load(heap(), env, (START, END), ["all_events_keys"])

    assert rows(
        tmp_path, "select event_id from raw_snowflake_heap.all_events_keys order by 1"
    ) == [(Decimal(1),), (Decimal(2),)]


def test_a_table_too_large_to_list_skips_its_keys(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeSnowflake(tmp_path).install(monkeypatch)
    fake.run(
        "insert into all_events values (1, 10, '2026-01-05 01:00:00.000000'),"
        " (2, 10, '2026-01-05 02:00:00.000000')"
    )
    tables = {
        **TABLES,
        "all_events": SqlTable("time", ("event_id",), prune_deletes=False),
    }
    found = heap(replace(CONNECTION, tables=tables))
    env = environment(tmp_path)

    assert [table.name for table in found.tables] == ["users", "all_events"]
    report = load(found, env, (START, END), ["all_events"])
    fake.run("delete from all_events where event_id = 2")
    _ = load(found, env, (START, END), ["all_events"])

    assert report["all_events_rows"] == 2
    # Nothing lists the keys, so the deleted row stays.
    assert rows(tmp_path, "select count(*) from raw_snowflake_heap.all_events") == [
        (2,)
    ]
    opened = found.read(env, START, END)
    assert isinstance(opened, DltSource)
    assert "all_events_keys" not in opened.resources


def test_a_snapshot_is_read_in_full_and_replaced(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeSnowflake(tmp_path).install(monkeypatch)
    fake.run("insert into users values (10, 'a@example.com'), (11, null)")
    env = environment(tmp_path)
    _ = load(heap(), env, (START, END), ["users"])
    fake.run("delete from users where user_id = 10")

    report = load(heap(), env, (START, END), ["users"])

    assert report["users_rows"] == 1
    assert rows(tmp_path, "select user_id, email from raw_snowflake_heap.users") == [
        (Decimal(11), None)
    ]


def test_pipeline_state_is_kept_apart_per_database_and_schema(tmp_path: Path) -> None:
    env = environment(tmp_path)
    other = replace(CONNECTION, database="OTHER")

    names = {heap(c).pipeline(env).pipeline_name for c in (CONNECTION, other)}

    assert len(names) == 2
