"""A BigQuery connection for one window: SQLite stands in for BigQuery and
local DuckDB is the destination, with no credentials or paid queries."""

import json
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
import sqlalchemy as sa
from analytics_client_config import SqlSnapshot, SqlWindowedTable
from dlt.extract.source import DltSource

from analytics_ingestion.bigquery.source import connect, engine_from_info
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.sql import bounds
from analytics_ingestion.kit.windowed import load
from analytics_ingestion.source_data import migrate_source
from tests.bigquery_fakes import (
    CONNECTION,
    FakeBigQuery,
    environment,
    goodday,
    raw_file,
)
from tests.client_files import write_client
from tests.duckdb_reads import raw_rows

START = datetime(2026, 1, 5, tzinfo=UTC)
END = datetime(2026, 1, 6, tzinfo=UTC)


def test_engine_uses_only_the_supplied_account_and_billing_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery
    from google.oauth2 import service_account

    seen: list[object] = []

    def credentials(info: object, **_: object) -> AnonymousCredentials:
        seen.append(info)
        return AnonymousCredentials()

    monkeypatch.setattr(
        service_account.Credentials, "from_service_account_info", credentials
    )
    info: dict[str, object] = {"type": "service_account"}
    engine = engine_from_info("billing-project", "US", info)
    with engine.connect() as connection:
        raw = connection.connection.dbapi_connection
        client = cast(object, raw._client)  # pyright: ignore[reportOptionalMemberAccess]  # DB-API holds the supplied client.
    assert seen == [info]
    assert isinstance(client, bigquery.Client)
    assert client.project == "billing-project"
    assert client.location == "US"
    config = client.default_query_job_config
    assert isinstance(config, bigquery.QueryJobConfig)
    assert config.use_query_cache is False  # pyright: ignore[reportUnknownMemberType]  # SDK property is untyped.
    table = sa.Table(
        "inventory_by_item", sa.MetaData(), schema="source-project.merchant"
    )
    assert "`source-project.merchant`.`inventory_by_item`" in str(
        sa.select(sa.literal(1)).select_from(table).compile(dialect=engine.dialect)
    )


def test_invalid_credential_error_hides_its_contents() -> None:
    with pytest.raises(ValueError, match="credential is invalid") as error:
        engine_from_info("billing", "US", {"private_key": "secret-marker"})
    assert "secret-marker" not in str(error.value)
    assert error.value.__cause__ is None


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(raw_file(root), sql)


def test_the_manifest_lists_each_configured_table() -> None:
    found = goodday()

    assert found.name == "bigquery.goodday"
    [snapshot, orders, keys] = found.tables
    assert (snapshot.name, snapshot.window_field, snapshot.primary_key) == (
        "inventory_by_item",
        None,
        (),
    )
    assert (orders.name, orders.window_field, orders.primary_key) == (
        "orders",
        "updated_at",
        ("order_id",),
    )
    assert "source-project.merchant_fixture.orders" in orders.description
    # A windowed table's keys, listed in full, prune its deleted rows.
    assert (keys.name, keys.window_field, keys.primary_key, keys.prunes) == (
        "orders_keys",
        None,
        ("order_id",),
        "orders",
    )


def test_a_table_named_like_another_tables_keys_is_refused() -> None:
    tables = {**CONNECTION.tables, "orders_keys": SqlSnapshot()}
    with pytest.raises(ValueError, match="keys"):
        _ = goodday(replace(CONNECTION, tables=tables))


def test_the_keys_of_a_windowed_table_prune_rows_deleted_at_the_source(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    fake.run(
        "insert into orders values (1, 'open', '2026-01-05 01:00:00.000000'),"
        " (2, 'open', '2026-01-05 02:00:00.000000')"
    )
    env = environment(tmp_path)
    _ = load(goodday(), env, (START, END), ["orders"])
    fake.run("delete from orders where order_id = 1")

    report = load(goodday(), env, (START, END), ["orders_keys"])

    assert report["orders_keys_rows"] == 1
    assert rows(tmp_path, "select order_id from raw_bigquery_goodday.orders_keys") == [
        (2,)
    ]
    assert rows(tmp_path, "select order_id from raw_bigquery_goodday.orders") == [(2,)]


def test_camel_case_key_and_window_columns_prune_by_their_loaded_names(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """dlt loads ``orderId`` as ``order_id``, so prune must ask for that."""
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    fake.run(
        'create table "camelOrders" ("orderId" integer not null, '
        '"updatedAt" timestamp)',
        "insert into \"camelOrders\" values (1, '2026-01-05 01:00:00.000000'),"
        " (2, '2026-01-05 02:00:00.000000')",
    )
    connection = replace(
        CONNECTION,
        tables={"camelOrders": SqlWindowedTable("updatedAt", ("orderId",))},
    )
    env = environment(tmp_path)
    _ = load(goodday(connection), env, (START, END), ["camelOrders"])
    fake.run('delete from "camelOrders" where "orderId" = 1')

    _ = load(goodday(connection), env, (START, END), ["camelOrders_keys"])

    assert rows(tmp_path, "select order_id from raw_bigquery_goodday.camel_orders") == [
        (2,)
    ]


@pytest.mark.usefixtures("schema_renames")
def test_first_keys_only_load_prunes_migrated_orders(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    fake.run(
        "insert into orders values (1, 'open', '2026-01-05 01:00:00.000000'),"
        " (2, 'open', '2026-01-05 02:00:00.000000')"
    )
    env = environment(tmp_path)
    env["ANALYTICS_CLIENT_CONFIG"] = str(
        write_client(
            monkeypatch,
            tmp_path,
            """\
            sources:
              bigquery:
                goodday:
                  project: source-project
                  dataset: merchant_fixture
                  billing_project: billing-project
                  location: US
                  history_start: 2026-01-01
                  tables:
                    orders: {window_column: updated_at, primary_key: [order_id]}
            """,
        )
    )

    source = goodday()
    read = source.read(env, START, END)
    assert isinstance(read, DltSource)
    # As release 1.x wrote it, before the connection's schema was renamed.
    legacy = target(env, "goodday").pipeline("goodday", "raw_goodday")
    _ = legacy.run(read.with_resources("orders"))
    [migration] = migrate_source(env, source.name)
    assert "orders" in migration.tables_copied
    fake.run("delete from orders where order_id = 1")

    report = load(source, env, (START, END), ["orders_keys"])

    assert report["orders_keys_rows"] == 1
    assert rows(tmp_path, "select order_id from raw_bigquery_goodday.orders") == [(2,)]


def test_a_windowed_table_reads_only_rows_in_the_window(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    # SQLite compares text, so times are written as SQLAlchemy writes its bounds.
    fake.run(
        "insert into orders values (1, 'open', '2026-01-04 23:59:59.000000'),"
        " (2, 'open', '2026-01-05 00:00:00.000000'),"
        " (3, 'paid', '2026-01-05 12:00:00.000000'),"
        " (4, 'open', '2026-01-06 00:00:00.000000')"
    )

    report = load(goodday(), environment(tmp_path), (START, END), ["orders"])

    assert report["orders_rows"] == 2
    assert rows(
        tmp_path, "select order_id from raw_bigquery_goodday.orders order by 1"
    ) == [
        (2,),
        (3,),
    ]


def test_a_window_read_again_keeps_one_row_at_its_latest_state(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    fake.run("insert into orders values (1, 'open', '2026-01-05 01:00:00.000000')")
    env = environment(tmp_path)
    _ = load(goodday(), env, (START, END), ["orders"])
    fake.run(
        "update orders set status = 'paid', updated_at = '2026-01-05 02:00:00.000000'"
    )

    _ = load(goodday(), env, (START, END), ["orders"])

    assert rows(
        tmp_path, "select order_id, status from raw_bigquery_goodday.orders"
    ) == [(1, "paid")]


def test_a_snapshot_is_read_in_full_and_replaced(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    fake.run("insert into inventory_by_item values (1, 12.5), (2, null)")
    env = environment(tmp_path)
    _ = load(goodday(), env, (START, END), ["inventory_by_item"])
    fake.run("delete from inventory_by_item where item_id = 1")

    report = load(goodday(), env, (START, END), ["inventory_by_item"])

    assert report["inventory_by_item_rows"] == 1
    assert rows(
        tmp_path, "select item_id from raw_bigquery_goodday.inventory_by_item"
    ) == [(2,)]


def test_a_snapshot_with_history_keeps_each_read_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    tables = {"inventory_by_item": SqlSnapshot(keep_history=True)}
    found = goodday(replace(CONNECTION, tables=tables))
    env = environment(tmp_path)
    later = END + timedelta(days=1)
    fake.run("insert into inventory_by_item values (1, 5), (2, 7)")
    _ = load(found, env, (START, END))
    fake.run("update inventory_by_item set on_hand = 4 where item_id = 1")
    _ = load(found, env, (START, later))
    fake.run("update inventory_by_item set on_hand = 3 where item_id = 1")

    # The same read again replaces only itself.
    report = load(found, env, (START, later))

    assert report["inventory_by_item_rows"] == 2
    assert rows(
        tmp_path,
        "select _snapshot_at, item_id, on_hand "
        "from raw_bigquery_goodday.inventory_by_item order by 1, 2",
    ) == [
        (END, 1, Decimal(5)),
        (END, 2, Decimal(7)),
        (later, 1, Decimal(3)),
        (later, 2, Decimal(7)),
    ]


def test_columns_keep_their_reflected_types(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    fake.run(
        "insert into inventory_by_item values (1, 12.5)",
        "insert into orders values (1, 'open', '2026-01-05 01:00:00.000000')",
    )

    _ = load(goodday(), environment(tmp_path), (START, END))

    assert rows(
        tmp_path,
        "select data_type from information_schema.columns where table_schema = "
        "'raw_bigquery_goodday' and column_name in ('on_hand', 'updated_at') "
        "order by 1",
    ) == [("DECIMAL(38,9)",), ("TIMESTAMP WITH TIME ZONE",)]
    assert rows(
        tmp_path, "select on_hand from raw_bigquery_goodday.inventory_by_item"
    ) == [(Decimal("12.5"),)]


def test_only_the_tables_asked_for_are_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    # A table that does not exist fails only a load that asks for it.
    tables = {**CONNECTION.tables, "missing": SqlSnapshot()}
    found = goodday(replace(CONNECTION, tables=tables))
    fake.run("insert into inventory_by_item values (1, 1)")

    report = load(found, environment(tmp_path), (START, END), ["inventory_by_item"])

    assert report["inventory_by_item_rows"] == 1
    with pytest.raises(Exception, match="missing"):
        _ = load(found, environment(tmp_path), (START, END), ["missing"])


def test_a_window_column_the_table_lacks_fails_the_load(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = FakeBigQuery(tmp_path).install(monkeypatch)
    tables = {"orders": SqlWindowedTable("changed_at", ("order_id",))}
    found = goodday(replace(CONNECTION, tables=tables))

    with pytest.raises(Exception, match="has no column changed_at"):
        _ = load(found, environment(tmp_path), (START, END))


def test_window_bounds_take_the_window_columns_type() -> None:
    start = datetime(2026, 1, 5, tzinfo=UTC)
    now = datetime(2026, 1, 6, 9, 30, tzinfo=UTC)

    # BigQuery's TIMESTAMP is an instant; the source reads it with a time zone.
    assert bounds(sa.TIMESTAMP(timezone=True), start, now, "UTC") == (start, now)
    # DATETIME has no time zone: the bounds are UTC wall-clock times.
    assert bounds(sa.DATETIME(), start, now, "UTC") == (
        start.replace(tzinfo=None),
        now.replace(tzinfo=None),
    )
    # A date reads every reporting day the window touches.
    assert bounds(sa.DATE(), start, now, "UTC") == (date(2026, 1, 5), date(2026, 1, 7))
    assert bounds(sa.DATE(), start, start.replace(day=6), "UTC") == (
        date(2026, 1, 5),
        date(2026, 1, 6),
    )
    with pytest.raises(ValueError, match="date or timestamp"):
        _ = bounds(sa.String(), start, now, "UTC")


@pytest.mark.parametrize(
    ("time_zone", "midnight"),
    [("America/New_York", 5), ("Asia/Tokyo", -9)],
)
def test_a_date_window_rereads_yesterday_in_full_either_side_of_utc(
    time_zone: str, midnight: int
) -> None:
    """A daily refresh at 06:00 on Jan 6 with one day reread starts at local
    midnight on Jan 5, which is not UTC midnight; it reads Jan 5 and 6."""
    start = datetime(2026, 1, 5, tzinfo=UTC) + timedelta(hours=midnight)
    run = datetime(2026, 1, 6, 6, tzinfo=UTC) + timedelta(hours=midnight)

    assert bounds(sa.DATE(), start, run, time_zone) == (
        date(2026, 1, 5),
        date(2026, 1, 7),
    )


def test_a_reread_inside_one_day_reads_that_days_date() -> None:
    start = datetime(2026, 1, 6, 14, tzinfo=UTC)
    run = datetime(2026, 1, 6, 15, tzinfo=UTC)

    assert bounds(sa.DATE(), start, run, "America/New_York") == (
        date(2026, 1, 6),
        date(2026, 1, 7),
    )


def test_settings_are_checked_before_any_query(tmp_path: Path) -> None:
    env = environment(tmp_path)
    key = tmp_path / "secrets" / "bigquery_goodday.json"
    key.write_text(json.dumps({"type": "service_account"}))
    with pytest.raises(ValueError, match="bigquery_goodday.json must set"):
        _ = connect(env, "goodday", CONNECTION)
    key.unlink()
    with pytest.raises(ValueError, match="bigquery_goodday.json"):
        _ = connect(env, "goodday", CONNECTION)


def test_nullable_reflected_keys_survive_repeated_loads(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    fake.run(
        "drop table orders",
        "create table orders (order_id integer, status text, updated_at timestamp)",
        "insert into orders values (1, 'open', '2026-01-05 01:00:00.000000')",
    )
    env = environment(tmp_path)
    for _attempt in range(2):
        for table in ("orders", "orders_keys"):
            report = load(goodday(), env, (START, END), [table])
            assert report[f"{table}_rows"] == 1
    assert rows(tmp_path, "select order_id from raw_bigquery_goodday.orders") == [(1,)]
