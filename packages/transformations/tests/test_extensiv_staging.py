"""Extensiv comes through staging renamed and keyed. The loader already types
every column and converts Extensiv's facility-local times to UTC; staging
names order and receiver statuses and joins lines and packages to their
parent's ID. Each Extensiv account is a named connection that loads
raw_extensiv_<name> (ADR 0067); staging reads every enabled one and names it
in the connection column."""

from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import cast

import duckdb
import pytest
import yaml

from analytics_transformations.manifest_values import mapping, sequence, text
from tests.extensiv_fixtures import raw_tables
from tests.model_build import ROOT, Staging, build_models, rows

PROJECT = ROOT / "dbt"
MODELS = (
    "orders",
    "order_items",
    "packages",
    "receivers",
    "receiver_items",
    "stock",
)

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(*(f"+stg_extensiv__{model}" for model in MODELS))

# Connection ``east``, the one the fixture client.yaml lists.
STAGING = Staging(
    ("extensiv",), namespace="extensiv", raw=raw_tables("raw_extensiv_east")
)


def utc(text: str) -> datetime:
    """A UTC instant as staging keeps one: a timestamp without a zone."""
    return datetime.fromisoformat(text)


def test_raw_rows_become_keyed_and_named(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "extensiv.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    # The raw times are UTC instants, so staging reads the same in any zone.
    def staged(sql: str) -> list[tuple[object, ...]]:
        with duckdb.connect(str(raw), read_only=True) as db:
            _ = db.execute("set TimeZone = 'Pacific/Auckland'")
            return db.execute(sql).fetchall()

    assert staged(
        "select connection, order_id, reference_number, order_status, is_closed, "
        "modified_at, processed_at, ship_to_postal_code, invoice_shipping_and_handling "
        "from extensiv_staging.stg_extensiv__orders order by 2"
    ) == [
        ("east", 101, "#101", "closed", True, utc("2026-01-02T17:30:00.123456"))
        + (utc("2026-01-02T17:00:00"), "19103", Decimal("4.95")),
        ("east", 102, "#102", "canceled", False, utc("2026-01-02T17:30:00.123456"))
        + (utc("2026-01-02T17:00:00"), "19103", Decimal("4.95")),
    ]
    assert rows(
        raw,
        "select order_item_id, order_id, item_index, sku, qualifier, quantity "
        "from extensiv_staging.stg_extensiv__order_items order by 1",
    ) == [
        (800, 101, 0, "BLANKET-1", "", Decimal(2)),
        (801, 101, 1, "BLANKET-1", "", Decimal(2)),
        (802, 102, 2, "BLANKET-1", "", Decimal(2)),
    ]
    assert staged(
        "select package_id, order_id, package_definition, weight, created_at "
        "from extensiv_staging.stg_extensiv__packages"
    ) == [(701, 101, "Box", Decimal("1.5"), utc("2026-01-02T16:45:00"))]
    assert staged(
        "select receiver_id, receiver_status, carrier, arrived_at "
        "from extensiv_staging.stg_extensiv__receivers"
    ) == [(5, "closed", "FedEx Freight", utc("2026-01-02T05:00:00"))]
    assert rows(
        raw,
        "select receive_item_id, receiver_id, sku, quantity, location_name "
        "from extensiv_staging.stg_extensiv__receiver_items",
    ) == [(905, 5, "BLANKET-1", Decimal(24), "A-01")]
    assert rows(
        raw,
        "select facility_id, item_id, sku, qualifier, available_quantity "
        "from extensiv_staging.stg_extensiv__stock order by 2",
    ) == [(3, 41, "SKU-41", "", Decimal(20)), (3, 42, "SKU-42", "", Decimal(20))]


def _connections(folder: Path, monkeypatch: pytest.MonkeyPatch, *names: str) -> None:
    """A client.yaml whose Extensiv block lists connections ``names``."""
    client = folder / "client.yaml"
    _ = client.write_text(
        "version: 1\nclient: fixture\nreporting_time_zone: America/New_York\n"
        "warehouse: ducklake\nsources:\n  extensiv:\n"
        + "".join(
            f"    {name}:\n      customer_id: '12'\n      facility_id: '3'\n"
            "      time_zone: America/New_York\n      history_start: 2026-01-01\n"
            for name in names
        )
    )
    monkeypatch.setenv("ANALYTICS_CLIENT_CONFIG", str(client))


def test_each_connection_is_read_and_named(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "extensiv.duckdb"
    with duckdb.connect(str(raw)) as db:
        # b has the same IDs and dlt IDs as a, at another facility.
        _ = db.execute(
            raw_tables("raw_extensiv_a")
            + raw_tables("raw_extensiv_b")
            + "update raw_extensiv_b.stock set facility_id = 4;"
        )
    _connections(tmp_path, monkeypatch, "a", "b")
    _ = build_models(raw, namespace="extensiv")

    assert rows(
        raw,
        "select connection, facility_id, count(*) "
        "from extensiv_staging.stg_extensiv__stock group by 1, 2 order by 1",
    ) == [("a", 3, 2), ("b", 4, 2)]
    # The same dlt IDs in both connections join only within their own.
    for model, expected in (
        ("orders", [("a", 2), ("b", 2)]),
        ("order_items", [("a", 3), ("b", 3)]),
        ("packages", [("a", 1), ("b", 1)]),
        ("receivers", [("a", 1), ("b", 1)]),
        ("receiver_items", [("a", 1), ("b", 1)]),
    ):
        assert (
            rows(
                raw,
                "select connection, count(*) "
                f"from extensiv_staging.stg_extensiv__{model} group by 1 order by 1",
            )
            == expected
        ), model


def test_every_uniqueness_test_starts_with_the_connection() -> None:
    """IDs are unique only within one Extensiv account, so every model's
    uniqueness test starts with connection and is its key."""
    models = PROJECT / "models/staging/extensiv/_extensiv__models.yml"
    declared = cast(dict[str, object], yaml.safe_load(models.read_text()))
    assert {
        text(model["name"]) for model in map(mapping, sequence(declared["models"]))
    } == {f"stg_extensiv__{model}" for model in MODELS}
    for model in map(mapping, sequence(declared["models"])):
        meta = mapping(mapping(model["config"])["meta"])
        [combination] = [
            [
                text(column)
                for column in sequence(
                    mapping(mapping(test["unique_combination"])["arguments"])["columns"]
                )
            ]
            for test in map(mapping, sequence(model.get("data_tests", [])))
            if "unique_combination" in test
        ]
        assert combination[0] == "connection", model["name"]
        assert combination == [text(column) for column in sequence(meta["key"])]
