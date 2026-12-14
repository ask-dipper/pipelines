"""Non-unique keys can lose distinct shipments on either SQL adapter."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from analytics_client_config import SqlSnapshot, SqlWindowedTable

from analytics_ingestion.kit.windowed import load
from tests import bigquery_fakes as bq
from tests import snowflake_fakes as sf
from tests.duckdb_reads import source_rows

START = datetime(2026, 1, 1, tzinfo=UTC)
NEXT = START + timedelta(days=1)
END = NEXT + timedelta(days=1)
FIRST = (START, NEXT)
SHORT = ("order_id", "line_id")
FULL = (*SHORT, "shipment_id")
A = "(200, 7, 'A', 12.25, '2026-01-01 12:00:00.000000')"
B = "(200, 7, 'B', 8.75, '2026-01-01 12:00:00.000000')"


@pytest.mark.parametrize("adapter", ["bigquery", "snowflake"])
@pytest.mark.parametrize(
    "case",
    [
        (key, reverse)
        for key in (SHORT, FULL, (), (*FULL, "no_scan"))
        for reverse in (True, False)
    ],
)
def test_two_shipments_of_one_line(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    adapter: str,
    case: tuple[tuple[str, ...], bool],
) -> None:
    key, reverse = case
    pruning = "no_scan" not in key
    spec = (
        SqlWindowedTable("updated_at", key if pruning else FULL, prune_deletes=pruning)
        if key
        else SqlSnapshot()
    )
    tables = {"shipments": spec}
    if adapter == "bigquery":
        fake = bq.FakeBigQuery(tmp_path).install(monkeypatch)
        source = bq.goodday(replace(bq.CONNECTION, tables=tables))
        env = bq.environment(tmp_path)
    else:
        fake = sf.FakeSnowflake(tmp_path).install(monkeypatch)
        source = sf.heap(replace(sf.CONNECTION, tables=tables))
        env = sf.environment(tmp_path)
    raw = "raw_" + source.name.replace(".", "_")
    fake.run(
        "create table shipments (order_id integer, line_id integer, shipment_id text, "
        "amount numeric(20,2), updated_at timestamp)",
        "insert into shipments values " + ", ".join((B, A) if reverse else (A, B)),
    )

    def loaded() -> list[tuple[object, ...]]:
        return source_rows(
            tmp_path,
            source.name,
            f"select shipment_id, amount from {raw}.shipments order by 1",
        )

    for _attempt in range(2):
        report = load(source, env, FIRST)
        assert report["shipments_rows"] == 2
        if key == SHORT:
            assert loaded() in ([("A", Decimal("12.25"))], [("B", Decimal("8.75"))])
            assert report["shipments_keys_rows"] == 1
        else:
            assert loaded() == [("A", Decimal("12.25")), ("B", Decimal("8.75"))]
    fake.run("insert into shipments values " + A)
    report = load(source, env, FIRST)
    assert report["shipments_rows"] == 3
    if not key:
        assert len(loaded()) == 3
        return
    assert len(loaded()) == (1 if key == SHORT else 2)
    fake.run(
        "update shipments set amount=9.25, updated_at='2026-01-02 12:00:00.000000' "
        "where shipment_id='B'"
    )
    _ = load(source, env, (NEXT, END), ["shipments"])
    corrected = [("B", Decimal("9.25"))]
    if key != SHORT:
        corrected.insert(0, ("A", Decimal("12.25")))
    assert loaded() == corrected
    fake.run("delete from shipments where shipment_id='A'")
    if pruning:
        _ = load(source, env, (NEXT, END), ["shipments_keys"])
        assert loaded() == [("B", Decimal("9.25"))]
    else:
        _ = load(source, env, (NEXT, END), ["shipments"])
        assert loaded() == corrected
