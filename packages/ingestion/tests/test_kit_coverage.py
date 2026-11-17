"""Published coverage: one row per source, written after the load it describes."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import dlt
import pytest
from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.coverage import publish
from analytics_ingestion.kit.coverage_check import CHECK_SCHEMA, check
from analytics_ingestion.kit.writes import open_writes
from tests.duckdb_reads import raw_rows

NOON = datetime(2026, 11, 16, 12, tzinfo=UTC)


def duckdb(root: Path) -> Pipeline:
    return dlt.pipeline(
        "coverage",
        pipelines_dir=str(root / "state"),
        destination=dlt.destinations.duckdb(str(root / "warehouse.duckdb")),
        dataset_name="raw",
    )


def ducklake(root: Path) -> Pipeline:
    """A DuckLake with a file catalog, so the test needs no Postgres."""
    credentials = DuckLakeCredentials(
        ducklake_name="lake",
        catalog=f"duckdb:///{root / 'catalog.duckdb'}",
        storage=(root / "lake").as_uri(),
    )
    return dlt.pipeline(
        "coverage",
        pipelines_dir=str(root / "state"),
        destination=dlt.destinations.ducklake(credentials=credentials),
        dataset_name="raw",
    )


def coverage(pipeline: Pipeline) -> dict[str, datetime]:
    """What a reader of the warehouse sees in ``pipelines.coverage``."""
    with pipeline.sql_client() as client:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(
            "select source, complete_until from pipelines.coverage"
        )
    found: dict[str, datetime] = {}
    for source, until in rows or []:
        assert isinstance(until, datetime)
        assert str(source) not in found, "one row per source"
        found[str(source)] = until.astimezone(UTC)
    return found


def loaded(pipeline: Pipeline) -> Pipeline:
    _ = open_writes(pipeline).run(dlt.resource([{"value": 1}], name="rows"))
    return pipeline


@pytest.mark.parametrize("warehouse", [duckdb, ducklake])
def test_a_source_has_one_row_that_only_moves_forward(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = loaded(warehouse(tmp_path))

    publish(pipeline, "shopify.orders", NOON)
    publish(pipeline, "klaviyo", NOON - timedelta(days=1))
    assert coverage(pipeline) == {
        "shopify.orders": NOON,
        "klaviyo": NOON - timedelta(days=1),
    }

    # A later run claims more; a rerun of an older window claims no less.
    publish(pipeline, "shopify.orders", NOON + timedelta(hours=1))
    publish(pipeline, "shopify.orders", NOON - timedelta(hours=3))
    assert coverage(pipeline) == {
        "shopify.orders": NOON + timedelta(hours=1),
        "klaviyo": NOON - timedelta(days=1),
    }


def test_the_time_is_stored_as_the_same_instant_in_utc(tmp_path: Path) -> None:
    pipeline = loaded(duckdb(tmp_path))
    new_york = timezone(timedelta(hours=-5))

    publish(pipeline, "ga4", datetime(2026, 11, 16, 7, tzinfo=new_york))

    assert coverage(pipeline) == {"ga4": NOON}


def test_a_time_without_a_zone_is_refused(tmp_path: Path) -> None:
    pipeline = loaded(duckdb(tmp_path))

    with pytest.raises(ValueError, match="time zone"):
        publish(pipeline, "ga4", datetime(2026, 11, 16, 12))  # noqa: DTZ001  # the naive time is the case under test


def test_a_pending_load_package_blocks_the_record(tmp_path: Path) -> None:
    """A record must never claim data that has not loaded."""
    pipeline = loaded(duckdb(tmp_path))
    _ = pipeline.extract(dlt.resource([{"value": 2}], name="rows"))

    with pytest.raises(ValueError, match="pending"):
        publish(pipeline, "ga4", NOON)


@pytest.mark.parametrize("warehouse", [duckdb, ducklake])
def test_each_publish_appends_a_record_and_updates_none(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    """Sources publish at the same time, and DuckLake refuses concurrent
    updates of one table, so the row per source is a view over appends."""
    pipeline = loaded(warehouse(tmp_path))

    publish(pipeline, "klaviyo", NOON)
    publish(pipeline, "klaviyo", NOON - timedelta(hours=1))

    with pipeline.sql_client() as client:
        records: Sequence[Sequence[object]] | None = client.execute_sql(
            "select count(*) from pipelines.coverage_records"
        )
    assert [tuple(row) for row in records or []] == [(2,)]
    assert coverage(pipeline) == {"klaviyo": NOON}


def test_the_concurrency_check_publishes_from_each_process_and_cleans_up(
    tmp_path: Path,
) -> None:
    """Offline it runs one process on local DuckDB; against a DuckLake with a
    Postgres catalog it is the proof that sources can publish together."""
    env = {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_INGESTION_STATE_ROOT": str(tmp_path),
    }

    assert check(env, workers=1, publishes=3) == {"coverage_check.worker_0": 3}

    database = tmp_path / "coverage_check" / "local" / "coverage_check.duckdb"
    assert (
        raw_rows(
            database,
            "select 1 from information_schema.schemata where schema_name = ?",
            CHECK_SCHEMA,
        )
        == []
    )
