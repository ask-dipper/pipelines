"""Proof that sources can publish coverage at the same time.

Several processes publish to one warehouse at once, as scheduled sources do.
On a DuckLake with a Postgres catalog, a writer that updated rows in place
failed here with a transaction conflict; ``kit.coverage`` appends instead.
The offline suite cannot show this, since a file catalog admits one process.

Run it in the ingestion container of a development target::

    python -m analytics_ingestion.kit.coverage_check

It exits with an error when a publish fails or a row is wrong. It writes only
to the ``pipelines_coverage_check`` schema, which it drops afterwards, so the
published ``pipelines.coverage`` is untouched.
"""

import multiprocessing
import os
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.coverage import TABLE, publish
from analytics_ingestion.kit.runtime import target

SOURCE = "coverage_check"
CHECK_SCHEMA = "pipelines_coverage_check"
BASE = datetime(2026, 1, 1, tzinfo=UTC)


def _pipeline(env: Mapping[str, str], name: str) -> Pipeline:
    return target(env, SOURCE).pipeline(f"{SOURCE}_{name}", f"{SOURCE}_raw")


def _work(env: Mapping[str, str], worker: int, publishes: int) -> None:
    """One source's runs: each claims a minute more, then an older claim that
    must change nothing."""
    pipeline = _pipeline(env, f"worker_{worker}")
    source = f"{SOURCE}.worker_{worker}"
    for minute in range(1, publishes + 1):
        publish(pipeline, source, BASE + timedelta(minutes=minute), schema=CHECK_SCHEMA)
    publish(pipeline, source, BASE, schema=CHECK_SCHEMA)


def check(
    env: Mapping[str, str], *, workers: int = 4, publishes: int = 10
) -> dict[str, int]:
    """Publish from ``workers`` processes at once. Returns the minutes each
    source is complete past the base time; raises if they are wrong."""
    seed = _pipeline(env, "seed")
    # One publish first: a new warehouse creates its objects once, serially.
    publish(seed, f"{SOURCE}.seed", BASE, schema=CHECK_SCHEMA)
    try:
        with multiprocessing.get_context("spawn").Pool(workers) as pool:
            _ = pool.starmap(_work, [(dict(env), n, publishes) for n in range(workers)])
        with (
            seed.sql_client() as client,
            client.with_alternative_dataset_name(CHECK_SCHEMA),
        ):
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                "select source, complete_until from "
                f"{client.make_qualified_table_name(TABLE)} where source <> %s",
                f"{SOURCE}.seed",
            )
    finally:
        with (
            seed.sql_client() as client,
            client.with_alternative_dataset_name(CHECK_SCHEMA),
        ):
            client.drop_dataset()
    found: dict[str, int] = {}
    for source, until in rows or []:
        if not isinstance(until, datetime):
            raise ValueError(f"Coverage of {source} is not a timestamp")
        found[str(source)] = int((until.astimezone(UTC) - BASE).total_seconds() // 60)
    expected = {f"{SOURCE}.worker_{n}": publishes for n in range(workers)}
    if found != expected:
        raise ValueError(f"Concurrent coverage is wrong: {found}, expected {expected}")
    return found


if __name__ == "__main__":
    _ = check(os.environ)
