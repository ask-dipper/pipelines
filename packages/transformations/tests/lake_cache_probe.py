"""Exercise the dbt run's cache on the disposable S3 fixture, never a provider."""

import os
import sys

import duckdb

from analytics_transformations.client_dbt import dbt_env
from analytics_transformations.ducklake_storage import Plugin


def attach(conn: duckdb.DuckDBPyConnection) -> None:
    Plugin("ducklake_storage", {}).configure_connection(conn)
    # Match the profile: libpq reads PGPASSWORD, not a password in SQL.
    _ = conn.execute(
        "ATTACH 'ducklake:postgres:host=postgres dbname=ducklake user=ducklake' "
        "AS lake (METADATA_SCHEMA 'lake')"
    )


def warm() -> None:
    with duckdb.connect() as conn:
        attach(conn)
        # Read through DuckLake, as dbt did. A direct read_blob has different
        # validation metadata and can legitimately fetch the object again.
        _ = conn.execute("SET cache_httpfs_profile_type = 'temp'")
        orders = conn.execute(
            "SELECT count(DISTINCT (shop_id, order_id)) "
            "FROM lake.raw_shopify_orders.orders"
        ).fetchone()
        assert orders == (2002,)
        hits = conn.execute(
            "SELECT cache_hit_count > 0, cache_miss_count "
            "FROM cache_httpfs_cache_access_info_query() WHERE cache_type = 'data'"
        ).fetchone()
        assert hits == (True, 0), f"expected warm blocks from dbt, got {hits}"

        # Warm a data file, then add both a positional delete and a new file.
        _ = conn.execute(
            "CREATE TABLE lake.main.cache_probe AS SELECT i FROM range(16384) t(i)"
        )
        assert conn.execute(
            "SELECT min(i) FROM lake.main.cache_probe WHERE i%2=0"
        ).fetchone() == (0,)
        _ = conn.execute("DELETE FROM lake.main.cache_probe WHERE i%2=0")
        _ = conn.execute(
            "INSERT INTO lake.main.cache_probe SELECT i FROM range(16384,24576) t(i)"
        )


def verify() -> None:
    with duckdb.connect() as conn:
        attach(conn)
        _ = conn.execute("SET cache_httpfs_profile_type = 'temp'")
        # Only the original data file has rows in this range. A new process
        # must hit its warmed block and still apply the positional deletes.
        old = conn.execute(
            "SELECT i FROM lake.main.cache_probe WHERE i < 16384 ORDER BY i"
        ).fetchall()
        assert old == [(i,) for i in range(1, 16384, 2)]
        hits = conn.execute(
            "SELECT cache_hit_count > 0 FROM cache_httpfs_cache_access_info_query() "
            "WHERE cache_type = 'data'"
        ).fetchone()
        assert hits == (True,), "expected a warm read of the original data file"
        actual = conn.execute(
            "SELECT i FROM lake.main.cache_probe ORDER BY i"
        ).fetchall()
        assert actual == [(i,) for i in (*range(1, 16384, 2), *range(16384, 24576))]


if __name__ == "__main__":
    os.environ.update(dbt_env(os.environ))
    assert os.environ["DBT_ENV_SECRET_DUCKLAKE_ENDPOINT"] == "http://object-store:9000"
    {"warm": warm, "verify": verify}[sys.argv[1]]()
