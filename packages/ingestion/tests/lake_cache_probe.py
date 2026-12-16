"""Change the fixture through the same bucket destination a load uses."""

import os

from analytics_client_config.ducklake_storage import (
    Bucket,
    read_settings,
    storage_location,
)

from analytics_ingestion.kit.migration_gates import sql_client
from analytics_ingestion.kit.runtime import target


def update() -> None:
    location = storage_location(os.environ)
    assert isinstance(location, Bucket)
    assert read_settings(location).endpoint_url == "http://object-store:9000"
    destination = target(os.environ, "shopify_orders").destination()
    with sql_client(destination, "raw_shopify_orders") as writer:
        writer.execute_sql("SET cache_httpfs_profile_type = 'temp'")
        writer.execute_sql("DELETE FROM lake.main.cache_probe WHERE i%2=0")
        hits = writer.execute_sql(
            "SELECT cache_hit_count > 0, cache_miss_count "
            "FROM cache_httpfs_cache_access_info_query() WHERE cache_type = 'data'"
        )
        assert hits == [(True, 0)], f"expected warm dbt blocks, got {hits}"
        writer.execute_sql(
            "INSERT INTO lake.main.cache_probe SELECT i FROM range(16384,24576) t(i)"
        )
        # Warm the new data and positional deletes for a new dbt process.
        assert writer.execute_sql(
            "SELECT count(DISTINCT i) FROM lake.main.cache_probe"
        ) == [(16384,)]


if __name__ == "__main__":
    update()
