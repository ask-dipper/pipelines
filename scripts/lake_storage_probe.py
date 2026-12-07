"""Verify file retention inside the disposable lake-storage rehearsal."""

import os
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from analytics_ingestion.kit.lake_maintenance import maintain
from analytics_ingestion.kit.migration_gates import sql_client
from analytics_ingestion.kit.runtime import target


def main() -> None:
    destination = target(os.environ, "shopify_orders").destination()
    root = os.environ["DUCKLAKE_DATA_PATH"].rstrip("/")
    with sql_client(destination, "raw_shopify_orders") as writer:
        counts = writer.execute_sql("select count(*) from raw_shopify_orders.orders")
        models = writer.execute_sql(
            "select table_schema from information_schema.tables "
            "where table_name='stg_shopify_orders__orders'"
        )
        assert counts == [(2002,)] and models
        for model in models:
            assert (
                writer.execute_sql(
                    f'select count(*) from "{model[0]}".stg_shopify_orders__orders'
                )
                == counts
            )
        size = writer.execute_sql(
            "select count(*), sum(size) from read_blob(%s)", root + "/**/*.parquet"
        )
        assert size and size[0][0] > 0
        print(f"rows=2002 objects={size[0][0]} parquet_bytes={size[0][1]}")
        writer.execute_sql("create table main.storage_drill(id bigint)")
        writer.execute_sql(
            "insert into main.storage_drill select i from range(8192) t(i)"
        )
        writer.execute_sql("delete from main.storage_drill")
        writer.execute_sql(
            "insert into main.storage_drill select i from range(9000, 17000) t(i)"
        )
        retained = writer.execute_sql(
            "select snapshot_id, snapshot_time from ducklake_snapshots('lake') "
            "order by snapshot_id desc limit 1"
        )
        assert retained
        latest: Sequence[object] = retained[0]
        snapshot_id, snapshot_time = latest
        assert isinstance(snapshot_id, int) and isinstance(snapshot_time, datetime)
        writer.execute_sql("delete from main.storage_drill")
        writer.execute_sql("insert into main.storage_drill values (-1)")
        expired = maintain(
            destination, 7, snapshot_time + timedelta(days=7), timedelta(days=1)
        )
        assert expired.snapshots and expired.files
        assert writer.execute_sql(
            f"select count(*), min(id) from main.storage_drill "
            f"at (version => {snapshot_id})"
        ) == [(8000, 9000)]
        old = root + "/main/storage_drill/interrupted.parquet"
        young = root + "/main/storage_drill/in-flight.parquet"
        writer.execute_sql("copy (select 0::bigint id) to %s (format parquet)", old)
        # S3 modification times have one-second precision. Choose a cutoff
        # strictly between the orphan and the file awaiting catalog commit.
        time.sleep(2)
        cutoff = datetime.now(UTC)
        time.sleep(2)
        writer.execute_sql("begin")
        try:
            writer.execute_sql(
                "copy (select 1::bigint id) to %s (format parquet)", young
            )
            kept = maintain(
                destination, 7, cutoff + timedelta(days=1), timedelta(days=1)
            )
            assert kept.orphans >= 1
            files = writer.execute_sql(
                "select file from glob(%s)", root + "/main/storage_drill/*.parquet"
            )
            assert files and (old,) not in files and (young,) in files
            writer.execute_sql(
                "call ducklake_add_data_files('lake','storage_drill',%s,"
                "schema=>'main')",
                young,
            )
            writer.execute_sql("commit")
        except BaseException:
            writer.execute_sql("rollback")
            raise
        assert writer.execute_sql("select id from main.storage_drill order by id") == [
            (-1,),
            (1,),
        ]


if __name__ == "__main__":
    main()
