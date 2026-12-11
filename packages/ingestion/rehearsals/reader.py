"""Read the drill's lake as a reader outside the stack does: a fresh DuckDB
connection, the read-only catalog login and, in a bucket, the reader's own key."""

import json
import os
import sys
import time
from pathlib import Path
from typing import cast
from urllib.parse import urlsplit

import duckdb
from analytics_client_config.ducklake_storage import URL_STYLE

WORK = Path("/fixture")


def count(root: str) -> int:
    with duckdb.connect(config={"threads": 2}) as db:
        db.execute("LOAD postgres")
        db.execute(
            "CREATE SECRET (TYPE POSTGRES, HOST ?, PORT ?, "
            "DATABASE ?, USER 'ducklake_reader', PASSWORD ?)",
            [
                os.environ["DUCKLAKE_CATALOG_HOST"],
                int(os.environ["DUCKLAKE_CATALOG_PORT"]),
                (WORK / "database").read_text(),
                (WORK / "reader-password").read_text().strip(),
            ],
        )
        if root.startswith("s3://"):
            key = cast(dict[str, str], json.loads((WORK / "reader.json").read_text()))
            endpoint = urlsplit(key["endpoint_url"])
            db.execute(
                "CREATE SECRET (TYPE S3, KEY_ID ?, SECRET ?, REGION ?, "
                f"ENDPOINT ?, URL_STYLE '{URL_STYLE}', USE_SSL ?, SCOPE ?)",
                [
                    key["access_key_id"],
                    key["secret_access_key"],
                    key["region"],
                    endpoint.netloc,
                    endpoint.scheme == "https",
                    root,
                ],
            )
        # No override: the attach fails unless the catalog records this root.
        literal = root.replace("'", "''")
        db.execute(
            "ATTACH 'ducklake:postgres:' AS lake "
            f"(DATA_PATH '{literal}', METADATA_SCHEMA 'lake', READ_ONLY)"
        )
        row = db.execute("SELECT count(*) FROM lake.main.orders").fetchone()
        assert row is not None
        return cast(int, row[0])


def main() -> None:
    label, expected = sys.argv[1], int(sys.argv[2])
    found = count((WORK / "root").read_text())
    if found != expected:
        raise SystemExit(f"reader counted {found} orders, expected {expected}")
    elapsed = time.time() - float((WORK / "restore-start").read_text())
    sys.stdout.write(f"{label} restore_through_reader_seconds={elapsed:.2f}\n")


if __name__ == "__main__":
    main()
