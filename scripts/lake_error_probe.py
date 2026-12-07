"""Reject a bad writer using a new run-local file and check both frameworks' output."""

import json
import os
import subprocess
import sys
import tempfile
import traceback
from pathlib import Path


def query_errors(env: dict[str, str], work: Path) -> str:
    root = env["DUCKLAKE_DATA_PATH"]
    query = f"select count(*) as n from read_parquet('{root}**/*.parquet')"
    if sys.argv[1] == "ingestion":
        from analytics_ingestion.kit.migration_gates import sql_client
        from analytics_ingestion.kit.runtime import target
        from dlt.destinations.exceptions import DatabaseException

        try:
            destination = target(env, "shopify_orders").destination()
            with sql_client(destination, "raw_shopify_orders") as client:
                _ = client.execute_sql(query)
        except DatabaseException as error:
            return "".join(traceback.format_exception(error))
        raise AssertionError("Invalid credentials unexpectedly read the lake")
    result = subprocess.run(
        ["analytics-dbt", "show", "--inline", query],
        env=env
        | {
            "DBT_NAMESPACE": "storage_probe",
            "DBT_LOG_PATH": str(work / "logs"),
            "DBT_TARGET_PATH": str(work / "target"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode != 0
    artifacts = [
        f.read_text()
        for f in work.rglob("*")
        if f.suffix in (".json", ".log") and f.name != "probe-settings.json"
    ]
    return result.stdout + result.stderr + "".join(artifacts)


def main() -> None:
    with tempfile.TemporaryDirectory() as folder:
        work = Path(folder)
        file = work / "probe-settings.json"
        for endpoint in ("http://object-store:9000", "http://127.0.0.1:1"):
            settings = {
                "endpoint_url": endpoint,
                "region": "region-sentinel",
                "access_key_id": "id-sentinel",
                "secret_access_key": "key-sentinel",
            }
            _ = file.write_text(json.dumps(settings))
            output = query_errors(
                dict(os.environ, DUCKLAKE_S3_SETTINGS_PATH=str(file)), work
            )
            sensitive = [*settings.values(), endpoint.partition("://")[2]]
            assert all(value not in output for value in sensitive), (
                "S3 settings appeared in error output"
            )
            assert "Object storage request failed" in output or "HTTP" in output, (
                "Expected an object-store error"
            )
    print("Verified that bucket errors and dbt artifacts omit S3 settings.")


if __name__ == "__main__":
    main()
