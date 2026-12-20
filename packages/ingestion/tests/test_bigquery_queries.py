"""Exercise the BigQuery SQLAlchemy dialect and DB-API with an offline provider."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery
from google.oauth2 import service_account

from analytics_ingestion.bigquery.source import source
from analytics_ingestion.kit.windowed import load
from tests.bigquery_fakes import CONNECTION, environment


@pytest.mark.parametrize(
    ("kind", "bounds"),
    [
        ("TIMESTAMP", ("2026-03-08 04:30:00+00:00", "2026-03-09 04:30:00+00:00")),
        ("DATETIME", ("2026-03-08T04:30:00.000000", "2026-03-09T04:30:00.000000")),
        # The window spans three local dates across the spring clock change.
        ("DATE", ("2026-03-07", "2026-03-10")),
    ],
)
def test_only_the_windowed_read_binds_dates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str, bounds: tuple[str, str]
) -> None:
    reads: list[tuple[str, object]] = []

    def credentials(*_: object, **__: object) -> AnonymousCredentials:
        return AnonymousCredentials()

    def table(
        _client: bigquery.Client, ref: bigquery.TableReference, **_: object
    ) -> bigquery.Table:
        assert (
            ref.project == CONNECTION.project and ref.dataset_id == CONNECTION.dataset
        )
        return bigquery.Table(
            ref,
            schema=[
                bigquery.SchemaField("order_id", "INTEGER"),
                bigquery.SchemaField("updated_at", kind),
            ],
        )

    def api(
        client: bigquery.Client,
        *,
        method: str,
        path: str,
        data: dict[str, object],
        **_: object,
    ) -> dict[str, object]:
        assert client.project == CONNECTION.billing_project
        assert method == "POST" and path == "/projects/billing-project/queries"
        assert data["location"] == CONNECTION.location
        assert data["useQueryCache"] is False
        assert "maximumBytesBilled" not in data
        reads.append((str(data["query"]), data["queryParameters"]))
        return {
            "jobComplete": True,
            "totalRows": "1",
            "schema": {"fields": [{"name": "order_id", "type": "INTEGER"}]},
            "rows": [{"f": [{"v": "1"}]}],
        }

    monkeypatch.setattr(
        service_account.Credentials, "from_service_account_info", credentials
    )
    monkeypatch.setattr(bigquery.Client, "get_table", table)
    monkeypatch.setattr(bigquery.Client, "_call_api", api)
    start = datetime(2026, 3, 8, 4, 30, tzinfo=UTC)
    _ = load(
        source("goodday", CONNECTION, "America/New_York"),
        environment(tmp_path),
        (start, start + timedelta(days=1)),
        ["orders", "orders_keys", "inventory_by_item"],
    )

    assert len(reads) == 3
    [window] = [params for query, params in reads if "WHERE" in query]
    assert window == [
        {
            "name": f"updated_at_{index}",
            "parameterType": {"type": kind},
            "parameterValue": {"value": bound},
        }
        for index, bound in enumerate(bounds, start=1)
    ]
    [keys] = [params for query, params in reads if "SELECT DISTINCT" in query]
    [snapshot] = [params for query, params in reads if "inventory_by_item" in query]
    assert keys == snapshot == []
