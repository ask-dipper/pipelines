"""Use the real SQLAlchemy dialect and DB-API. Only the Google client is offline."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import dagster as dg
import pytest
from analytics_client_config import SqlSnapshot, SqlWindowedTable
from analytics_client_config.run_tags import LOADS_RAW, STARTABLE
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery
from google.cloud.exceptions import Forbidden
from google.oauth2 import service_account

from analytics_ingestion.bigquery.source import source
from analytics_ingestion.definitions import defs
from analytics_ingestion.kit.windowed import load
from tests.bigquery_fakes import CONNECTION, environment
from tests.client_files import write_client

START = datetime(2026, 3, 8, 4, 30, tzinfo=UTC)
HOUR = START + timedelta(hours=1)
END = START + timedelta(days=1)
ZONE = "America/New_York"
GIB = 2**30
CONFIG = replace(
    CONNECTION,
    tables={
        "orders": SqlWindowedTable("updated_at", ("order_id",)),
        "refunds": SqlSnapshot(),
    },
)
CLIENT = """sources:
  bigquery:
    goodday:
      project: source-project
      dataset: merchant_fixture
      billing_project: billing-project
      location: US
      history_start: 2026-01-01
      tables:
        orders:
          window_column: updated_at
          primary_key: [order_id]
        refunds: {}
        unpruned:
          window_column: updated_at
          primary_key: [order_id]
          prune_deletes: false
"""
JOB = "bigquery_estimate"
Query = tuple[str, dict[str, object]]


class Provider:
    def __init__(self, patch: pytest.MonkeyPatch) -> None:
        self.reads: list[Query] = []
        self.estimates: list[Query] = []
        self.kind = "TIMESTAMP"
        self.denied = self.missing = False

        def table(
            _client: bigquery.Client, ref: bigquery.TableReference, **_: object
        ) -> bigquery.Table:
            assert (
                ref.project == "source-project" and ref.dataset_id == "merchant_fixture"
            )
            return bigquery.Table(
                ref,
                schema=[
                    bigquery.SchemaField("order_id", "INTEGER"),
                    bigquery.SchemaField("updated_at", self.kind),
                ],
            )

        def api(
            client: bigquery.Client, *_: object, **options: object
        ) -> dict[str, object]:
            assert client.project == "billing-project" and client.location == "US"
            assert options["method"] == "POST"
            request = cast(dict[str, object], options["data"])
            if options["path"] == "/projects/billing-project/jobs":
                return self.dry(request)
            assert options["path"] == "/projects/billing-project/queries"
            assert request["location"] == "US"
            self.reads.append((str(request["query"]), request))
            return {
                "jobComplete": True,
                "totalRows": "1",
                "schema": {"fields": [{"name": "order_id", "type": "INTEGER"}]},
                "rows": [{"f": [{"v": "1"}]}],
            }

        def credentials(*_: object, **__: object) -> AnonymousCredentials:
            return AnonymousCredentials()

        patch.setattr(
            service_account.Credentials, "from_service_account_info", credentials
        )
        patch.setattr(bigquery.Client, "get_table", table)
        patch.setattr(bigquery.Client, "_call_api", api)

    def dry(self, request: dict[str, object]) -> dict[str, object]:
        config = cast(dict[str, object], request["configuration"])
        assert config["dryRun"] is True
        job = cast(dict[str, object], config["query"])
        query = str(job["query"])
        self.estimates.append((query, job))
        assert "maximumBytesBilled" not in job
        assert job["useQueryCache"] is False
        if self.denied:
            raise Forbidden("private SELECT some_data")
        size = (6 if "DISTINCT" in query else 80) * GIB
        stats = (
            {}
            if self.missing
            else {
                "totalBytesProcessed": str(size),
                "totalBytesProcessedAccuracy": "UPPER_BOUND",
            }
        )
        return {**request, "statistics": {"query": stats}}


def configured(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Provider:
    for name, value in environment(tmp_path).items():
        monkeypatch.setenv(name, value)
    _ = write_client(monkeypatch, tmp_path, CLIENT, zone=ZONE)
    return Provider(monkeypatch)


def preview(**overrides: str) -> dg.ExecuteInProcessResult:
    job = defs().resolve_job_def(JOB)
    assert STARTABLE.items() <= job.tags.items()
    assert not LOADS_RAW.items() <= job.tags.items()
    fields = {
        "connection": "goodday",
        "table": "orders",
        "start": START.isoformat(),
        "end": END.isoformat(),
        **overrides,
    }
    result = job.execute_in_process(
        run_config={"ops": {"estimate": {"config": fields}}}, raise_on_error=False
    )
    assert not result.get_asset_materialization_events()
    return result


def answer(**settings: str) -> dict[str, object]:
    result = preview(**settings)
    assert result.success
    [output] = [event for event in result.all_events if event.is_successful_output]
    return cast(dict[str, object], output.step_output_data.metadata["estimate"].value)


@pytest.mark.parametrize("kind", ["TIMESTAMP", "DATETIME", "DATE"])
def test_preview_only_dry_runs_the_real_queries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    api = configured(tmp_path, monkeypatch)
    api.kind = kind
    for end in (HOUR, END):
        result = answer(end=end.isoformat())
        assert result["connection"] == "goodday" and result["table"] == "orders"
        assert result["data"] == {"bytes": 80 * GIB, "accuracy": "UPPER_BOUND"}
        assert result["keys"] == {"bytes": 6 * GIB, "accuracy": "UPPER_BOUND"}
        assert result["read"] == "window"
        assert result["start"] == (
            "2026-03-07" if kind == "DATE" else START.isoformat()
        )
        if kind == "DATE":
            assert result["end"] == ("2026-03-09" if end == HOUR else "2026-03-10")
        else:
            assert result["end"] == end.isoformat()
    assert len(api.estimates) == 4 and not api.reads
    assert not (tmp_path / "state").exists()
    _ = load(
        source("goodday", CONFIG, ZONE),
        environment(tmp_path),
        (START, END),
        ["orders", "orders_keys"],
    )

    def shape(queries: list[Query]) -> list[tuple[str, object]]:
        return [(q, config.get("queryParameters")) for q, config in sorted(queries)]

    assert shape(api.estimates[-2:]) == shape(api.reads)


def test_snapshot_and_disabled_pruning_need_no_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = configured(tmp_path, monkeypatch)
    full = answer(table="refunds")
    assert full["read"] == "snapshot"
    assert full["start"] is full["end"] is full["keys"] is None
    assert "WHERE" not in api.estimates[0][0]
    assert answer(table="unpruned")["keys"] is None
    api.missing = True
    assert answer(table="unpruned")["data"] == {"bytes": None, "accuracy": None}
    assert len(api.estimates) == 3 and not api.reads


def test_unknown_bounds_and_denied_dry_runs_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = configured(tmp_path, monkeypatch)
    for settings in (
        {"connection": "elsewhere"},
        {"table": "orders_keys"},
        {"end": START.isoformat()},
        {"start": "2026-03-08"},
    ):
        assert not preview(**settings).success
    assert not api.estimates
    api.denied = True
    result = preview()
    assert not result.success and len(api.estimates) == 1
    assert not api.reads
    assert "private SELECT" not in str(
        result.get_step_failure_events()[0].event_specific_data
    )
