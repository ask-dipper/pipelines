from pathlib import Path

import dagster as dg
import dlt
import pytest
from dlt.destinations.impl.duckdb.factory import duckdb

from analytics_ingestion.defs.raw_look import job, loaded_datasets, refusal
from analytics_ingestion.kit.dagster import STARTABLE, dataset_tag
from analytics_ingestion.kit.raw_look import MAX_TEXT, LookFailed, look, look_at
from analytics_ingestion.kit.run_lanes import CHECK_LANE

DATASET = "raw_helpdesk"
TICKETS: list[dict[str, object]] = [
    {"id": 1, "subject": "Late parcel", "email": "ada@example.com", "tags": ["vip"]},
    {"id": 2, "subject": "x" * 500, "email": "bo@example.com", "tags": []},
]


def _warehouse(root: Path) -> duckdb:
    """A DuckDB file that holds seven tickets in ``raw_helpdesk``."""
    destination = dlt.destinations.duckdb(str(root / "warehouse.duckdb"))
    pipeline = dlt.pipeline(
        "helpdesk",
        pipelines_dir=str(root / "state"),
        destination=destination,
        dataset_name=DATASET,
    )
    more = [{"id": n, "subject": "More", "email": None} for n in range(3, 8)]
    _ = pipeline.run([*TICKETS, *more], table_name="tickets")
    return dlt.destinations.duckdb(str(root / "warehouse.duckdb"))


def test_a_look_lists_each_table_with_its_columns_and_no_rows(tmp_path: Path) -> None:
    report = look(_warehouse(tmp_path), DATASET)

    assert report.dataset == DATASET
    assert [table.name for table in report.tables] == ["tickets", "tickets__tags"]
    tickets = report.tables[0]
    assert tickets.columns["id"] == "bigint"
    assert tickets.columns["subject"] == "varchar"
    assert all(table.sample == [] for table in report.tables)


def test_a_look_at_one_table_reads_at_most_five_rows(tmp_path: Path) -> None:
    report = look(_warehouse(tmp_path), DATASET, "TICKETS")

    (table,) = report.tables
    assert table.name == "tickets"
    assert len(table.sample) == 5
    assert set(table.sample[0]) >= {"id", "subject", "email"}
    assert all(len(str(row["subject"])) <= MAX_TEXT + 1 for row in table.sample), (
        "Long text is cut"
    )


def test_a_look_names_the_tables_when_asked_for_one_there_isnt(tmp_path: Path) -> None:
    with pytest.raises(LookFailed, match="no table named orders. It has tickets"):
        _ = look(_warehouse(tmp_path), DATASET, "orders")


def test_a_look_at_a_dataset_with_no_tables_says_so(tmp_path: Path) -> None:
    with pytest.raises(LookFailed, match="no tables in raw_klaviyo"):
        _ = look(_warehouse(tmp_path), "raw_klaviyo")


def test_a_look_refuses_a_name_that_is_not_an_identifier(tmp_path: Path) -> None:
    with pytest.raises(LookFailed, match="letters, digits and underscores"):
        _ = look(_warehouse(tmp_path), "raw'; drop table x; --")


def test_a_look_is_not_for_the_local_target(tmp_path: Path) -> None:
    env = {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_INGESTION_STATE_ROOT": str(tmp_path),
    }
    with pytest.raises(LookFailed, match="DuckDB file per source"):
        _ = look_at(env, DATASET)


@dg.op
def _nothing() -> None:
    return None


def _repository() -> dg.RepositoryDefinition:
    load = dg.JobDefinition(
        graph_def=dg.GraphDefinition(name="helpdesk_load", node_defs=[_nothing]),
        tags={**STARTABLE, **dataset_tag("RAW_Helpdesk")},
    )
    return dg.Definitions(jobs=[job, load]).get_repository_def()


def test_the_job_reads_only_a_dataset_a_load_writes() -> None:
    allowed = loaded_datasets(_repository())

    assert allowed == {"raw_helpdesk"}
    assert refusal(allowed, "RAW_HELPDESK") is None
    assert (
        refusal(allowed, "marts")
        == "No load here writes marts. Loads write: raw_helpdesk."
    )


def test_the_job_is_startable_and_runs_beside_loads() -> None:
    assert STARTABLE.items() <= job.tags.items()
    assert CHECK_LANE.items() <= job.tags.items()
    assert str(job.description or "").strip()
