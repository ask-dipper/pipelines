"""Progress lines a load writes to its run's log while it runs."""

import dlt
import pytest

from analytics_ingestion.kit.progress import PERIOD, ProgressLog


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


def test_extract_writes_rows_so_far_each_period_and_in_all_at_the_end(
    clock: Clock,
) -> None:
    lines: list[str] = []
    progress = ProgressLog(lines.append, clock)

    with progress("Extract shopify"):
        progress.update("Resources", 0, 2)
        progress.update("orders", 4000)
        assert lines == []
        clock.now = PERIOD
        progress.update("line_items", 8500)
        progress.update("Resources", 1)
        progress.update("_dlt_pipeline_state", 1)
        clock.now = PERIOD + 100
        progress.update("orders", 500)
        clock.now = PERIOD + 110

    assert lines == [
        (
            "Extract shopify: 12,500 rows so far (line_items 8,500, orders 4,000), "
            "0 of 2 resources done, 30s in."
        ),
        (
            "Extract shopify: 13,000 rows so far (line_items 8,500, orders 4,500), "
            "1 of 2 resources done, 2m 10s in."
        ),
        (
            "Extract shopify: 13,000 rows in all (line_items 8,500, orders 4,500), "
            "1 of 2 resources done, 2m 20s in."
        ),
    ]


def test_a_long_load_counts_jobs_and_leaves_the_package_id_out(clock: Clock) -> None:
    lines: list[str] = []
    progress = ProgressLog(lines.append, clock)

    with progress("Load shopify in 1795316446.123"):
        progress.update("Jobs", inc=0, inc_total=7)
        progress.update("Jobs")
        progress.update("Jobs", label="Failed")
        clock.now = PERIOD
        progress.update("Jobs")

    assert lines == [
        "Load shopify: 2 of 7 jobs done, 30s in.",
        "Load shopify: 2 of 7 jobs done, 30s in.",
    ]


def test_a_short_step_with_no_rows_writes_nothing(clock: Clock) -> None:
    lines: list[str] = []
    progress = ProgressLog(lines.append, clock)

    with progress("Load shopify in 1795316446.123"):
        progress.update("Jobs", inc=1, total=1)
    with progress("Normalize shopify in 1795316446.123"):
        progress.update("Files", 1, 1)
        progress.update("orders", 10)

    assert lines == []


def test_only_the_largest_tables_are_named(clock: Clock) -> None:
    lines: list[str] = []
    progress = ProgressLog(lines.append, clock)

    with progress("Extract wide"):
        for index in range(8):
            progress.update(f"table_{index}", index + 1)

    assert lines == [
        (
            "Extract wide: 36 rows in all (table_7 8, table_6 7, table_5 6, table_4 5, "
            "table_3 4, table_2 3, 2 more tables), 0s in."
        )
    ]


def test_a_real_dlt_pipeline_reports_its_rows(tmp_path: object) -> None:
    lines: list[str] = []
    pipeline = dlt.pipeline(
        pipeline_name="progress_check",
        pipelines_dir=str(tmp_path),
        destination=dlt.destinations.duckdb(f"{tmp_path}/check.duckdb"),
        dataset_name="raw",
        progress=ProgressLog(lines.append),
    )

    _ = pipeline.run([{"id": 1}, {"id": 2}, {"id": 3}], table_name="pets")

    assert len(lines) == 1
    assert lines[0].startswith("Extract progress_check: 3 rows in all (pets 3), ")
