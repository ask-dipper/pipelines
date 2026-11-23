from collections.abc import Iterator
from pathlib import Path

import dlt
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.errors import causes, raising_cause


class SourceError(Exception):
    """An error a source defines and its callers handle."""


def _run_failing(root: Path, error: Exception) -> None:
    """Run a dlt pipeline whose only resource raises ``error``."""

    @dlt.resource(name="rows")
    def rows() -> Iterator[dict[str, int]]:
        yield {"id": 1}
        raise error

    pipeline = dlt.pipeline(
        "failing",
        pipelines_dir=str(root / "state"),
        destination=dlt.destinations.duckdb(str(root / "warehouse.duckdb")),
        dataset_name="raw_failing",
    )
    _ = pipeline.run(rows())


def test_a_failed_step_raises_the_source_error_in_dlts_place(tmp_path: Path) -> None:
    with (
        pytest.raises(SourceError, match="the shop refused") as raised,
        raising_cause(SourceError),
    ):
        _run_failing(tmp_path, SourceError("the shop refused"))

    assert isinstance(raised.value.__cause__, PipelineStepFailed)


def test_a_step_that_failed_for_another_reason_raises_as_it_was(
    tmp_path: Path,
) -> None:
    with pytest.raises(PipelineStepFailed), raising_cause(SourceError):
        _run_failing(tmp_path, ValueError("a bug"))


def test_the_chain_ends_at_an_error_raised_from_itself() -> None:
    error = SourceError("loops")
    error.__cause__ = ValueError("inner")
    error.__cause__.__cause__ = error

    assert [str(found) for found in causes(error)] == ["loops", "inner"]
