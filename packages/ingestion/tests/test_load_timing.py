"""A single load attempt owns all phase times, even with multiple tables."""

import json
import logging
from collections.abc import Iterator, Mapping
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Literal, cast

import dlt
import pytest
from dlt.extract.source import DltSource
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit import progress
from analytics_ingestion.kit.windowed import load, pipeline
from tests.test_windowed import END, START, fake_source, local


def reports(caplog: pytest.LogCaptureFixture) -> list[dict[str, object]]:
    return [
        cast(dict[str, object], json.loads(line.removeprefix("Load timing: ")))
        for line in caplog.messages
        if line.startswith("Load timing: ")
    ]


def test_one_record_per_attempt_excludes_queue_and_recovery_work(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=progress.LOG.name)
    now = 40.0  # queue time belongs to the caller
    collector = progress.ProgressLog(clock=lambda: now)
    with progress.attempt("fixture", clock=lambda: now) as timing:
        timing.opening(pending=True)
        with collector("Load prior"):
            now += 12
        timing.recovered()
        timing.writing(collector)
        for step, duration in (
            ("Extract fixture", 5),
            ("Normalize fixture", 3),
            ("Load fixture", 2),
        ):
            with collector(step):
                now += duration
                collector.update("orders")
                collector.update("refunds")
    assert reports(caplog) == [
        {
            "source": "fixture",
            "total_ms": 22000,
            "recovery_ms": 12000,
            "extract_ms": 5000,
            "normalize_ms": 3000,
            "load_ms": 2000,
            "failed_phase": None,
        }
    ]


def test_empty_and_multi_table_loads_do_not_duplicate_timing(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=progress.LOG.name)
    env = local(tmp_path)
    _ = load(fake_source(), env, (START, END))
    [report] = reports(caplog)
    assert report["failed_phase"] is None
    assert all(
        isinstance(report[f"{phase}_ms"], int)
        for phase in ("extract", "normalize", "load")
    )
    assert report["recovery_ms"] is None
    opened = pipeline("fake", env)
    _ = opened.extract(dlt.resource([{"id": 2}], name="pending"))

    def empty(_env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
        assert not pipeline("fake", env).has_pending_data
        return DltSource.from_data(
            dlt.Schema("fake"), "fake", [dlt.resource([], name="lists")]
        )

    result = load(replace(fake_source(), read=empty), env, (START, END), ["lists"])
    assert result["lists_rows"] == 0
    assert len(reports(caplog)) == 2
    assert isinstance(reports(caplog)[1]["recovery_ms"], int)


def test_a_partial_read_fails_without_logging_its_payload(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=progress.LOG.name)
    error = "https://example.invalid/?token=personal"

    def records() -> Iterator[dict[str, str]]:
        yield {"id": "private-row"}
        raise ValueError(error)

    def broken(_env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
        return DltSource.from_data(
            dlt.Schema("fake"), "fake", [dlt.resource(records(), name="lists")]
        )

    with pytest.raises(PipelineStepFailed, match="personal"):
        _ = load(
            replace(fake_source(), read=broken),
            local(tmp_path),
            (START, END),
            ["lists"],
        )
    [report] = reports(caplog)
    assert report["failed_phase"] == "extract"
    assert report["load_ms"] is report["normalize_ms"] is None
    assert "private-row" not in caplog.text
    assert "personal" not in caplog.text


@pytest.mark.parametrize("phase", ["normalize", "load"])
def test_write_failure_preserves_the_cause_and_names_only_the_phase(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    phase: Literal["normalize", "load"],
) -> None:
    caplog.set_level(logging.INFO, logger=progress.LOG.name)
    opened = pipeline("fake", local(tmp_path))
    error = PipelineStepFailed(opened, phase, "fixture", ValueError("sensitive"))
    with (
        pytest.raises(PipelineStepFailed) as failed,
        progress.attempt("fake") as timing,
    ):
        timing.writing(opened.collector)
        raise error
    assert failed.value is error
    assert reports(caplog)[0]["failed_phase"] == phase
    assert "sensitive" not in caplog.text


def test_failure_before_opening_the_source(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=progress.LOG.name)
    with pytest.raises(ValueError, match="empty"):
        _ = load(fake_source(), local(tmp_path), (END, START))
    [report] = reports(caplog)
    assert report["failed_phase"] == "prepare"
    assert report["extract_ms"] is None
