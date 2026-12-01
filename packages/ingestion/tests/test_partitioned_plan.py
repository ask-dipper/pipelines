"""Tests for per-source Plan options on partitioned_capture."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config.run_tags import API_BUDGET

from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan
from tests.test_partitioned import JOB, Recorder, definitions, env, run

__all__ = ["env"]


@pytest.mark.usefixtures("env")
def test_a_plan_can_set_days_per_run_and_api_budget(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder()
    recorder.days_per_run = 3
    recorder.api_budget = "shopifyql"
    defs = definitions(monkeypatch, tmp_path, recorder)
    job = defs.resolve_job_def(JOB)

    assert job.backfill_policy == dg.BackfillPolicy.multi_run(3)
    assert job.tags[API_BUDGET] == "shopifyql"

    with pytest.raises(ValueError, match="days_per_run"):
        Plan(date(2026, 7, 1), Load(JOB, "raw_fake"), None, days_per_run=0)


@pytest.mark.usefixtures("env")
def test_a_plain_run_respects_custom_days_per_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder()
    recorder.days_per_run = 3
    defs = definitions(monkeypatch, tmp_path, recorder)
    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        recorder.windows.clear()

        # Four days behind exceeds days_per_run=3 and refuses without reading.
        class Frozen(datetime):
            @classmethod
            def now(cls, tz: object = None) -> datetime:
                assert tz is UTC
                return datetime(2026, 7, 5, 16, tzinfo=UTC)

        monkeypatch.setattr("analytics_ingestion.kit.partitioned.datetime", Frozen)
        with pytest.raises(dg.Failure, match="reads at most 3 days"):
            run(defs, instance, None)
        assert recorder.windows == []
