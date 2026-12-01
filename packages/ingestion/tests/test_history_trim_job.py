"""The Dagster job must bind a destructive trim to two reviewed runs."""

from collections.abc import Mapping
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
import pytest
from analytics_client_config import CONFIG_VARIABLE
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE

from analytics_ingestion.defs import source_history_trim as module
from analytics_ingestion.defs.history_trim_revision import checked_config
from analytics_ingestion.shopify import order_source
from analytics_ingestion.shopify.history_trim import OrderIds, Trim
from tests.dagster_runs import report
from tests.no_sleep import no_sleep
from tests.pipe_fakes import client_repo, commit
from tests.shopify_fakes import FakeShop, order
from tests.source_environment import write_settings
from tests.test_order_source import rows, run

SOURCE = "shopify_orders"
CUTOFF = "2026-01-01"
BASE = """version: 1
client: example
reporting_time_zone: America/Los_Angeles
warehouse: ducklake
sources:
  shopify_orders:
    history_start: 2025-01-01
"""
TAGS = {module.ACTOR: "test@example.com", EXCLUSIVE_RESOURCE: module.resource(SOURCE)}


class CheckConfig(dg.Config):
    source: str
    revision: str


@dg.op(name=module.DBT_OP)
def verified_project(config: CheckConfig) -> None:
    assert config.source == SOURCE


check_job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=module.DBT_JOB, node_defs=[verified_project])
)


def settings(mode: str, **more: str) -> dict[str, object]:
    return {
        "ops": {
            module.OP_NAME: {
                "config": {
                    "source": SOURCE,
                    "cutoff": CUTOFF,
                    "mode": mode,
                    **more,
                }
            }
        }
    }


def test_reviewed_transition_cannot_lower_the_saved_cutoff(tmp_path: Path) -> None:
    repo = client_repo(tmp_path)
    before = BASE.replace("2025-01-01", CUTOFF) + f"    retain_from: {CUTOFF}\n"
    parent = commit(repo, {"client.yaml": before})
    lower = "2025-12-31"
    _ = commit(
        repo,
        {
            "client.yaml": before.replace(
                f"retain_from: {CUTOFF}", f"retain_from: {lower}"
            )
        },
    )
    env = {
        CONFIG_VARIABLE: str(repo / "client.yaml"),
        "ANALYTICS_CLIENT_REPO": str(repo),
    }
    trim = Trim(SOURCE, date.fromisoformat(lower), ZoneInfo("America/Los_Angeles"))
    with pytest.raises(ValueError, match="cannot lower the retained cutoff"):
        _ = checked_config(env, parent, trim)


def test_only_matching_confirmation_can_delete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = client_repo(tmp_path)
    root = tmp_path / "state-root"
    root.mkdir()
    for name, value in write_settings(root).items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("ANALYTICS_CLIENT_REPO", str(repo))
    monkeypatch.setenv(CONFIG_VARIABLE, str(repo / "client.yaml"))
    revision = commit(repo, {"client.yaml": BASE, "models/kept.sql": "select 1\n"})
    shop = FakeShop()
    shop.add(order(1, created="2025-12-31T12:00:00Z"))
    shop.add(order(2, created="2026-01-01T08:00:00Z"))
    _ = run(root, shop)
    read = order_source.retained_ids

    def fake(env: Mapping[str, str], cutoff: datetime) -> OrderIds:
        return read(env, cutoff, transport=shop, sleeper=no_sleep)

    monkeypatch.setattr(order_source, "retained_ids", fake)
    with dg.instance_for_test() as instance:
        orders = dg.AssetKey(["raw", SOURCE, "orders"])
        original_partitions = {"2025-12-31", CUTOFF}
        for partition in original_partitions:
            instance.report_runless_asset_event(
                dg.AssetMaterialization(orders, partition=partition)
            )
        with pytest.raises(dg.Failure, match="exclusive-resource tag"):
            _ = module.job.execute_in_process(
                instance=instance,
                tags={module.ACTOR: TAGS[module.ACTOR]},
                run_config=settings("preview"),
            )
        preview = module.job.execute_in_process(
            instance=instance, tags=TAGS, run_config=settings("preview")
        )
        assert report(preview)["revision"] == revision
        assert rows(root, "select count(*) from {s}.orders") == [(2,)]
        check = check_job.execute_in_process(
            instance=instance,
            tags=TAGS,
            run_config={
                "ops": {
                    module.DBT_OP: {"config": {"source": SOURCE, "revision": revision}}
                }
            },
        )
        apply = settings(
            "apply", preview_run_id=preview.run_id, project_check_run_id=check.run_id
        )
        with pytest.raises(dg.Failure, match="committed retention cutoff"):
            _ = module.job.execute_in_process(
                instance=instance, tags=TAGS, run_config=apply
            )
        applied_revision = commit(
            repo,
            {
                "client.yaml": BASE.replace("2025-01-01", CUTOFF)
                + f"    retain_from: {CUTOFF}\n"
            },
        )
        with pytest.raises(dg.Failure, match="review run from the same person"):
            _ = module.job.execute_in_process(
                instance=instance,
                tags={**TAGS, module.ACTOR: "elsewhere@example.com"},
                run_config=apply,
            )
        done = module.job.execute_in_process(
            instance=instance, tags=TAGS, run_config=apply
        )
        assert instance.get_materialized_partitions(orders) == original_partitions
        assert instance.get_run_by_id(preview.run_id) is not None

    assert report(done)["receipt_run"] == done.run_id
    assert report(done)["build_revision"] == applied_revision
    assert report(done)["rows"] == report(preview)["rows"]
    assert rows(root, "select order_id from {s}.orders") == [("gid://shopify/Order/2",)]
    assert (repo / "models/kept.sql").read_text() == "select 1\n"
