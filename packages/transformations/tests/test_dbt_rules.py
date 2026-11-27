from pathlib import Path

import dagster as dg
import pytest
from dulwich import porcelain

from analytics_transformations.defs import dbt_rules as module
from analytics_transformations.manifest_values import mapping, sequence, text
from tests.client_repository import AUTHOR, mounted_env, toolkit_repository

# Parsing reads every model the check client enables.
pytestmark = pytest.mark.dbt("fqn:*", "source:*")


def commit_model(repo: Path, relative: str, sql: str) -> str:
    model = repo / "transform" / "models" / relative
    model.parent.mkdir(parents=True, exist_ok=True)
    _ = model.write_text(sql)
    porcelain.add(str(repo), paths=[str(model)])
    return porcelain.commit(
        str(repo), message=b"draft", author=AUTHOR, sign=False
    ).decode()


def test_a_draft_that_keeps_the_rules_passes_without_opening_the_warehouse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = toolkit_repository(tmp_path)
    for key, value in mounted_env(tmp_path, repo).items():
        monkeypatch.setenv(key, value)

    result = module.job.execute_in_process(
        run_config={
            "ops": {"check_dbt_rules": {"config": {"ref": "HEAD", "name": "orders"}}}
        }
    )

    assert result.success
    [output] = [
        event
        for event in result.all_node_events
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    metadata = output.step_output_data.metadata
    assert metadata["namespace"] == dg.MetadataValue.text("local_check_orders")
    assert metadata["nodes"] == dg.MetadataValue.json([])
    # Nothing was built, so the warehouse file was never created.
    assert not (tmp_path / "warehouse.duckdb").exists()


def test_a_draft_that_breaks_several_rules_lists_every_problem(
    tmp_path: Path,
) -> None:
    repo = toolkit_repository(tmp_path)
    commit = commit_model(repo, "staging/stg_draft__rows.sql", "select 1 as x\n")

    with pytest.raises(dg.Failure) as failure:
        module.rules(mounted_env(tmp_path, repo), commit, "rules")

    assert failure.value.metadata["step"] == dg.MetadataValue.text("rules")
    problems = failure.value.metadata["problems"]
    assert isinstance(problems, dg.JsonMetadataValue)
    draft = "model.analytics_toolkit.stg_draft__rows"
    rules = {
        text(mapping(problem)["rule"])
        for problem in sequence(problems.data)
        if mapping(problem)["node"] == draft
    }
    assert {"model_declarations", "documentation", "pii"} <= rules
    assert not (tmp_path / "warehouse.duckdb").exists()


def test_a_draft_dbt_cannot_parse_fails_at_parse(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    commit = commit_model(
        repo,
        "staging/stg_draft.sql",
        "select * from {{ source('staging', 'stg_missing') }}\n",
    )

    with pytest.raises(dg.Failure) as failure:
        module.rules(mounted_env(tmp_path, repo), commit, "unparsed")

    assert failure.value.metadata["step"] == dg.MetadataValue.text("parse")
    assert "stg_missing" in str(failure.value)


def test_the_rules_check_queues_in_its_own_lane_without_the_warehouse() -> None:
    tags = module.job.tags
    assert tags.get("analytics/startable") == "true"
    assert tags.get("dagster/max_retries") == "0"
    assert tags.get("analytics/run-lane") == "rules"
    assert "analytics/uses-warehouse" not in tags
